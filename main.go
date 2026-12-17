// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"strconv"
	"time"

	ccc_api "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	cbv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	cqv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacityquota/autoscaling.x-k8s.io/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/server/mux"
	"k8s.io/apiserver/pkg/server/routes"
	kube_client "k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/leaderelection"
	"sigs.k8s.io/cluster-autoscaler/pkg/config/flags"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/loop"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	kube_flag "k8s.io/component-base/cli/flag"
	componentbaseconfig "k8s.io/component-base/config"
	componentopts "k8s.io/component-base/config/options"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/gke-autoscaling/cluster-autoscaler/config"
	internalautoscaler "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoscaler"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/controller/capacitybuffers"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/cli"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gkedebuggingsnapshot"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/lockwatchdog"
	internalmetrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/features"
	schedulermetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
)

const (
	defaultLeaseDuration = 15 * time.Second
	defaultRenewDeadline = 10 * time.Second
	defaultRetryPeriod   = 2 * time.Second
)

var (
	scheme = runtime.NewScheme()
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(cbv1beta1.AddToScheme(scheme))
	utilruntime.Must(cqv1beta1.AddToScheme(scheme))
	utilruntime.Must(ccc_api.AddToScheme(scheme))
}

// runOnceFunc adapts a function to the loop.Autoscaler interface so main can
// inspect the error returned by autoscaler.RunOnce (which loop.RunAutoscalerOnce
// handles internally and does not return).
type runOnceFunc func(ctx context.Context, currentTime time.Time) caerrors.AutoscalerError

func (f runOnceFunc) RunOnce(ctx context.Context, currentTime time.Time) caerrors.AutoscalerError {
	return f(ctx, currentTime)
}

// startExperimentsManager starts experimentsManager in a background goroutine
// and returns a stop function that cancels it and waits for it to exit.
func startExperimentsManager(ctx context.Context, experimentsManager experiments.Manager) func() {
	expCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := experimentsManager.Start(expCtx); err != nil {
			klog.Errorf("Experiments manager exited with error: %v", err)
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func run(ctx context.Context, healthCheck *metrics.HealthCheck, optionsFromFlags internalopts.AutoscalingOptions, optsTracker *optstracking.OptionsTracker, gkeDebuggingSnapshotter *gkedebuggingsnapshot.GkeDebuggingSnapshotter, lockWatchdog *lockwatchdog.Watchdog) {
	experimentsManager := optsTracker.ExperimentsManager()
	// Start the experiments manager before stand-by waits (e.g. ConfigMap
	// watch; Giraffe already refreshes in the background), so experiment
	// updates can wake a sleeping instance and options stay fresh.
	stopExperiments := startExperimentsManager(ctx, experimentsManager)
	defer stopExperiments()

	opts := optsTracker.Options()
	// A CA instance that handles only annotated ComputeClasses, e.g. the
	// solver, doesn't start until it owns one. Once started, it doesn't go back
	// to waiting.
	// It waits before registering metrics, so that while waiting it exports
	// none, like a replica that isn't the leader. Registered but never set,
	// gauges like cluster_safe_to_autoscale would read 0.
	if !internalopts.HandlesUnannotated(opts.AutoscalerNames) {
		if err := internalautoscaler.WaitForOwnedComputeClass(ctx, opts, experimentsManager); err != nil {
			klog.Infof("Stopped waiting for an owned ComputeClass: %v", err)
			return
		}
		// WaitForOwnedComputeClass can block for days or weeks, during which
		// the experiments ConfigMap may change. Rebuild OptionsTracker from
		// the live experimentsManager before building the autoscaler so it
		// doesn't start with stale options.
		optsTracker = optstracking.NewOptionsTracker(optionsFromFlags, experimentsManager)
		opts = optsTracker.Options()
	}

	schedulermetrics.Register()
	metrics.RegisterAll(false)
	internalmetrics.RegisterAll()
	internalmetrics.UpdateComponentFlagOverrides(opts.FlagOverrideResult.Stats)

	restConfig := kube_util.GetKubeConfig(opts.KubeClientOpts)
	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.PodTemplate{}: {
					Namespaces: map[string]cache.Config{
						capacitybuffers.NamespaceGkeManagedCCC: {},
					},
				},
				&cbv1beta1.CapacityBuffer{}: {
					Namespaces: map[string]cache.Config{
						capacitybuffers.NamespaceGkeManagedCCC: {},
					},
				},
			},
		},
		// TODO: migrate leader election, metrics, healthcheck, pprof servers to Manager
		LeaderElection:          false,
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:  "0",
		PprofBindAddress:        "0",
		GracefulShutdownTimeout: new(time.Duration(-1)), // disabled timeout for compatibility, TODO: configure reasonable timeout
	})
	if err != nil {
		klog.Fatalf("Failed to create manager: %v", err)
	}

	builder := initBuilder(ctx, optsTracker, mgr)
	autoscaler, trigger, err := builder.Build(ctx, gkeDebuggingSnapshotter, config.OsReservedContent)

	if err != nil {
		klog.Fatalf("Failed to create autoscaler: %v", err)
	}
	lockWatchdog.SetEnabled(optsTracker.Options().LockWaitWatchdogEnabled)

	// Start updating health check endpoint.
	healthCheck.StartMonitoring()

	// Start components running in background.
	if err := autoscaler.Start(); err != nil {
		klog.Fatalf("Failed to autoscaler background components: %v", err)
	}

	// Autoscale ad infinitum.
	err = mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		loopStart := time.Now()
		lastRun := time.Now()
		iteration := 0
		for {
			select {
			case <-ctx.Done():
				klog.V(1).Info("Received signal, attempting cleanup")

				autoscaler.ExitCleanUp()
				return nil
			default:
				trigger.Wait(lastRun)
				lastRun = time.Now()

				runOnce := runOnceFunc(func(runCtx context.Context, currentTime time.Time) caerrors.AutoscalerError {
					runErr := autoscaler.RunOnce(runCtx, currentTime)
					// Match the condition under which loop.RunAutoscalerOnce calls
					// healthCheck.UpdateLastSuccessfulRun: only arm watchdog restarts once
					// a run has succeeded and cold caches have been populated.
					if runErr == nil || runErr.Type() == caerrors.TransientError {
						lockWatchdog.SetRestartEnabled(true)
					}
					return runErr
				})
				loop.RunAutoscalerOnce(ctx, runOnce, healthCheck, lastRun, iteration)

				// Recompute options only once, at the end of the loop to keep them consistent during the loop execution
				if err := optsTracker.RecomputeOptions(); err != nil {
					klog.Fatalf("Failed to recompute autoscaling options: %v", err)
				}
				// Sync dynamically updated options from OptionsTracker to the OSS AutoscalingOptions in AutoscalingContext.
				// This propagation is strictly for fields explicitly configured in OptionsTracker to support dynamic updates without a restart.
				optsTracker.PropagateDynamicOptions(&autoscaler.AutoscalingOptions)
				lockWatchdog.SetEnabled(optsTracker.Options().LockWaitWatchdogEnabled)

				// Let Cluster Autoscaler run at least 5 minutes before restarting to pick up a new configuration
				if time.Now().After(loopStart.Add(5*time.Minute)) && optsTracker.OptionChangesRequireRestart() {
					// TODO(b/409515258): We could just return here, but the cleanup takes ~15 min, exiting with an error is faster.
					klog.Fatalf("Cluster Autoscaler configuration changed, restarting to pick up a new configuration.")
				}
			}
			iteration++
		}
	}))
	if err != nil {
		klog.Fatalf("Failed to add runnable to manager: %v", err)
	}

	if err := mgr.Start(ctx); err != nil {
		klog.Fatalf("Manager exited with error: %v", err)
	}
	klog.V(1).Info("Cleaned up, exiting...")
	klog.Flush()
}

func updateMachineFamiliesOnFlag(options internalopts.AutoscalingOptions) {
	klog.Infof("Maximum compact placement nodes for machine families from flag: %v", options.MaxCompactPlacementNodes)
	if len(options.MaxCompactPlacementNodes) > 0 {
		if err := machinetypes.ApplyMaxCompactPlacementNodesUpdates(options.MaxCompactPlacementNodes); err != nil {
			klog.Info(err)
		}
	}
}

func defaultLeaderElectionConfiguration() componentbaseconfig.LeaderElectionConfiguration {
	return componentbaseconfig.LeaderElectionConfiguration{
		LeaderElect:   false,
		LeaseDuration: metav1.Duration{Duration: defaultLeaseDuration},
		RenewDeadline: metav1.Duration{Duration: defaultRenewDeadline},
		RetryPeriod:   metav1.Duration{Duration: defaultRetryPeriod},
		ResourceLock:  resourcelock.LeasesResourceLock,
		ResourceName:  "cluster-autoscaler",
	}
}

func main() {
	rootCtx := ctrl.SetupSignalHandler()

	klog.InitFlags(nil)
	ctrl.SetLogger(klog.NewKlogr())
	featureGate := utilfeature.DefaultMutableFeatureGate

	ossFlags := flags.AutoscalingFlags{}
	ossFlags.AddFlags(pflag.CommandLine)
	leaderElection := defaultLeaderElectionConfiguration()
	leaderElection.LeaderElect = true
	componentopts.BindLeaderElectionFlags(&leaderElection, pflag.CommandLine)

	flagOverrideResult := cli.ProcessFlagOverrides()
	kube_flag.InitFlags()

	ossOptions, err := ossFlags.Options()
	if err != nil {
		klog.Fatalf("Unable to resolve autoscaling options: %v", err)
	}
	cli.PostProcessOssOptions(&ossOptions)

	optionsFromFlags := internalopts.AutoscalingOptions{
		AutoscalingOptions: ossOptions,
		InternalOptions:    cli.InternalOptsFromFlags(flagOverrideResult),
	}
	experimentsManager := optstracking.InitExperimentsManager(optionsFromFlags)
	optsTracker := optstracking.NewOptionsTracker(optionsFromFlags, experimentsManager)
	options := optsTracker.Options()

	disableContextualLoggingIfHighVerbosity(options.SchedulerVerbosityOffset)

	if options.InterPodAffinityHostnameFastPath != featureGate.Enabled(features.InterPodAffinityHostnameFastPath) {
		if err := featureGate.SetFromMap(map[string]bool{string(features.InterPodAffinityHostnameFastPath): options.InterPodAffinityHostnameFastPath}); err != nil {
			klog.Fatalf("Couldn't set the InterPodAffinityHostnameFastPath feature gate to %v: %v", options.InterPodAffinityHostnameFastPath, err)
		}
	}

	healthCheck := metrics.NewHealthCheck(options.MaxInactivityTime, options.MaxFailingTime, options.MaxStartupTime)

	klog.V(1).Infof("Cluster Autoscaler image tag: %s", ClusterAutoscalerVersion)

	correctEstimator := false
	for _, availableEstimator := range estimator.AvailableEstimators {
		if options.EstimatorName == availableEstimator {
			correctEstimator = true
		}
	}
	if !correctEstimator {
		klog.Fatalf("Unrecognized estimator: %v", options.EstimatorName)
	}

	gkeDebuggingSnapshotter, err := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(options.DebuggingSnapshotEnabled)
	if err != nil {
		klog.Fatalf("Unable to create GkeDebuggingSnapshotter: %v", err)
	}

	// The watchdog runs for the whole lifetime of the process, staying in
	// log-only mode until the first successful autoscaler run completes to
	// allow cold-cache startup to complete without restarts.
	lockWatchdog := lockwatchdog.New(options.LockWaitWatchdogEnabled)
	lockWatchdog.SetRestartEnabled(false)
	go lockWatchdog.Run(rootCtx.Done())

	updateMachineFamiliesOnFlag(options)
	internalautoscaler.RegisterCapacityRequestAndBufferSchemes()

	go func() {
		pathRecorderMux := mux.NewPathRecorderMux(("cluster-autoscaler"))
		defaultMetricsHandler := legacyregistry.Handler().ServeHTTP
		pathRecorderMux.HandleFunc("/metrics", func(w http.ResponseWriter, req *http.Request) {
			defaultMetricsHandler(w, req)
		})
		if options.MultitenancyEnabled {
			multitenancyMetricsHandler := multitenancy.MetricsRegistryHandler().ServeHTTP
			pathRecorderMux.HandleFunc("/metrics/multitenancy", func(w http.ResponseWriter, req *http.Request) {
				multitenancyMetricsHandler(w, req)
			})
		}
		if options.MetricsPerCccEnabled {
			cccMetricsHandler := ccc.MetricsRegistryHandler().ServeHTTP
			pathRecorderMux.HandleFunc("/metrics/ccc", func(w http.ResponseWriter, req *http.Request) {
				cccMetricsHandler(w, req)
			})
		}
		capacityBuffersMetricsHandler := internalmetrics.CapacityBuffersMetricsRegistryHandler(options.CapacityBuffersMetricsEndpointEnabled).ServeHTTP
		pathRecorderMux.HandleFunc("/metrics/capacitybuffers", func(w http.ResponseWriter, req *http.Request) {
			capacityBuffersMetricsHandler(w, req)
		})
		if options.DebuggingSnapshotEnabled {
			pathRecorderMux.HandleFunc("/snapshotz", gkeDebuggingSnapshotter.ResponseHandler)
		}
		pathRecorderMux.HandleFunc("/health-check", healthCheck.ServeHTTP)
		if options.EnableProfiling {
			routes.Profiling{}.Install(pathRecorderMux)
		}
		err := http.ListenAndServe(options.Address, pathRecorderMux)
		klog.Fatalf("Failed to start metrics: %v", err)
	}()

	if !leaderElection.LeaderElect {
		run(rootCtx, healthCheck, optionsFromFlags, optsTracker, gkeDebuggingSnapshotter, lockWatchdog)
	} else {
		id, err := os.Hostname()
		if err != nil {
			klog.Fatalf("Unable to get hostname: %v", err)
		}

		electionCtx, stopElection := context.WithCancel(context.Background())
		defer stopElection()

		kubeconfig := kube_util.GetKubeConfig(options.KubeClientOpts)
		kubeClient := kube_client.NewForConfigOrDie(kubeconfig)

		// Validate that the client is ok.
		_, err = kubeClient.CoreV1().Nodes().List(rootCtx, metav1.ListOptions{})
		if err != nil {
			klog.Fatalf("Failed to get nodes from apiserver: %v", err)
		}

		lock, err := resourcelock.NewFromKubeconfig(
			leaderElection.ResourceLock,
			options.ConfigNamespace,
			leaderElection.ResourceName,
			resourcelock.ResourceLockConfig{
				Identity: id,
				// using background context here, so the event can be recorded after receiving the termination signal
				EventRecorder: kube_util.CreateEventRecorder(context.Background(), kubeClient, options.RecordDuplicatedEvents),
			},
			kubeconfig,
			leaderElection.RenewDeadline.Duration,
		)
		if err != nil {
			klog.Fatalf("Unable to create leader election lock: %v", err)
		}

		le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			LeaseDuration:   leaderElection.LeaseDuration.Duration,
			RenewDeadline:   leaderElection.RenewDeadline.Duration,
			RetryPeriod:     leaderElection.RetryPeriod.Duration,
			ReleaseOnCancel: true,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(context.Context) {
					defer stopElection()
					if rootCtx.Err() != nil {
						// Termination was requested while acquiring the lease: don't start, just release it.
						return
					}
					run(rootCtx, healthCheck, optionsFromFlags, optsTracker, gkeDebuggingSnapshotter, lockWatchdog)
				},
				OnStoppedLeading: func() {
					if electionCtx.Err() != nil {
						klog.Info("Shut down gracefully")
						klog.FlushAndExit(10*time.Second, 0)
					}
					klog.Fatalf("lost master")
				},
			},
		})
		if err != nil {
			klog.Fatalf("Unable to create leader elector: %v", err)
		}

		// if we're not leading, make sure that the leader elector context is canceled on termination signal
		go func() {
			<-rootCtx.Done()
			if !le.IsLeader() {
				stopElection()
			}
		}()

		le.Run(electionCtx)
	}
}

// disableContextualLoggingIfHighVerbosity checks if scheduler-verbosity is high and disables contextual logging if needed.
// This is to avoid performance degradation coming from excessive scheduler logging.
func disableContextualLoggingIfHighVerbosity(schedulerVerbosityOffset int) {
	vFlag := flag.CommandLine.Lookup("v")
	if vFlag == nil {
		klog.Warningf("No flag found for -v, disabling contextual logging to avoid performance degradation")
		klog.EnableContextualLogging(false)
		return
	}

	verbosity, err := strconv.Atoi(vFlag.Value.String())
	if err != nil {
		klog.Warningf("Unable to parse -v flag value: %v, disabling contextual logging to avoid performance degradation", vFlag.Value.String())
		klog.EnableContextualLogging(false)
		return
	}

	schedulerVerbosity := verbosity - schedulerVerbosityOffset
	if schedulerVerbosity > 2 {
		klog.Warningf("Scheduler verbosity is %d (> 2), disabling contextual logging to avoid performance degradation", schedulerVerbosity)
		klog.EnableContextualLogging(false)
	}
}
