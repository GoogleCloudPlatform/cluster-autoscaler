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

package cli

import (
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	kube_flag "k8s.io/component-base/cli/flag"
	"k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/scheduler"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/parsing"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/metadata"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	resizable_types "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	internalmetrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
)

func MapStringStringFlag(name string, defaultValue *map[string]string, usage string) *map[string]string {
	flag.Var(kube_flag.NewMapStringString(defaultValue), name, usage)
	return defaultValue
}

// K8s type flags; requirest flagset
// ref: k8s.io/component-base/cli/flag
// Default values for custom typed flags
var (
	ekvmsMinVmSizeDefault        = map[string]string{"cpu": "2", "memory": "4Gi"}
	ekvmsIncrementStepDefault    = map[string]string{"cpu": "2", "memory": "1Mi"}
	ekvmsAllocationSafetyDefault = map[string]string{"cpu": "0", "memory": "500Mi"}
)

var (
	projectNumber                                = flag.Int("project-number", 0, "Project number")
	location                                     = flag.String("location", "", "Cluster location")
	autoscalerNames                              = flag.String("autoscaler-names", "", "Comma-separated list of exact autoscaler annotation values owned by this instance. If empty, ComputeClass autoscaler partitioning is disabled.")
	cccNodeAutoprovisioningEnabled               = flag.Bool("ccc-node-autoprovisioning-enabled", false, "Should CA enable autoprovisioning for CCC node groups")
	deletedCccNodePoolCleanupEnabled             = flag.Bool("deleted-ccc-node-pool-cleanup-enabled", false, "Whether CA should delete empty autoprovisioned node pools of deleted ComputeClasses when cluster-level NAP is disabled.")
	maxAutoprovisionedNodeGroupCount             = flag.Int("max-autoprovisioned-node-group-count", 15, "The maximum number of autoprovisioned groups in the cluster.")
	useCapacityRequests                          = flag.Bool("use-capacity-requests", false, "Should CA use Capacity Requests information when running simulations for the cluster.")
	useAutoscalerVisibility                      = flag.Bool("use-ca-viz", false, "Should CA emit visibility events.")
	emitNoScaleUpCAVizEvents                     = flag.Bool("ca-viz-no-scale-up", false, "Should CA visibility emit events representing a decision NOT to scale up (NoScaleUp events).")
	emitNoScaleDownCAVizEvents                   = flag.Bool("ca-viz-no-scale-down", false, "Should CA visibility emit events representing a decision NOT to scale down (NoScaleDown events).")
	includePerMigStatusesInCAViz                 = flag.Bool("ca-viz-per-mig-statuses", false, "Should CA visibility status events include per-MIG statuses.")
	emitNapInfoInCAViz                           = flag.Bool("ca-viz-nap-info", false, "Should CA visibility emit information related to NAP.")
	profile                                      = flag.String("profile", "default", "Name of autoscaling profile to expose as metric")
	pvmUnfitnessPenaltyEnabled                   = flag.Bool("pvm-unfitness-penalty-enabled", false, "Should CA add a penalty towards creation of unfit pvms")
	autopilotEnabled                             = flag.Bool("enable-autopilot", false, "Is Autoscaling running in GKE Autopilot mode")
	nodePoolUpdatesEnabled                       = flag.Bool("enable-node-pool-updates", false, "Are node-pool updates enabled")
	napDefaultMachineTypeFamily                  = flag.String("nap-default-machine-type-family", "n1", "The machine type family that is used by autoprovisioning by default")
	generalPurposeMachineFamilies                = flag.String("general-purpose-machine-families", "", "A comma-separated list of machine families enabled for general purpose workloads. The order of families determines their sequential scale-up priority tier. Empty (default value) means to use the default families.")
	ekMachineTypes                               = flag.String("ek-machine-types", "", "A comma-separated list of EK machine types to override EK machine types supported by NAP. Empty (default value) means to use the default (no override).")
	e4aMachineTypes                              = flag.String("e4a-machine-types", "", "A comma-separated list of E4A machine types to override E4A machine types supported by NAP. Empty (default value) means to use the default (no override).")
	e4MachineTypes                               = flag.String("e4-machine-types", "", "A comma-separated list of E4 machine types to override E4 machine types supported by NAP. Empty (default value) means to use the default (no override).")
	ekDownsizeConfig                             = flag.String("ek-downsize-config", "{}", "An override for DownsizeConfig in json format for EK.")
	e4aDownsizeConfig                            = flag.String("e4a-downsize-config", "{}", "An override for DownsizeConfig in json format for E4A.")
	e4DownsizeConfig                             = flag.String("e4-downsize-config", "{}", "An override for DownsizeConfig in json format for E4.")
	isClusterUsingDPV1                           = flag.Bool("is-cluster-using-dpv1", false, "Is the cluster using dataplane v1 (i.e. kube-proxy)")
	gceEndpoint                                  = flag.String("gce-endpoint", "", "GCE endpoint address. If not set default GCE API endpoint is used.")
	clusterScaleToZeroEnabled                    = flag.Bool("enable-cluster-scale-to-zero", false, "Whether the cluster can be scaled to 0 nodes if all pods are in kube-system namespace")
	clusterScaleToZeroDelay                      = flag.Duration("cluster-scale-to-zero-delay", 3*time.Hour, "Additional delay before cluster is scaled to 0 nodes. Only used if cluster scale to 0 is enabled.")
	compactPlacementEnabled                      = flag.Bool("enable-compact-placement", false, "Whether node pools with compact placement can be provisioned")
	maxCompactPlacementNodes                     = flag.String("max-compact-placement-nodes", "", "Maximum number of nodes for a node pool on each machine family when compact placement is enabled, in a format xx:aa,yy:bb where xx, yy are machine family names, and aa, bb are node maximas")
	maxProvReqBinpackingDuration                 = flag.Duration("max-provreq-binpacking-duration", 4*time.Minute, "Maximum time that will be spent in binpacking simulation for each Provisioning Request. If the threshold is exceeded binpacking will be cut short and a Provisioning Request will fail.")
	provisioningLabelEnabled                     = flag.Bool("enable-provisioning-label", false, "Enables handling of the gke-provisioning system label.")
	autopilotHigherMaxPodsPerNode                = flag.Bool("autopilot-higher-max-pods-per-node", false, "If true NAP sets a higher max pods per node step function based on VM size")
	defragEnabled                                = flag.Bool("enable-defrag", false, "Whether Defrag should be enabled.")
	defragPlugins                                = flag.String("defrag-plugins", "", "List of Defrag plugins used, separated by comma.")
	defragCandidateLimit                         = flag.Int("defrag-candidate-limit", 10, "Defrag limit for the number of candidates tracked simultaneously.")
	defragCandidateNodeLimit                     = flag.Int("defrag-candidate-node-limit", 1, "Defrag limit for the number of nodes in a candidate.")
	defragMaxDelay                               = flag.Duration("defrag-max-delay", 5*time.Minute, "Maximum delay between each defrag run.")
	defragScaleUpTimeout                         = flag.Duration("defrag-scale-up-timeout", 10*time.Minute, "Defrag timeout for scale-up of candidate nodes.")
	defragScaleDownTimeout                       = flag.Duration("defrag-scale-down-timeout", 5*time.Minute, "Defrag timeout for scale-down of candidate nodes.")
	defragScaleDownDelay                         = flag.Duration("defrag-scale-down-delay", 0, "Defrag delay after which candidate nodes can be scaled down.")
	maxLoopsBeforeAdmission                      = flag.Int("max-loops-before-admission", 5, "The number of loops between runs of any processor sharing the same fairness enforcer")
	tpuAutoprovisioningEnabled                   = flag.Bool("enable-tpu-autoprovisioning", false, "Whether NAP wil try to autoprovision TPU nodepools.")
	enableUserAnyZoneSelection                   = flag.Bool("enable-user-any-zone-selection", false, "Whether user can specify any zone (eg. via CCC, zone node selector) for their workload. NAP should respect this zone even if it is not part of Autoprovisioning Locations.")
	specificTypeReservationMatchEnabled          = flag.Bool("enable-reservation-match", false, "Whether NAP will look up user configured reservations and match specific type reserved machines.")
	specificTypeReservationWithoutMatchEnabled   = flag.Bool("enable-specific-type-reservation-without-match", false, "Whether NAP will allow specific type reservations without matching in enable-reservation-match.")
	reservationsAnyLocationPolicyOverride        = flag.Bool("enable-reservations-any-location-policy-override", false, "Whether NAP will use ANY location policy in injected node groups using reservations. It is used to query Recommend Locations API before every scale-up, as it has the knowledge about all (even cross org) reservations.")
	extendedDurationPodsUpgradeNodesTaintPerLoop = flag.Int("extended-duration-pods-max-taint-per-loop", 10, "Number of EDP nodes that will be tainted during upgrade per loop")
	reservationBlocksEnabled                     = flag.Bool("enable-reservation-blocks", false, "Fetch reservation blocks from GCE reservations to be used at NAP validation phase.")
	reservationSubBlockDeduplicationEnabled      = flag.Bool("enable-reservation-subblock-deduplication", false, "Whether NAP should skip injecting atomic node group candidates targeting a reservation sub-block that is already claimed by another node group.")
	gceFlexAdvisorEnabled                        = flag.Bool("enable-gce-flexadvisor", false, "Whether GCE Flex Advisor should be enabled.")
	csnStatus                                    = flag.String("csn-status", string(internalopts.CSNUnspecified), "Whether CSN is force enabled, force disabled or use experiment values (go/gke-csn-launch).")
	csnDefaultRefreshFrequency                   = flag.Duration("csn-default-refresh-frequency", 24*time.Hour, `The default frequency for refreshing CSN nodes if not specified in the buffer annotation or an error occurred during parsing.`)
	csnInitialNodeBackoffDuration                = flag.Duration("csn-initial-node-backoff-duration", 5*time.Minute, "Initial duration of backoff for CSN nodes after a failed resume.")
	csnMaxNodeBackoffDuration                    = flag.Duration("csn-max-node-backoff-duration", 30*time.Minute, "Maximum backoff duration for CSN nodes after a failed resume.")
	csnNodeBackoffResetTimeout                   = flag.Duration("csn-node-backoff-reset-timeout", 3*time.Hour, "Timeout after which CSN backoff for nodes is reset.")
	csnNodeBackoffUseJitter                      = flag.Bool("csn-node-backoff-use-jitter", true, "Whether to add jitter to CSN node backoff duration.")
	ekvmsFixerEnabled                            = flag.Bool("enable-ekvms-fixer", false, "Whether EK VM fixer is enabled (go/gke-ek-vm-balloon-pod-error-handling).")
	ekvmsFixerInterval                           = flag.Duration("ekvms-fixer-interval", 10*time.Second, "How often EK VM fixer loop is running (go/gke-ek-vm-balloon-pod-error-handling).")
	ekvmsConcurrentResizeWorkers                 = flag.Int("ekvms-concurrent-resize-workers", 10, "Number of concurrent workers that will execute EK VMs resize operations.")
	ekAutoprovisioning                           = flag.String("ek-autoprovisioning", string(resizable_types.EkAutoprovisioningUnspecified), "Specifies if EKs are enabled and if so, which resizing mode is used. If unspecified, can be overridden by experiment.")
	e4aAutoprovisioning                          = flag.String("e4a-autoprovisioning", string(resizable_types.E4aAutoprovisioningUnspecified), "Specifies if E4As are enabled and if so, which resizing mode is used. If unspecified, can be overridden by experiment.")
	e4Autoprovisioning                           = flag.String("e4-autoprovisioning", string(resizable_types.E4AutoprovisioningUnspecified), "Specifies if E4s are enabled and if so, which resizing mode is used. If unspecified, can be overridden by experiment.")
	ekLookaheadMaxWorkloadSeparations            = flag.Int("ek-lookahead-max-workload-separations", 0, "Maximum number of workload separations that will be supported by EK lookahead buffers.")
	e4aLookaheadMaxWorkloadSeparations           = flag.Int("e4a-lookahead-max-workload-separations", 0, "Maximum number of workload separations that will be supported by E4A lookahead buffers.")
	e4LookaheadMaxWorkloadSeparations            = flag.Int("e4-lookahead-max-workload-separations", 0, "Maximum number of workload separations that will be supported by E4 lookahead buffers.")
	ekLookaheadPodStrategy                       = flag.String("ek-lookahead-pod-strategy", "{}", "Single-quote wrapped JSON string representing EK lookahead pod strategy.")
	e4aLookaheadPodStrategy                      = flag.String("e4a-lookahead-pod-strategy", "{}", "Single-quote wrapped JSON string representing E4A lookahead pod strategy.")
	e4LookaheadPodStrategy                       = flag.String("e4-lookahead-pod-strategy", "{}", "Single-quote wrapped JSON string representing E4 lookahead pod strategy.")
	lookaheadChurnCircuitBreakerConfig           = flag.String("lookahead-churn-circuit-breaker-config", "", "Single-quote wrapped JSON string representing the lookahead churn circuit breaker configuration. If unspecified, can be overridden by experiment.")
	ekOnManagedNodesEnabled                      = flag.Bool("enable-ek-on-managed-nodes", false, "Specifies if EKs are enabled on managed nodes.")
	e4aOnManagedNodesEnabled                     = flag.Bool("enable-e4a-on-managed-nodes", false, "Specifies if E4As are enabled on managed nodes.")
	e4OnManagedNodesEnabled                      = flag.Bool("enable-e4-on-managed-nodes", false, "Specifies if E4s are enabled on managed nodes.")
	multiNetworkSupportEnabled                   = flag.Bool("multi-network-support-enabled", false, "Enables support for multi network pods.")
	allowlistedSystemLabels                      = flag.String("allowlisted-system-labels", "", "[DEPRECATED] Use --allowlisted-system-label-patterns instead.")
	allowlistedSystemLabelPatterns               = flag.String("allowlisted-system-label-patterns", "", "Comma separated list of allow listed system regex label patterns to be passed by NAP.")
	bootDiskSelectorEnabled                      = flag.Bool("boot-disk-nap-enabled", false, "Enables NAP support for boot disk config.")
	cpMaxParallelOps                             = flag.Int("cp-max-parallel-ops", 9, "The max number of GKE CP parallel operations. Operations excceeding the limit are queued by CA in memory. It's used for async node group creations and deletions. See: go/ht-nap")
	cpMaxQueuedOps                               = flag.Int("cp-max-queued-ops", 40, "The max number of queued GKE CP operations. It's used for async node group creations and deletions. See: go/ht-nap")
	multitenancyEnabled                          = flag.Bool("multitenancy-enabled", false, "Enables support for GKE Multitenancy")
	systemNamespaces                             = flag.String("system-namespaces", "", "Comma separated list of system namespaces.")
	futureReservationsBackoffEnabled             = flag.Bool("enable-future-reservations-backoff", false,
		"Enable backoff to future reservation start time when a specific named reservation used for node-pool refers to an existing future reservation")
	enableConsumablePuller               = flag.Bool("enable-consumable-reservations-puller", false, "Whether to pull reservations from the Beta ListConsumableReservations API.")
	machineSerenityLabelsEnabled         = flag.Bool("machine-serenity-labels-enabled", false, "Enables the inclusion of disk support labels on simulated nodes based on machine source-of-truth information.")
	workloadIdentityImagePullMinVersion  = flag.String("workload-identity-image-pull-min-version", "", "The minimum node version required to inject iam.gke.io/workload-identity-image-pull-enabled node label.")
	disableWIImagePullForRiptide         = flag.Bool("disable-wi-image-pull-for-riptide", true, "If true, do not predict the WI image pull label on Riptide-enabled (image streaming) NAP nodes.")
	pendingPodsMetricEnabled             = flag.Bool("enable-pending-pods-metric", false, "Enables registration of pendingPodsCollector and pending_pod metric in an effect")
	resolveInstanceRefUsingNodePoolLabel = flag.Bool("resolve-instanceref-using-nodepool-label", true, "If true, will attempt to find nodegroup for node by matching node's cloud.google.com/gke-nodepool label if ProviderID is empty. See go/gke-ca-nil-providerid-logs for details.")
	zoneTypesEnabled                     = flag.Bool("enable-zone-types", false, "Enables automatic AI zones selection via CCC zoneTypes field, see go/gke-auto-ai-zones for details.")
	enableComputeClassMinCapacity        = flag.Bool("enable-compute-class-min-capacity", false, "Enables Compute Class minimum capacity support.")
	enableComputeClassConfigHash         = flag.Bool("enable-compute-class-config-hash", false, "Enables Compute Class configuration hashing.")
	computeClassConfigDriftReporting     = flag.Bool("compute-class-config-drift-reporting", false, "Whether to report the progress of migrating nodes that no longer match their Compute Class configuration in the Compute Class status. Requires --enhanced-crd-status-reporting and --defrag-enabled; the status is additionally gated per cluster by the ComputeClassConfigDriftStatus::Enabled experiment.")
	enableComputeClassScaleDownStatus    = flag.Bool("enable-compute-class-scale-down-status", false, "Enables reporting of the per-priority consolidation (scale-down) status on the ComputeClass CRD. Requires --enhanced-crd-status-reporting.")
	scaleDownBlockingNodeLabels          = flag.String("scale-down-blocking-node-labels", "", "Comma-separated list of node label keys that block scale-down. A node carrying any of these labels with a non-empty value is kept out of scale-down (and, for atomic node groups, keeps its whole cube). Empty (the default) disables the feature entirely. Set to cloud.google.com/gke-tpu-slice to protect TPU dynamic-slicing Slices, see go/ca-dynamic-slicing-early-scoping.")
	scaleDownPriorityTaintKey            = flag.String("scale-down-priority-taint-key", "", "Node taint key that sets the scale-down priority of a node, for example cloud.google.com/gke-scale-down-priority. An empty value disables the feature. The ScaleDownPriority::Enabled and ScaleDownPriority::MinCAVersion experiments can turn it off. Set the taint on individual nodes (for example with kubectl taint), not in the node pool configuration: scale-up simulations drop the key from node templates, so they would not account for it on new nodes.")
	cccAllowedSystemLabels               = flag.String("ccc-allowed-system-labels", "", "Comma-separated list of system label keys allowed in ComputeClass nodeLabels.")
	napMaxNodes                          = flag.Int("nap-max-nodes", 1000, "The max number of nodes per zone in autoprovisioned node pools.")
	daemonSetMutationEnabled             = flag.Bool("enable-daemonset-mutation", true, "Whether DaemonSet mutation is enabled.")
	filterMigsByClusterNameEnabled       = flag.Bool("enable-filter-migs-by-cluster-name", true, "Whether GKE MIGs are filtered by cluster name on the GCE server-side is enabled.")
	enableLockWaitWatchdog               = flag.Bool("enable-lock-wait-watchdog", true, "Whether the lock wait watchdog that logs all goroutines and exits on prolonged mutex waits is enabled.")
	// TODO(b/601751955): Remove once the upstream VolumeBinding PV index fix lands and is vendored.
	filterPVStorageClassIndex = flag.Bool("filter-pv-storage-class-index", false, "Whether to pre-register a filtered 'storageclass' PV informer index that excludes deleting and Bound/Released/Failed PVs.")
	nodeTemplateCacheMaxSize  = flag.Int("node-template-cache-max-size", 2000, "Maximum number of entries in the node template LRU cache.")

	// See go/gke-ca-perf-node-pod-watch-selector, read Risks sections before using
	nodeWatchLabelSelector = flag.String("node-watch-label-selector", "", "Label selector to filter nodes in informer watch, defaults to all nodes.")
	nodeWatchFieldSelector = flag.String("node-watch-field-selector", "", "Field selector to filter nodes in informer watch, defaults to all nodes.")
	podWatchLabelSelector  = flag.String("pod-watch-label-selector", "", "Label selector to filter pods in informer watch, defaults to all pods.")
	podWatchFieldSelector  = flag.String("pod-watch-field-selector", "", "Field selector to filter pods in informer watch, defaults to all pods.")

	ekvmsMinVmSize              = MapStringStringFlag("ekvms-min-vm-size", &ekvmsMinVmSizeDefault, fmt.Sprintf("A set of ResourceName=ResourceQuantity (e.g. cpu=200m,memory=500Mi) pairs that describe resources used by fully downsized VM. Currently only cpu and memory are supported. [default=%v]", parsing.ResourceListString(ekvmsMinVmSizeDefault)))
	ekvmsIncrementStep          = MapStringStringFlag("ekvms-increment-step", &ekvmsIncrementStepDefault, fmt.Sprintf("A set of ResourceName=ResourceQuantity (e.g. cpu=200m,memory=500Mi) pairs that describe single resize step resources. Currently only cpu and memory are supported. [default=%v]", parsing.ResourceListString(ekvmsIncrementStepDefault)))
	ekvmsAllocationSafetyBuffer = MapStringStringFlag("ekvms-allocation-safety-buffer", &ekvmsAllocationSafetyDefault, fmt.Sprintf("A set of ResourceName=ResourceQuantity (e.g. cpu=200m,memory=500Mi) pairs that describe resources to be used as a safety buffer in EK VMs node Allocatable calculator. Currently only cpu and memory are supported. See https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/ for more detail. [default=%v]", parsing.ResourceListString(ekvmsAllocationSafetyDefault)))

	machineConfigEnabled         = flag.Bool("machine-config-enabled", false, "Whether to enable MachineConfig CRD puller")
	cvmMachineConfigEnabled      = flag.Bool("cvm-machine-config-enabled", true, "Whether to enable parsing of CVM capabilities from MachineConfig CRD. Requires --machine-config-enabled to be true.")
	machineConfigRefreshInterval = flag.Duration("machine-config-refresh-interval", 5*time.Minute, "Interval of refreshing machine config")

	metricsPerCccEnabled           = flag.Bool("metrics-per-ccc-enabled", false, "Enables the emitting metrics per ccc")
	pendingPodsPerCccMetricEnabled = flag.Bool("enable-pending-pods-per-ccc-metric", false, "Whether emitting metrics pending pods per ccc metric should be enabled.")
	scaleUpPerCccMetricsEnabled    = flag.Bool("scaleup-per-ccc-metrics-enabled", false, "Whether emitting the scale up metrics per ccc should be enabled.")

	provisioningErrorDetailsEnabled = flag.Bool("provisioning-error-details-enabled", false, "Whether the verbatim cloud provider error message may be included in surfaces visible outside the cluster operator, namely Kubernetes events and ComputeClass status conditions.")
	enhancedCrdStatusReporting      = flag.Bool("enhanced-crd-status-reporting", false, "Whether to enable enhanced CRD status reporting.")

	parentProduct = flag.String("parent-product", "", "Parent product as a division property for experiments.")
	clusterHash   = flag.String("cluster-hash", "", "The cluster's hash")

	clusterDefaultAllocationStrategy = flag.String("allocation-strategy-default", "", "Default allocation strategy to use when scaling up. Supports: lowest-cost, fleet-efficiency.")
	experimentsConfigMap             = flag.String("experiments-config-map", "", "The name of the ConfigMap containing experiment configurations.")

	enableKwokGceReconciler   = flag.Bool("enable-testonly-kwok-gce-reconciler", false, "Enable goroutine to reconcile GCE instances and K8s Nodes for KWOK integration.")
	kwokGceReconcilerInterval = flag.Duration("testonly-kwok-gce-reconciler-interval", 10*time.Second, "Interval between KWOK GCE reconciler runs.")
	kwokGceReconcilerWorkers  = flag.Int("testonly-kwok-gce-reconciler-workers", 16, "Number of Nodes the KWOK GCE reconciler creates in parallel.")

	karpenterEnabled = flag.Bool("enable-karpenter", false, "Whether Karpenter binpacking engine should be enabled.")
)

// ComponentVersion returns cluster autoscaler component version.
func ComponentVersion() version.Version {
	vs, found := os.LookupEnv(internalmetrics.ComponentVersionEnvVar)
	if !found {
		klog.Fatalf("Couldn't find component version in %s", internalmetrics.ComponentVersionEnvVar)
	}
	v, err := version.FromString(vs)
	if err != nil {
		klog.Fatalf("Component version %s is not a correct version: %v", vs, err)
	}
	return v
}

// PostProcessOssOptions modifies the OSS options after they are parsed
// from command line to comply with GKE specific requirements.
func PostProcessOssOptions(ossOptions *config.AutoscalingOptions) {
	// Enable bypassing schedulers only when proactive-scaleups is enabled
	if !ossOptions.ProactiveScaleupEnabled {
		ossOptions.BypassedSchedulers = scheduler.SchedulersMap([]string{})
	} else {
		klog.Infof("Proactive scaleup is enabled, allowing scheduler bypassing")
		// BypassedSchedulers is already set in the AutoscalingOptions() call above
	}

	// Add the defrag taints to the list of status taints
	allStatusTaints := ossOptions.StatusTaints
	allStatusTaints = append(allStatusTaints, defrag.HardTaint, defrag.SoftTaint)
	// Ignore taints we apply during Balloon Pod resizes.
	allStatusTaints = append(allStatusTaints, resizable_types.BPResizeTaint.Key)
	// Ignore taints we apply for CSN nodes.
	allStatusTaints = append(allStatusTaints, metadata.BufferAssignmentKey)
	allStatusTaints = append(allStatusTaints, metadata.SuspendedTaintKey)
	// Ignore the user-set scale-down priority taint: it describes a live node, not
	// the nodes a scale-up would create. This reads the raw flag on purpose:
	// with the ScaleDownPriority experiments off the taint must still not reach
	// node templates.
	if key := strings.TrimSpace(*scaleDownPriorityTaintKey); key != "" {
		allStatusTaints = append(allStatusTaints, key)
	}
	ossOptions.StatusTaints = allStatusTaints

	// Update ExpendablePodsPriorityCutoff if autopilot is enabled
	if *autopilotEnabled {
		t := -math.MaxInt32
		if strconv.IntSize == 64 {
			t = -math.MaxInt64
		}
		ossOptions.ExpendablePodsPriorityCutoff = t
	}

	if ossOptions.AsyncNodeGroupsEnabled && *cpMaxParallelOps < 1 {
		klog.Fatalf("Async node pools require max GKE CP concurrent ops > 0, got: %d", *cpMaxParallelOps)
	}

	if err := parsing.ValidateMppnFlags(ossOptions.ExpanderNames); err != nil {
		klog.Fatalf("max pods per node flags invalid: %v", err)
	}

	ossOptions.GCEOptions.LocalSSDDiskSizeProvider = localssdsize.NewDynamicLocalSSDDiskSizeProvider(machinetypes.LocalSSDDiskSizes)
	if !ossOptions.FrequentLoopsEnabled {
		klog.Fatalf("Running without FrequentLoopsEnabled option is no longer supported.")
	}

	ossOptions.ScaleDownEnabled = true
}

func InternalOptsFromFlags(flagOverrideResult internalopts.FlagOverrideResult) internalopts.InternalOptions {
	// ref: go/ek-node-allocatable
	ekMinVmSize, err := parsing.ParseResourceList(*ekvmsMinVmSize)
	if err != nil {
		klog.Fatalf("--ekvms-min-vm-size value failed to parse: %v", err)
	}
	ekIncrementStep, err := parsing.ParseResourceList(*ekvmsIncrementStep)
	if err != nil {
		klog.Fatalf("--ekvms-increment-step value failed to parse: %v", err)
	}
	safetyBuffer, err := parsing.ParseResourceList(*ekvmsAllocationSafetyBuffer)
	if err != nil {
		klog.Fatalf("--ekvms-allocation-safety-buffer value failed to parse: %v", err)
	}

	var wiImagePullMinVersion *version.Version
	if *workloadIdentityImagePullMinVersion != "" {
		v, err := version.FromString(*workloadIdentityImagePullMinVersion)
		if err != nil {
			klog.Fatalf("--workload-identity-image-pull-min-version value failed to parse: %v", err)
		}
		wiImagePullMinVersion = &v
	}

	switch internalopts.CSNStatus(*csnStatus) {
	case internalopts.CSNUnspecified, internalopts.CSNEnabled, internalopts.CSNDisabled:
	default:
		klog.Fatalf("Invalid value for --csn-status: %s", *csnStatus)

	}

	parsedMaxCompactPlacementNodes, err := parsing.ParseMultipleNodeLimits(*maxCompactPlacementNodes)
	if err != nil {
		klog.Fatalf("Failed to parse compact placement flag: %v", err)
	}

	parsedGpMachineFamilies := parseCommaSeparatedList(*generalPurposeMachineFamilies)
	parsedScaleDownBlockingNodeLabels := parseCommaSeparatedList(*scaleDownBlockingNodeLabels)
	parsedAutoscalerNames := parseCommaSeparatedList(*autoscalerNames)
	parsedCccAllowedSystemLabels := parseCommaSeparatedList(*cccAllowedSystemLabels)

	switch internalopts.ClusterDefaultAllocationStrategy(*clusterDefaultAllocationStrategy) {
	// Empty string allowed because the flag is optional (in which case defaults are derived from experiment flag ClusterDefaultAllocationStrategyFlag).
	case internalopts.ClusterDefaultAllocationStrategyLowestCost, internalopts.ClusterDefaultAllocationStrategyFleetEfficiency, "":
	default:
		klog.Warningf("Invalid value for --allocation-strategy-default: %s, fallbacking to lowest-cost", *clusterDefaultAllocationStrategy)
		*clusterDefaultAllocationStrategy = string(internalopts.ClusterDefaultAllocationStrategyLowestCost)
	}

	if *nodeTemplateCacheMaxSize <= 0 {
		klog.Fatalf("Invalid value for --node-template-cache-max-size: %d, must be > 0", *nodeTemplateCacheMaxSize)
	}

	return internalopts.InternalOptions{
		ProjectNumber:                                *projectNumber,
		Location:                                     *location,
		AutoscalerNames:                              parsedAutoscalerNames,
		CccNodeAutoprovisioningEnabled:               *cccNodeAutoprovisioningEnabled,
		DeletedCccNodePoolCleanupEnabled:             *deletedCccNodePoolCleanupEnabled,
		MaxAutoprovisionedNodeGroupCount:             *maxAutoprovisionedNodeGroupCount,
		UseCapacityRequests:                          *useCapacityRequests,
		UseAutoscalerVisibility:                      *useAutoscalerVisibility,
		EmitNoScaleUpCAVizEvents:                     *emitNoScaleUpCAVizEvents,
		EmitNoScaleDownCAVizEvents:                   *emitNoScaleDownCAVizEvents,
		IncludePerMigStatusesInCAViz:                 *includePerMigStatusesInCAViz,
		EmitNapInfoInCAViz:                           *emitNapInfoInCAViz,
		Profile:                                      *profile,
		PvmUnfitnessPenaltyEnabled:                   *pvmUnfitnessPenaltyEnabled,
		AutopilotEnabled:                             *autopilotEnabled,
		NodePoolUpdatesEnabled:                       *nodePoolUpdatesEnabled,
		NapDefaultMachineTypeFamily:                  *napDefaultMachineTypeFamily,
		GeneralPurposeMachineFamilies:                parsedGpMachineFamilies,
		EkMachineTypes:                               *ekMachineTypes,
		E4aMachineTypes:                              *e4aMachineTypes,
		E4MachineTypes:                               *e4MachineTypes,
		EkDownsizeConfig:                             *ekDownsizeConfig,
		E4aDownsizeConfig:                            *e4aDownsizeConfig,
		E4DownsizeConfig:                             *e4DownsizeConfig,
		IsClusterUsingDPV1:                           *isClusterUsingDPV1,
		GceEndpoint:                                  *gceEndpoint,
		ClusterScaleToZeroEnabled:                    *clusterScaleToZeroEnabled,
		ClusterScaleToZeroDelay:                      *clusterScaleToZeroDelay,
		CompactPlacementEnabled:                      *compactPlacementEnabled,
		MaxCompactPlacementNodes:                     parsedMaxCompactPlacementNodes,
		MaxProvReqBinpackingDuration:                 *maxProvReqBinpackingDuration,
		ProvisioningLabelEnabled:                     *provisioningLabelEnabled,
		AutopilotHigherMaxPodsPerNode:                *autopilotHigherMaxPodsPerNode,
		DefragEnabled:                                *defragEnabled,
		DefragPlugins:                                *defragPlugins,
		DefragCandidateLimit:                         *defragCandidateLimit,
		DefragCandidateNodeLimit:                     *defragCandidateNodeLimit,
		DefragMaxDelay:                               *defragMaxDelay,
		DefragScaleUpTimeout:                         *defragScaleUpTimeout,
		DefragScaleDownTimeout:                       *defragScaleDownTimeout,
		DefragScaleDownDelay:                         *defragScaleDownDelay,
		MaxLoopsBeforeAdmission:                      *maxLoopsBeforeAdmission,
		TpuAutoprovisioningEnabled:                   *tpuAutoprovisioningEnabled,
		EnableUserAnyZoneSelection:                   *enableUserAnyZoneSelection,
		SpecificTypeReservationMatchEnabled:          *specificTypeReservationMatchEnabled,
		SpecificTypeReservationWithoutMatchEnabled:   *specificTypeReservationWithoutMatchEnabled,
		ReservationsAnyLocationPolicyOverride:        *reservationsAnyLocationPolicyOverride,
		ExtendedDurationPodsUpgradeNodesTaintPerLoop: *extendedDurationPodsUpgradeNodesTaintPerLoop,
		ReservationBlocksEnabled:                     *reservationBlocksEnabled,
		ReservationSubBlockDeduplicationEnabled:      *reservationSubBlockDeduplicationEnabled,
		GCEFlexAdvisorEnabled:                        *gceFlexAdvisorEnabled,
		CSNCAFlag:                                    internalopts.CSNStatus(*csnStatus),
		CSNDefaultRefreshFrequency:                   *csnDefaultRefreshFrequency,
		CSNInitialNodeBackoffDuration:                *csnInitialNodeBackoffDuration,
		CSNMaxNodeBackoffDuration:                    *csnMaxNodeBackoffDuration,
		CSNNodeBackoffResetTimeout:                   *csnNodeBackoffResetTimeout,
		CSNNodeBackoffUseJitter:                      *csnNodeBackoffUseJitter,
		EkvmsFixerEnabled:                            *ekvmsFixerEnabled,
		EkvmsFixerInterval:                           *ekvmsFixerInterval,
		EkvmsConcurrentResizeWorkers:                 *ekvmsConcurrentResizeWorkers,
		EkAutoprovisioning:                           *ekAutoprovisioning,
		E4aAutoprovisioning:                          *e4aAutoprovisioning,
		E4Autoprovisioning:                           *e4Autoprovisioning,
		EkOnManagedNodesEnabled:                      *ekOnManagedNodesEnabled,
		E4aOnManagedNodesEnabled:                     *e4aOnManagedNodesEnabled,
		E4OnManagedNodesEnabled:                      *e4OnManagedNodesEnabled,
		EkLookaheadMaxWorkloadSeparations:            *ekLookaheadMaxWorkloadSeparations,
		E4aLookaheadMaxWorkloadSeparations:           *e4aLookaheadMaxWorkloadSeparations,
		E4LookaheadMaxWorkloadSeparations:            *e4LookaheadMaxWorkloadSeparations,
		EkLookaheadPodStrategy:                       *ekLookaheadPodStrategy,
		E4aLookaheadPodStrategy:                      *e4aLookaheadPodStrategy,
		E4LookaheadPodStrategy:                       *e4LookaheadPodStrategy,
		LookaheadChurnCircuitBreakerConfig:           *lookaheadChurnCircuitBreakerConfig,
		MachineConfigEnabled:                         *machineConfigEnabled,
		CvmMachineConfigEnabled:                      *cvmMachineConfigEnabled,
		MachineConfigRefreshInterval:                 *machineConfigRefreshInterval,
		MultiNetworkSupportEnabled:                   *multiNetworkSupportEnabled,
		AllowlistedSystemLabels:                      *allowlistedSystemLabels,
		AllowlistedSystemLabelPatterns:               *allowlistedSystemLabelPatterns,
		BootDiskSelectorEnabled:                      *bootDiskSelectorEnabled,
		WIImagePullMinVersion:                        wiImagePullMinVersion,
		DisableWIImagePullForRiptide:                 *disableWIImagePullForRiptide,
		CpMaxParallelOps:                             *cpMaxParallelOps,
		CpMaxQueuedOps:                               *cpMaxQueuedOps,
		MultitenancyEnabled:                          *multitenancyEnabled,
		SystemNamespaces:                             parsing.GetSystemNamespaces(*systemNamespaces),
		FutureReservationsBackoffEnabled:             *futureReservationsBackoffEnabled,
		ClusterHash:                                  *clusterHash,
		ParentProduct:                                *parentProduct,
		EnableKwokGceReconciler:                      *enableKwokGceReconciler,
		KwokGceReconcilerInterval:                    *kwokGceReconcilerInterval,
		KwokGceReconcilerWorkers:                     *kwokGceReconcilerWorkers,
		EkvmsMinVmSize:                               ekMinVmSize,
		EkvmsIncrementStep:                           ekIncrementStep,
		EkvmsAllocationSafetyBuffer:                  safetyBuffer,
		EnableConsumablePuller:                       *enableConsumablePuller,
		MachineSerenityLabelsEnabled:                 *machineSerenityLabelsEnabled,
		PendingPodsMetricEnabled:                     *pendingPodsMetricEnabled,
		ResolveInstanceRefUsingNodePoolLabel:         *resolveInstanceRefUsingNodePoolLabel,
		MetricsPerCccEnabled:                         *metricsPerCccEnabled,
		PendingPodsPerCccMetricEnabled:               *pendingPodsPerCccMetricEnabled,
		ProvisioningErrorDetailsEnabled:              *provisioningErrorDetailsEnabled,
		EnhancedCrdStatusReporting:                   *enhancedCrdStatusReporting,
		ScaleUpPerCccMetricsEnabled:                  *scaleUpPerCccMetricsEnabled,
		ZoneTypesEnabled:                             *zoneTypesEnabled,
		EnableComputeClassMinCapacity:                *enableComputeClassMinCapacity,
		EnableComputeClassConfigHash:                 *enableComputeClassConfigHash,
		ComputeClassConfigDriftReporting:             *computeClassConfigDriftReporting,
		EnableComputeClassScaleDownStatus:            *enableComputeClassScaleDownStatus,
		ScaleDownBlockingNodeLabels:                  parsedScaleDownBlockingNodeLabels,
		ScaleDownPriorityTaintKey:                    strings.TrimSpace(*scaleDownPriorityTaintKey),
		CccAllowedSystemLabels:                       parsedCccAllowedSystemLabels,
		NapMaxNodes:                                  *napMaxNodes,
		NodeWatchLabelSelector:                       *nodeWatchLabelSelector,
		NodeWatchFieldSelector:                       *nodeWatchFieldSelector,
		PodWatchLabelSelector:                        *podWatchLabelSelector,
		PodWatchFieldSelector:                        *podWatchFieldSelector,
		DaemonSetMutationEnabled:                     *daemonSetMutationEnabled,
		ClusterDefaultAllocationStrategy:             internalopts.ClusterDefaultAllocationStrategy(*clusterDefaultAllocationStrategy),
		ExperimentsConfigMap:                         *experimentsConfigMap,
		KarpenterEnabled:                             *karpenterEnabled,
		FilterMigsByClusterNameEnabled:               *filterMigsByClusterNameEnabled,
		LockWaitWatchdogEnabled:                      *enableLockWaitWatchdog,
		FilterPVStorageClassIndex:                    *filterPVStorageClassIndex,
		NodeTemplateCacheMaxSize:                     *nodeTemplateCacheMaxSize,
		FlagOverrideResult:                           flagOverrideResult,
	}
}

func parseCommaSeparatedList(val string) []string {
	var parsed []string
	if val != "" {
		for _, item := range strings.Split(val, ",") {
			trimmed := strings.TrimSpace(item)
			if trimmed != "" {
				parsed = append(parsed, trimmed)
			}
		}
	}
	return parsed
}
