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

// Best-effort snapshot of production-like BUT configuration (synced 2026-12-11,
// targeting GKE 1.37 / CA 37.x). There is no automated sync with production;
// values represent a point-in-time approximation and may drift over time.

package integration

import (
	"fmt"
	"math"
	"time"

	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	config "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	csnmetadata "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/metadata"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	resizable_types "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	kubelet_config "k8s.io/kubernetes/pkg/kubelet/apis/config"
	ossconfig "sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/scheduler"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

const (
	// ProdDefaultCaVersion is a recent production Cluster Autoscaler version.
	ProdDefaultCaVersion = "37.999.0"
	// ProdDefaultCurrentMasterVersion is a recent GKE master version.
	ProdDefaultCurrentMasterVersion = "1.37.3-gke.1500000"

	prodEkClusterBackoffThresholdsJSON = `{"errors":[{"name":"guestAgentResizeTimeout","threshold":3},{"name":"timeoutError","threshold":3},{"name":"rateLimitExceededError","threshold":3},{"name":"quotaExceededError","threshold":3}],"upsizeTriesThreshold":3,"minCaVersion":"0.0.0","status":"STATUS_ENABLED"}`
	// prodEkLookaheadPodsV1JSON matches the kcp_prod global tiered strategy (note: us-central1
	// has a regional instant mitigation override in kcp_prod, but global prod uses this strategy).
	prodEkLookaheadPodsV1JSON = `{"tieredStrategy":{"tiers":[{"numLookaheadPods":0,"minTargetNodesCpu":0},{"numLookaheadPods":3,"lookaheadPodMilliCpu":6000,"lookaheadPodMemKib":20971520,"minTargetNodesCpu":1}]},"minCaVersion":"0.0.0","status":"STATUS_ENABLED"}`
)

// ProdAutoscalingOptions returns OSS autoscaling options matching the production GKE Standard
// Cluster Autoscaler manifest, built on top of ossconfig.DefaultAutoscalingOptions() with GKE
// PostProcessOssOptions parity.
func ProdAutoscalingOptions() ossconfig.AutoscalingOptions {
	opts := ossconfig.DefaultAutoscalingOptions()
	opts.ClusterName = defaultCluster
	opts.BalanceSimilarNodeGroups = true
	opts.NodeGroupDefaults.IgnoreDaemonSetsUtilization = true
	opts.IgnoreMirrorPodsUtilization = true
	opts.SkipNodesWithLocalStorage = false
	opts.ScaleDownDelayAfterAdd = 0
	opts.ScaleDownDelayAfterDelete = 10 * time.Second
	opts.MaxDrainParallelism = 100
	opts.MaxScaleDownParallelism = 100
	opts.DrainPriorityConfig = []kubelet_config.ShutdownGracePeriodByPodPriority{
		{Priority: 0, ShutdownGracePeriodSeconds: 3600},
		{Priority: 1000000000, ShutdownGracePeriodSeconds: 600},
	}
	opts.NodeRemovalLatencyTrackingEnabled = true
	opts.MaxNodeSkipEvalTimeTrackerEnabled = true
	opts.DebuggingSnapshotEnabled = true
	opts.DaemonSetEvictionForEmptyNodes = true
	opts.NodeDeleteDelayAfterTaint = time.Second
	opts.DynamicNodeDeleteDelayAfterTaintEnabled = true
	opts.NodeDeletionBatcherInterval = 5 * time.Second
	opts.NodeInfoCacheExpireTime = 10 * time.Minute
	opts.MaxTotalUnreadyPercentage = 101
	opts.MaxNodeGroupBinpackingDuration = 7 * time.Second
	opts.MaxNodesPerScaleUp = 1000
	opts.MaxCoresTotal = 12_800_000
	opts.MaxMemoryTotal = 256_000_000 * units.GiB
	opts.ParallelScaleUp = true
	opts.AsyncNodeGroupsEnabled = true
	opts.ProvisioningRequestEnabled = true
	opts.ProactiveScaleupEnabled = true
	opts.BypassedSchedulers = scheduler.SchedulersMap([]string{
		"default-scheduler",
		"gke.io/default-scheduler",
		"gke.io/optimize-utilization-scheduler",
		"gke.io/high-throughput-scheduler",
		"gke.io/first-fit",
	})
	// CapacitybufferControllerEnabled, CapacityBufferReadyReplicasEnabled, and CapacityQuotasEnabled
	// stay false until DefaultAutoscalingBuilder wires a fake controller-runtime Manager (b.manager
	// is nil in pkg/autoscaler/builder.go) and full CapacityBufferClient.
	opts.CapacitybufferControllerEnabled = false
	opts.CapacityBufferReadyReplicasEnabled = false
	opts.CapacityQuotasEnabled = false
	opts.CapacitybufferPodInjectionEnabled = true
	opts.ForceDeleteFailedNodes = true
	opts.ForceDeleteLongUnregisteredNodes = true
	opts.FastpathBinpackingEnabled = true
	opts.GracefulDegradationEnabled = true
	opts.InterPodAffinityHostnameFastPath = true
	opts.ExpanderNames = "edp-filter,snowflake,mppn-filter,fleet-efficiency,gke-price"
	opts.StartupTaintPrefixes = []string{"readiness.k8s.io/"}
	opts.StatusTaints = []string{
		defrag.HardTaint,
		defrag.SoftTaint,
		resizable_types.BPResizeTaint.Key,
		csnmetadata.BufferAssignmentKey,
		csnmetadata.SuspendedTaintKey,
	}
	opts.GCEOptions.LocalSSDDiskSizeProvider =
		localssdsize.NewDynamicLocalSSDDiskSizeProvider(machinetypes.LocalSSDDiskSizes)
	return opts
}

// prodInternalOptions returns GKE-internal autoscaling options matching the production GKE Standard
// Cluster Autoscaler manifest. Every call returns fresh maps and slices to avoid shared mutable state.
func prodInternalOptions() config.InternalOptions {
	return config.InternalOptions{
		Location:                                     defaultLocation,
		ClusterHash:                                  "12345678",
		Profile:                                      "default",
		IsClusterUsingDPV1:                           true,
		AllowlistedSystemLabels:                      "cloud.google.com/gke-boot-disk,cloud.google.com/gke-boot-disk-size,cloud.google.com/gke-gpu-driver-version,cloud.google.com/gke-nccl-fastsocket,cloud.google.com/pods-per-node,cloud.google.com/gke-location-hint,cloud.google.com/gke-workload-type,cloud.google.com/gke-nodepool-group-name,cloud.google.com/gke-tpu-ici-resiliency,cloud.google.com/gke-host-maintenance-interval,cloud.google.com/gke-tpu-auto-restart",
		AllowlistedSystemLabelPatterns:               `^cloud\.google\.com\.node-restriction\.kubernetes\.io/gke-secondary-boot-disk-[a-zA-Z0-9-]+$,^cloud\.google\.com\/rm-tags-billing_[0-9]+$`,
		CccNodeAutoprovisioningEnabled:               true,
		MaxAutoprovisionedNodeGroupCount:             999999,
		NapMaxNodes:                                  1000,
		NapDefaultMachineTypeFamily:                  "e2",
		PvmUnfitnessPenaltyEnabled:                   true,
		NodePoolUpdatesEnabled:                       true,
		CompactPlacementEnabled:                      true,
		MaxCompactPlacementNodes:                     prodMaxCompactPlacementNodes(),
		MaxProvReqBinpackingDuration:                 4 * time.Minute,
		ProvisioningLabelEnabled:                     true,
		DefragEnabled:                                true,
		DefragPlugins:                                "daemonset,recycling,high-priority-migration,resizable-vm-consolidation,failed-nodes",
		DefragCandidateLimit:                         10,
		DefragCandidateNodeLimit:                     20,
		DefragMaxDelay:                               5 * time.Minute,
		DefragScaleUpTimeout:                         10 * time.Minute,
		DefragScaleDownTimeout:                       5 * time.Minute,
		MaxLoopsBeforeAdmission:                      5,
		TpuAutoprovisioningEnabled:                   true,
		EnableUserAnyZoneSelection:                   true,
		SpecificTypeReservationMatchEnabled:          true,
		ExtendedDurationPodsUpgradeNodesTaintPerLoop: 10,
		GCEFlexAdvisorEnabled:                        true,
		CSNCAFlag:                                    config.CSNUnspecified,
		CSNDefaultRefreshFrequency:                   24 * time.Hour,
		CSNInitialNodeBackoffDuration:                5 * time.Minute,
		CSNMaxNodeBackoffDuration:                    30 * time.Minute,
		CSNNodeBackoffResetTimeout:                   3 * time.Hour,
		CSNNodeBackoffUseJitter:                      true,
		EkvmsFixerEnabled:                            true,
		EkvmsFixerInterval:                           10 * time.Second,
		EkvmsConcurrentResizeWorkers:                 100,
		EkAutoprovisioning:                           string(resizable_types.EkAutoprovisioningUnspecified),
		E4aAutoprovisioning:                          string(resizable_types.E4aAutoprovisioningUnspecified),
		E4Autoprovisioning:                           string(resizable_types.E4AutoprovisioningUnspecified),
		EkvmsMinVmSize:                               apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2"), apiv1.ResourceMemory: resource.MustParse("4Gi")},
		EkvmsIncrementStep:                           apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2"), apiv1.ResourceMemory: resource.MustParse("1Mi")},
		EkvmsAllocationSafetyBuffer:                  apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("0"), apiv1.ResourceMemory: resource.MustParse("500Mi")},
		MachineConfigEnabled:                         true,
		CvmMachineConfigEnabled:                      true,
		MachineConfigRefreshInterval:                 5 * time.Minute,
		CpMaxParallelOps:                             90,
		CpMaxQueuedOps:                               200,
		EnableConsumablePuller:                       true,
		MachineSerenityLabelsEnabled:                 true,
		DisableWIImagePullForRiptide:                 true,
		PendingPodsMetricEnabled:                     false, // Disabled in tests: RegisterPendingPodsCollector panics on duplicate MustRegister across tests in the same process.
		ResolveInstanceRefUsingNodePoolLabel:         true,
		MetricsPerCccEnabled:                         true,
		PendingPodsPerCccMetricEnabled:               false, // Disabled in tests: RegisterPendingPodsPerCccCollector panics on duplicate MustRegister across tests in the same process.
		ScaleUpPerCccMetricsEnabled:                  true,
		EnhancedCrdStatusReporting:                   true,
		ZoneTypesEnabled:                             true,
		EnableComputeClassMinCapacity:                true,
		DaemonSetMutationEnabled:                     true,
		FilterMigsByClusterNameEnabled:               true,
		LockWaitWatchdogEnabled:                      false, // Disabled in tests to prevent os.Exit
		NodeTemplateCacheMaxSize:                     2000,
		UseAutoscalerVisibility:                      true,
		EmitNoScaleUpCAVizEvents:                     true,
		EmitNoScaleDownCAVizEvents:                   true,
		EmitNapInfoInCAViz:                           true,
		SystemNamespaces:                             prodSystemNamespaces(),
	}
}

func prodMaxCompactPlacementNodes() map[string]int64 {
	return map[string]int64{
		"a2":  1500,
		"a3":  1500,
		"a4":  1500,
		"c2":  1500,
		"c2d": 1500,
		"c3":  1500,
		"c3d": 1500,
		"c4":  1500,
		"c4d": 1500,
		"c4n": 1500,
		"g2":  1500,
		"g4":  1500,
		"h3":  1500,
		"h4d": 1500,
		"n2":  1500,
		"n2d": 1500,
		"z4d": 1500,
	}
}

func prodSystemNamespaces() []string {
	return []string{
		"kube-system",
		"gke-gmp-system",
		"gmp-system",
		"gke-managed-cim",
		"gke-managed-volumepopulator",
		"gke-managed-checkpointing",
		"gkebackup",
		"gke-managed-lustrecsi",
		"gke-managed-otel",
		"gke-managed-mldiagnostics",
		"gke-managed-networking-dra-driver",
		"gke-managed-pod-snapshots",
		"gke-managed-slurm",
		"gke-managed-ambient",
	}
}

// ProdExperiments returns fresh maps of CA-consumed Giraffe experiments active in kcp_prod:
//   - featureFlags: boolean and MinCAVersion/MinGKEVersion toggle flags (true = enabled in prod,
//     false = explicitly disabled in prod). Applied via TestConfig.WithExperiments ("0.0.0") and
//     TestConfig.WithoutExperiments ("999.999.999").
//   - valueFlags: non-boolean string configuration values (timeouts, intervals, machine types,
//     and compound/JSON settings).
//
// For partially rolled-out studies, the target new values being rolled out are applied.
func ProdExperiments() (map[string]bool, map[string]string) {
	featureFlags := map[string]bool{
		// Boolean flags:
		experiments.ConsumableReservationExperimentName:                  true,
		experiments.EkDownsizeNonResizableFlag:                           true,
		experiments.FlexStartNonQueuedTrickleModeEnabledFlag:             true,
		experiments.ComputeClassCapacityBuffersFlag:                      true,
		experiments.ComputeClassCapacityBuffersCleanupFlag:               false,
		experiments.BalloonPodIpprResizeEnabledFlag:                      true,
		experiments.SliceOfHardwareReservationSteerLocalSSDFlag:          true,
		experiments.SliceOfHardwareReservationSteerLocalSSD2Flag:         true,
		experiments.MultitenancyScaleToZeroProcessorFlag:                 true,
		experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag: true,

		// MinCAVersion / MinGKEVersion flags (100% globally rolled out in kcp_prod):
		experiments.FleetEfficiencyStrategyMinCAVersionFlag:                            true,
		experiments.FlexAdvisorDWSMinCAVersionFlag:                                     true,
		experiments.FlexAdvisorEnableReservationSpecificMigsProcessingMinCAVersionFlag: true,
		experiments.DemandFungibilityImpactTrackingMinCAVersionFlag:                    true,
		experiments.ColdStandbyNodesMinCAVersionFlag:                                   true,
		experiments.ColdStandbyNodesAutopilotSoHWFlag:                                  true,
		experiments.ColdStandbyNodesBackoffMinCAVersionFlag:                            true,
		experiments.ComputeClassCapacityBuffersMinCAVersionFlag:                        true,
		experiments.ResourcePolicyPullerFlag:                                           true,
		experiments.ReservationSubblocksTargetingEnabledFlag:                           true,
		experiments.ProvisioningRequestsRLAEnabledFlag:                                 true,
		experiments.FlexStartNonQueuedEnabledFlag:                                      true,
		experiments.FlexStartNonQueuedNAPEnabledFlag:                                   true,
		experiments.FlexStartNonQueuedIgnoreStockoutErrorsEnabledFlag:                  true,
		experiments.FlexStartNonQueuedTrickleModeMinCAVersionFlag:                      true,
		experiments.CapacityCheckWaitTimeSecondsFlexStartEnabledFlag:                   true,
		experiments.CapacityCheckWaitTimeSecondsMultiHostTpuEnabledFlag:                true,
		experiments.NodePoolConsolidationDelayMinCAVersionFlag:                         true,
		experiments.PodTopologySpreadCCCMinCAVersionFlag:                               true,
		experiments.PodTopologySpreadNodeBasedMinCAVersionFlag:                         true,
		experiments.PodTopologySpreadZonalMinCAVersionFlag:                             true,
		experiments.HtnapMinCAVersionFlag:                                              true,
		experiments.AutopilotArmMachineFallbacksMinCAVersionFlag:                       true,
		experiments.AutopilotE4MinVersionFlag:                                          true,
		experiments.AutopilotE4ExtendedFallbacksMinCAVersionFlag:                       true,
		experiments.AutopilotE4aNoResizeMinVersionFlag:                                 true,
		experiments.AutopilotE4aWithResizeMinVersionFlag:                               true,
		experiments.E4AOnManagedNodesMinCAVersionFlag:                                  true,
		experiments.EKOnManagedNodesMinCAVersionFlag:                                   true,
		experiments.EnableResizableVmEdpMinGKEVersionFlag:                              true,

		// MinCAVersion flags partially rolled out in kcp_prod (target new values applied):
		experiments.PayPerPodFleetEfficiencyMinCAVersionFlag:           true,
		experiments.BalloonPodIpprResizeMinCAVersionFlag:               true,
		experiments.AutopilotE4PrioritizationMinCAVersionFlag:          true,
		experiments.ExtendedDurationPodsOnManagedNodesMinCAVersionFlag: true,
		experiments.EkFineGrainedResizeMinCAVersionFlag:                true,
	}
	valueFlags := map[string]string{
		// 100% globally rolled out in kcp_prod:
		experiments.FlexAdvisorAwaitInstanceAvailabilityTimeoutSecondsFlag:   "7",
		experiments.CapacityCheckWaitTimeSecondsDefaultValueGpuFlag:          "180",
		experiments.CapacityCheckWaitTimeSecondsNonFlexValueMultiHostTpuFlag: "900",
		experiments.NodeProvisionTimeSingleHostTPU:                           "900",
		experiments.EkMachineTypesFlag:                                       "ek-standard-8,ek-standard-16,ek-standard-32",
		experiments.EkLookaheadPodsV1Flag:                                    prodEkLookaheadPodsV1JSON,
		experiments.EkLookaheadMaxWorkloadSeparationsFlag:                    "1,0.0.0",
		experiments.ResizableClusterBackoffCustomThresholdsPerErrorTypeFlag:  prodEkClusterBackoffThresholdsJSON,

		// Partially rolled out in kcp_prod (target new values applied):
		experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag:        "30",
		experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "40",
		experiments.EkFineGrainedResizeIncrementStepFlag:              "1",
	}
	return featureFlags, valueFlags
}

// NewProdStandardTestConfig returns a TestConfig pre-configured to match a production GKE Standard
// regional cluster (BALANCED profile, 1.37/HEAD manifest flags, and active kcp_prod experiments).
func NewProdStandardTestConfig() *TestConfig {
	cfg := NewTestConfig()
	cfg.CaVersion = ProdDefaultCaVersion
	cfg.Cluster.CurrentMasterVersion = ProdDefaultCurrentMasterVersion
	cfg.Cluster.ReleaseChannel = &gke_api_beta.ReleaseChannel{Channel: "REGULAR"}
	cfg.Cluster.Autoscaling.AutoscalingProfile = "BALANCED"
	cfg.Cluster.DefaultMaxPodsConstraint = &gke_api_beta.MaxPodsConstraint{MaxPodsPerNode: 110}
	cfg.BaseOptions = &config.AutoscalingOptions{
		AutoscalingOptions: ProdAutoscalingOptions(),
		InternalOptions:    prodInternalOptions(),
	}
	featureFlags, valueFlags := ProdExperiments()
	for flag, enabled := range featureFlags {
		if enabled {
			cfg.WithExperiments(flag)
		} else {
			cfg.WithoutExperiments(flag)
		}
	}
	cfg.WithExperimentOverrides(nil, valueFlags)
	return cfg
}

// NewProdAutopilotTestConfig returns a TestConfig pre-configured to match a production GKE Autopilot
// cluster (OPTIMIZE_UTILIZATION profile, Autopilot flags, active kcp_prod experiments, and AutopilotE4Stateful).
func NewProdAutopilotTestConfig() *TestConfig {
	cfg := NewProdStandardTestConfig()
	cfg.BaseOptions.AutopilotEnabled = true
	cfg.BaseOptions.IsClusterUsingDPV1 = false
	// UseCapacityRequests stays false in tests because initCapacityRequestProcessors blocks in
	// factory.WaitForCacheSync against an empty rest.Config.
	cfg.BaseOptions.UseCapacityRequests = false
	// GeneralPurposeMachineFamilies stays empty because AutopilotNapDefaultFallback is not active
	// in kcp_prod.
	cfg.BaseOptions.GeneralPurposeMachineFamilies = nil
	cfg.BaseOptions.Profile = "OPTIMIZE_UTILIZATION"
	cfg.BaseOptions.ForceDaemonSets = true
	cfg.BaseOptions.ClusterScaleToZeroEnabled = true
	cfg.BaseOptions.ClusterScaleToZeroDelay = 3 * time.Hour
	cfg.BaseOptions.DefragPlugins = "daemonset,recycling,nodepool-drain,high-priority-migration,resizable-vm-consolidation,failed-nodes"
	cfg.BaseOptions.ScaleDownDelayAfterDelete = 5 * time.Second
	cfg.BaseOptions.ScaleDownDelayAfterFailure = 5 * time.Second
	cfg.BaseOptions.NodeGroupDefaults.ScaleDownUnneededTime = time.Minute
	cfg.BaseOptions.NodeGroupDefaults.ScaleDownUnreadyTime = 5 * time.Minute
	cfg.BaseOptions.NodeGroupDefaults.ScaleDownUtilizationThreshold = 0.85
	cfg.BaseOptions.NodeGroupDefaults.ScaleDownGpuUtilizationThreshold = 0.85
	cfg.BaseOptions.ScanInterval = 5 * time.Second
	cfg.BaseOptions.UnremovableNodeRecheckTimeout = 20 * time.Second
	cfg.BaseOptions.MaxScaleDownParallelism = 150
	cfg.BaseOptions.MaxConcurrentNodesTainting = 10
	cfg.BaseOptions.DaemonSetEvictionForEmptyNodes = false
	cfg.BaseOptions.ExpendablePodsPriorityCutoff = -math.MaxInt64
	cfg.Cluster.Autopilot = &gke_api_beta.Autopilot{Enabled: true}
	cfg.Cluster.NetworkConfig = &gke_api_beta.NetworkConfig{DatapathProvider: "ADVANCED_DATAPATH"}
	cfg.Cluster.WorkloadIdentityConfig = &gke_api_beta.WorkloadIdentityConfig{
		WorkloadPool: fmt.Sprintf("%s.svc.id.goog", cfg.ProjectID),
	}
	cfg.Cluster.AddonsConfig = &gke_api_beta.AddonsConfig{
		DnsCacheConfig: &gke_api_beta.DnsCacheConfig{Enabled: true},
	}
	cfg.Cluster.DefaultMaxPodsConstraint = nil
	cfg.Cluster.Autoscaling.EnableNodeAutoprovisioning = true
	cfg.Cluster.Autoscaling.AutoscalingProfile = "OPTIMIZE_UTILIZATION"
	cfg.Cluster.Autoscaling.ResourceLimits = []*gke_api_beta.ResourceLimit{
		{ResourceType: "cpu", Maximum: 1_000_000_000},
		{ResourceType: "memory", Maximum: 1_000_000_000},
		{ResourceType: "nvidia-tesla-t4", Maximum: 1_000_000_000},
		{ResourceType: "nvidia-tesla-a100", Maximum: 1_000_000_000},
	}
	cfg.Cluster.Autoscaling.AutoprovisioningNodePoolDefaults = &gke_api_beta.AutoprovisioningNodePoolDefaults{
		ImageType: "COS_CONTAINERD",
		Management: &gke_api_beta.NodeManagement{
			AutoUpgrade: true,
			AutoRepair:  true,
		},
		UpgradeSettings: &gke_api_beta.UpgradeSettings{
			MaxSurge: 1,
		},
	}
	cfg.WithExperiments(experiments.AutopilotE4StatefulMinCAVersionFlag)
	return cfg
}
