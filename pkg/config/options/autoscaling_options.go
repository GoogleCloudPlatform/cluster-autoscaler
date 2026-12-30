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

package options

import (
	"slices"
	"time"

	apiv1 "k8s.io/api/core/v1"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
)

const (
	AutoscalerNameAnnotation  = "autoscaling.gke.io/autoscaler-name"
	UnannotatedAutoscalerName = "*"
	StandardAutoscalerName    = "autoscaling.gke.io/standard"
	SolverAutoscalerName      = "autoscaling.gke.io/solver"
)

// HandlesUnannotated returns true if this CA instance handles unannotated
// ComputeClasses, i.e. if it's a single CA or the instance with
// UnannotatedAutoscalerName.
// Controllers that mustn't run in multiple CA instances run only in
// the instance that handles unannotated ComputeClasses.
func HandlesUnannotated(autoscalerNames []string) bool {
	return len(autoscalerNames) == 0 || slices.Contains(autoscalerNames, UnannotatedAutoscalerName)
}

type AutoscalingOptions struct {
	config.AutoscalingOptions // OSS options
	InternalOptions
}

type InternalOptions struct {
	ProjectNumber                                int
	Location                                     string
	AutoscalerNames                              []string
	CccNodeAutoprovisioningEnabled               bool
	DeletedCccNodePoolCleanupEnabled             bool
	MaxAutoprovisionedNodeGroupCount             int
	UseCapacityRequests                          bool
	UseAutoscalerVisibility                      bool
	EmitNoScaleUpCAVizEvents                     bool
	EmitNoScaleDownCAVizEvents                   bool
	IncludePerMigStatusesInCAViz                 bool
	EmitNapInfoInCAViz                           bool
	Profile                                      string
	PvmUnfitnessPenaltyEnabled                   bool
	AutopilotEnabled                             bool
	NodePoolUpdatesEnabled                       bool
	NapDefaultMachineTypeFamily                  string
	GeneralPurposeMachineFamilies                []string
	EkMachineTypes                               string
	E4aMachineTypes                              string
	E4MachineTypes                               string
	EkDownsizeConfig                             string
	E4aDownsizeConfig                            string
	E4DownsizeConfig                             string
	IsClusterUsingDPV1                           bool
	GceEndpoint                                  string
	ClusterScaleToZeroEnabled                    bool
	ClusterScaleToZeroDelay                      time.Duration
	CompactPlacementEnabled                      bool
	MaxCompactPlacementNodes                     map[string]int64
	MaxProvReqBinpackingDuration                 time.Duration
	ProvisioningLabelEnabled                     bool
	AutopilotHigherMaxPodsPerNode                bool
	DefragEnabled                                bool
	DefragPlugins                                string
	DefragMaxDelay                               time.Duration
	DefragCandidateLimit                         int
	DefragCandidateNodeLimit                     int
	DefragScaleUpTimeout                         time.Duration
	DefragScaleDownTimeout                       time.Duration
	DefragScaleDownDelay                         time.Duration
	MaxLoopsBeforeAdmission                      int
	TpuAutoprovisioningEnabled                   bool
	EnableUserAnyZoneSelection                   bool
	SpecificTypeReservationMatchEnabled          bool
	SpecificTypeReservationWithoutMatchEnabled   bool
	ReservationsAnyLocationPolicyOverride        bool
	ExtendedDurationPodsUpgradeNodesTaintPerLoop int
	ReservationBlocksEnabled                     bool
	ReservationSubBlockDeduplicationEnabled      bool
	GCEFlexAdvisorEnabled                        bool
	CSNEnabled                                   bool
	CSNCAFlag                                    CSNStatus
	CSNDefaultRefreshFrequency                   time.Duration
	CSNInitialNodeBackoffDuration                time.Duration
	CSNMaxNodeBackoffDuration                    time.Duration
	CSNNodeBackoffResetTimeout                   time.Duration
	CSNNodeBackoffUseJitter                      bool
	EkvmsFixerEnabled                            bool
	EkvmsFixerInterval                           time.Duration
	EkvmsConcurrentResizeWorkers                 int
	EkAutoprovisioning                           string
	E4aAutoprovisioning                          string
	E4Autoprovisioning                           string
	EkOnManagedNodesEnabled                      bool
	E4aOnManagedNodesEnabled                     bool
	E4OnManagedNodesEnabled                      bool
	EkLookaheadMaxWorkloadSeparations            int
	E4aLookaheadMaxWorkloadSeparations           int
	E4LookaheadMaxWorkloadSeparations            int
	EkLookaheadPodStrategy                       string
	E4aLookaheadPodStrategy                      string
	E4LookaheadPodStrategy                       string
	LookaheadChurnCircuitBreakerConfig           string
	LookaheadDaemonSetClampingEnabled            bool
	MachineConfigEnabled                         bool
	CvmMachineConfigEnabled                      bool
	MachineConfigRefreshInterval                 time.Duration
	MultiNetworkSupportEnabled                   bool
	AllowlistedSystemLabels                      string
	AllowlistedSystemLabelPatterns               string
	BootDiskSelectorEnabled                      bool
	WIImagePullMinVersion                        *version.Version
	DisableWIImagePullForRiptide                 bool
	CpMaxParallelOps                             int
	CpMaxQueuedOps                               int
	MultitenancyEnabled                          bool
	SystemNamespaces                             []string
	FutureReservationsBackoffEnabled             bool
	EnableConsumablePuller                       bool
	ParentProduct                                string
	ClusterHash                                  string
	EnableKwokGceReconciler                      bool
	KwokGceReconcilerInterval                    time.Duration
	KwokGceReconcilerWorkers                     int
	EkvmsMinVmSize                               apiv1.ResourceList
	EkvmsIncrementStep                           apiv1.ResourceList
	EkvmsAllocationSafetyBuffer                  apiv1.ResourceList
	MachineSerenityLabelsEnabled                 bool
	DefaultReservedResourcesV2Enabled            bool
	PendingPodsMetricEnabled                     bool
	ResolveInstanceRefUsingNodePoolLabel         bool
	MetricsPerCccEnabled                         bool
	PendingPodsPerCccMetricEnabled               bool
	ScaleUpPerCccMetricsEnabled                  bool
	ProvisioningErrorDetailsEnabled              bool
	EnhancedCrdStatusReporting                   bool
	ZoneTypesEnabled                             bool
	EnableComputeClassMinCapacity                bool
	EnableComputeClassConfigHash                 bool
	ComputeClassConfigDriftReporting             bool
	EnableComputeClassScaleDownStatus            bool
	ComputeClassCapacityBuffersEnabled           bool
	ComputeClassCapacityBuffersCleanup           bool
	ScaleDownBlockingNodeLabels                  []string
	ScaleDownPriorityTaintKey                    string
	CccAllowedSystemLabels                       []string
	NapMaxNodes                                  int
	NodeWatchLabelSelector                       string
	NodeWatchFieldSelector                       string
	PodWatchLabelSelector                        string
	PodWatchFieldSelector                        string
	DaemonSetMutationEnabled                     bool
	BalloonPodIpprResizeEnabled                  bool
	ResizableVmUpsizeBeforeIpprPreemptionEnabled bool
	CapacityBuffersMetricsEndpointEnabled        bool
	ClusterDefaultAllocationStrategy             ClusterDefaultAllocationStrategy
	ExperimentsConfigMap                         string
	KarpenterEnabled                             bool
	FilterMigsByClusterNameEnabled               bool
	ResizableVmEdpEnabled                        bool
	AuthoritativeMachinesCacheEnabled            bool
	LockWaitWatchdogEnabled                      bool
	FilterPVStorageClassIndex                    bool
	NodeTemplateCacheMaxSize                     int
	FlagOverrideResult                           FlagOverrideResult
}

// FlagOverrideResult holds the output of processing --override_<flag> CLI arguments.
type FlagOverrideResult struct {
	Args            []string
	Stats           metrics.FlagOverrideStats
	OverriddenFlags map[string]bool
}

// HasFlagOverride reports whether the given defined CLI flag was explicitly specified
// via --override_<flagName> during ProcessFlagOverrides (even if its value matches the manifest CLI value).
func (r FlagOverrideResult) HasFlagOverride(flagName string) bool {
	return r.OverriddenFlags[flagName]
}

// CSNStatus represents the status of Cold Standby Nodes feature in CA.
type CSNStatus string

const (
	// CSN is forcibly enabled (regardless of the main experiment value).
	CSNEnabled CSNStatus = "ENABLED"
	// CSN is forcibly disabled (regardless of the main experiment value).
	CSNDisabled CSNStatus = "DISABLED"
	// Default: Uses experiment values.
	CSNUnspecified CSNStatus = "UNSPECIFIED"
)

// ClusterDefaultAllocationStrategy represents the default allocation strategy to use when scaling up.
type ClusterDefaultAllocationStrategy string

const (
	ClusterDefaultAllocationStrategyLowestCost      ClusterDefaultAllocationStrategy = "lowest-cost"
	ClusterDefaultAllocationStrategyFleetEfficiency ClusterDefaultAllocationStrategy = "fleet-efficiency"
)

// Valid names for AutoscalingOptions.ExpanderNames:
var (
	// PriceBasedImprovedExpanderName selects a node group that is the most cost-effective and consistent with
	// the preferred node size for the cluster
	PriceBasedImprovedExpanderName = "gke-price"
	// ScalabilityTestExpanderName selects a node group that has a preferred instance type.
	ScalabilityTestExpanderName = "scalability-test"
	// DefragExpanderName is a defrag expander added automatically if defrag is enabled
	DefragExpanderName = "defrag"
	// SnowflakeExpanderName selects snowflaked node groups, if available.
	SnowflakeExpanderName = "snowflake"
	// EdpExpanderName selects options with edp and lgtpp pods with the smallest
	// machine types for each unique ExtendedDurationPodsLabel. Otherwise, returns all the options without edp pods
	EdpExpanderName = "edp-filter"
	// MaxPodsPerNodeExpanderName filters options with too large max pods per node
	// value taking into account pods that can schedule on the node and current
	// number of nodes in a cluster.
	MaxPodsPerNodeExpanderName = "mppn-filter"
	// FleetEfficiencyExpanderName selects a node group with the highest GCE fleet efficiency score
	FleetEfficiencyExpanderName = "fleet-efficiency"
)
