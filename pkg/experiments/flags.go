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

package experiments

// Recommended Giraffe flag suffixes for version rollout gating and experiment mitigation.
// When using Manager.IsFeatureEnabled, only the feature prefix constant needs to be defined in this file.
const MinCAVersionSuffix = "::MinCAVersion"
const EnabledSuffix = "::Enabled"

const ProvisioningRequestsRLAEnabledFlag = "ProvisioningRequest::RecommendLocationsMinCAVersion"
const ProvisioningRequestsScaleDownUnreadyFlag = "ProvisioningRequest::ScaleDownUnreadyTimeSeconds"
const ProvisioningRequestsZeroOrMaxRoundUpEnabledFlag = "ProvisioningRequest::ZeroOrMaxRoundUpMinCAVersion"

const ResourcePolicyPullerFlag = "ResourcePolicyPuller::MinCAVersion"

const ProvisioningRequestBulkMigsFlag = "ProvisioningRequestBulkMigs::MinCAVersion"
const ProvisioningRequestMultiplePodSetsMinCAVersionFlag = "ProvisioningRequestMultiplePodSets::MinCAVersion"
const ProvisioningRequestMultiplePodSetsEnabledFlag = "ProvisioningRequestMultiplePodSets::Enabled"

const ProvisioningRequestObtainabilityStrategyMinCAVersionFlag = "ProvisioningRequestObtainabilityStrategy::MinCAVersion"
const ProvisioningRequestObtainabilityStrategyEnabledFlag = "ProvisioningRequestObtainabilityStrategy::Enabled"

const ProvisioningRequestAcceptedUpdatesPerLoopLimitFlag = "ProvisioningRequest::AcceptedUpdatesPerLoopLimit"

const FlexStartNonQueuedEnabledFlag = "FlexStartNonQueued::EnabledMinCAVersion"
const FlexStartNonQueuedNAPEnabledFlag = "FlexStartNonQueuedNAP::NAPMinCAVersion"
const FlexStartNonQueuedBulkMigsFlag = "FlexStartNonQueuedBulkMigs::MinCAVersion"
const FlexStartNonQueuedIgnoreStockoutErrorsEnabledFlag = "FlexStartNonQueuedIgnoreBulkStockout::EnabledMinCAVersion"
const FlexStartNonQueuedTrickleModeMinCAVersionFlag = "FlexStartNonQueuedTrickleMode::MinCAVersion"
const FlexStartNonQueuedTrickleModeEnabledFlag = "FlexStartNonQueuedTrickleMode::Enabled"

const RecommendLocationsDisabledForTPUFlag = "RecommendLocations::DisabledForTPUMinCAVersion"
const RecommendLocationsResourcePolicyFlag = "RecommendLocationsResourcePolicy::EnabledMinCAVersion"
const RecommendLocationsFlexAddInstancesFlag = "RecommendLocationsFlexAddInstances::EnabledMinCAVersion"

const ReservationSubblocksTargetingEnabledFlag = "ReservationSubblocksTargeting::EnabledMinCAVersion"

// ReservationSubBlockDeduplicationEnabledFlag controls whether NAP refuses to inject an atomically
// resized node group candidate targeting a reservation sub-block that is already targeted by
// another node group. See b/564377355.
const ReservationSubBlockDeduplicationEnabledFlag = "ReservationSubBlockDeduplication::EnabledMinCAVersion"

const CapacityCheckWaitTimeSecondsFlexStartEnabledFlag = "CapacityCheckWaitTimeSecondsFlexStart::EnabledMinCAVersion"
const CapacityCheckWaitTimeSecondsMultiHostTpuEnabledFlag = "CapacityCheckWaitTimeSecondsMultiHostTpu::EnabledMinCAVersion"
const CapacityCheckWaitTimeSecondsDefaultValueGpuFlag = "CapacityCheckWaitTimeSecondsGPU::DefaultValue"
const CapacityCheckWaitTimeSecondsNonFlexValueMultiHostTpuFlag = "CapacityCheckWaitTimeSecondsMultiHostTpu::NonFlexValue"
const CapacityCheckWaitTimeSecondsFlexValueMultiHostTpuFlag = "CapacityCheckWaitTimeSecondsMultiHostTpu::FlexValue"
const NodeProvisionTimeSingleHostTPU = "NodeProvisionTime::SingleHostTPU"
const NodeProvisionTimeBareMetal = "NodeProvisionTime::BareMetal"
const NodeProvisionTimeBareMetalTPU = "NodeProvisionTime::BareMetalTPU"

// ANPCreateOperationWaitTimeoutSecondsFlag overrides the CreateNodePool
// operation wait timeout (in seconds) for Accelerator Network Profile node
// pools (default: 600s; values <= 120s fall back to the 120s default).
const ANPCreateOperationWaitTimeoutSecondsFlag = "ANP::CreateOperationWaitTimeoutSeconds"

const EkLookaheadPodsV1Flag = "AutopilotEk::LookaheadPodsV1"

// EkLookaheadPodsV2Flag configures the EK lookahead pod strategy with cluster-age based tiering.
// It takes precedence over EkLookaheadPodsV1Flag; CA falls back to V1 when V2 resolves to an
// unspecified strategy. See go/gke-ek-lookahead-time-dimension.
const EkLookaheadPodsV2Flag = "AutopilotEk::LookaheadPodsV2"

// EkLookaheadPodsV3Flag configures the EK lookahead pod strategy with activity-aware decay.
// It takes precedence over EkLookaheadPodsV2Flag and EkLookaheadPodsV1Flag; CA falls back to V2
// (then V1) when V3 resolves to an unspecified strategy. See go/gke-ek-lookahead-activity-awareness.
const EkLookaheadPodsV3Flag = "AutopilotEk::LookaheadPodsV3"
const EkLookaheadMaxWorkloadSeparationsFlag = "AutopilotEk::LookaheadMaxWorkloadSeparations"
const EkPreventScheduleOnLookaheadNodesFlag = "AutopilotEk::PreventScheduleOnLookaheadNodes"
const ConsumableReservationExperimentName = "ClusterAutoscaler::UseConsumableReservationsApi"
const EnableResizableVmEdpMinGKEVersionFlag = "AutopilotExtendedDuration::EnableCAMinGKEVersion"
const EkMachineTypesFlag = "AutopilotEk::MachineTypes"
const EkUasUpsizabilityBufferFlag = "AutopilotEk::UasUpsizabilityBuffer"
const EkForcefulMigrationFromEkToE2MinCAVersionFlag = "AutopilotEk::ForcefulMigrationFromEkToE2MinCAVersion"
const EkDownsizeConfigFlag = "AutopilotEk::DownsizeConfig"
const EkDownsizeNonResizableFlag = "AutopilotEk::DownsizeNonResizableEk"
const EkFineGrainedResizeEnabledFlag = "AutopilotEk::FineGrainedResizeEnabled"
const EkFineGrainedResizeIncrementStepFlag = "AutopilotEk::FineGrainedResizeIncrementStep"
const EkFineGrainedResizeMinCAVersionFlag = "AutopilotEk::FineGrainedResizeMinCAVersion"
const EKOnManagedNodesMinCAVersionFlag = "EKOnManagedNodes::MinCaVersion"
const ResizableClusterBackoffCustomThresholdsPerErrorTypeFlag = "EkClusterBackoff::CustomThresholdsPerErrorType"
const ResizableVmChurnCircuitBreakerFlag = "AutopilotResizableVM::LookaheadChurnCircuitBreaker"

// ResizableVmLookaheadDaemonSetClampingEnabledFlag and
// ResizableVmLookaheadDaemonSetClampingMinCAVersionFlag gate clamping lookahead pod requests
// against the remaining allocatable headroom of the largest resizable node after DaemonSets
// instead of subtracting DaemonSet requests directly from each pod.
// See go/gke-ek-lookahead-daemonset-clamping.
const ResizableVmLookaheadDaemonSetClampingEnabledFlag = "AutopilotResizableVM::LookaheadDaemonSetClampingEnabled"
const ResizableVmLookaheadDaemonSetClampingMinCAVersionFlag = "AutopilotResizableVM::LookaheadDaemonSetClampingMinCAVersion"

const PodTopologySpreadCCCMinCAVersionFlag = "PodTopologySpreadCCC::MinCAVersion"
const PodTopologySpreadNodeBasedMinCAVersionFlag = "PodTopologySpreadNodeBased::MinCAVersion"
const PodTopologySpreadZonalMinCAVersionFlag = "PodTopologySpreadZonal::MinCAVersion"

const ComputeClassMinCapacityEnabledFlag = "ComputeClassMinCapacity::Enabled"
const ComputeClassMinCapacityMinCAVersionFlag = "ComputeClassMinCapacity::MinCAVersion"

const ComputeClassEnhancedObservabilityEnabledFlag = "ComputeClassEnhancedObservability::Enabled"
const ComputeClassEnhancedObservabilityMinCAVersionFlag = "ComputeClassEnhancedObservability::MinCAVersion"

const ComputeClassConfigHashEnabledFlag = "ComputeClassConfigHash::Enabled"
const ComputeClassConfigHashMinCAVersionFlag = "ComputeClassConfigHash::MinCAVersion"

const ComputeClassScaleDownStatusEnabledFlag = "ComputeClassScaleDownStatus::Enabled"
const ComputeClassScaleDownStatusMinCAVersionFlag = "ComputeClassScaleDownStatus::MinCAVersion"

const ComputeClassMinCapacityDefragOnlyFakePodsEnabledFlag = "ComputeClassMinCapacityDefragOnlyFakePods::Enabled"
const ComputeClassMinCapacityDefragOnlyFakePodsMinCAVersionFlag = "ComputeClassMinCapacityDefragOnlyFakePods::MinCAVersion"

const ProvisioningErrorDetailsEnabledFlag = "ProvisioningErrorDetails::Enabled"
const ProvisioningErrorDetailsMinCAVersionFlag = "ProvisioningErrorDetails::MinCAVersion"

const ComputeClassCapacityBuffersFlag = "ComputeClassCapacityBuffers::Enabled"
const ComputeClassCapacityBuffersMinCAVersionFlag = "ComputeClassCapacityBuffers::MinCAVersion"
const ComputeClassCapacityBuffersCleanupFlag = "ComputeClassCapacityBuffers::Cleanup"

const ComputeClassConfigDriftStatusEnabledFlag = "ComputeClassConfigDriftStatus::Enabled"
const ComputeClassConfigDriftStatusMinCAVersionFlag = "ComputeClassConfigDriftStatus::MinCAVersion"

const MultitenancyScaleToZeroProcessorFlag = "Multitenancy::EnablePerTenantScaleToZero"
const MultitenancyEnablePerTenantP4SAFlag = "Multitenancy::EnablePerTenantP4SAInClusterAutoscaler"
const MultitenancyEnableLazyReservationGCEClientFlag = "Multitenancy::EnableLazyReservationGCEClient"
const MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag = "Multitenancy::KCPEnableServerAcceptNetworkApiField"

const NodePoolConsolidationDelayMinCAVersionFlag = "NodePoolConsolidationDelay::MinCAVersion"

const ScaleToZeroLateRunFlag = "ScaleToZero::LateRun" // Direct launch.

const CapacityBuffersPrivatePreviewMinCAVersion = "CapacityBuffersPrivatePreview::EnabledMinCAVersion"
const CapacityBuffersMinCAVersion = "CapacityBuffers::MinCAVersion"
const CapacityBuffersEnabled = "CapacityBuffers::Enabled"

const CapacityBuffersMetricProcessor = "CapacityBuffers::MetricProcessor"                       // Direct launch.
const CapacityBuffersPerBufferMetrics = "CapacityBuffers::PerBufferMetrics"                     // Direct launch.
const CapacityBuffersPerAcceleratorModelMetrics = "CapacityBuffers::PerAcceleratorModelMetrics" // Direct launch.
const CapacityBuffersMetricsEndpoint = "CapacityBuffers::MetricsEndpoint"                       // Direct launch.

const ColdStandbyNodesInternalMinCAVersionFlag = "ColdStandbyNodes::InternalMinCAVersion"
const ColdStandbyNodesControllerConfigV1Flag = "ColdStandbyNodes::NodeControllerConfigV1"
const ColdStandbyNodesMinCAVersionFlag = "ColdStandbyNodes::MinCAVersion"
const ColdStandbyNodesAutopilotSoHWFlag = "ColdStandbyNodes::AutopilotSoHWMinCAVersion"                                           // CSN in Autopilot on Slice of Hardware (SoHW)
const ColdStandbyNodesPreventCSNScaleUpForNonCSNPodsFlag = "ColdStandbyNodes::PreventCSNScaleUpForNonCSNPods"                     // Direct launch.
const ColdStandbyNodesCheckPodsOnSuspendedNodes = "ColdStandbyNodes::CheckPodsOnSuspendedNodes"                                   // Direct launch.
const ColdStandbyNodesProcessTemplateNodeInfosFlag = "ColdStandbyNodes::ProcessTemplateNodeInfos"                                 // Direct launch.
const ColdStandbyNodesMinCAVersionGuardForCAFlag = "ColdStandbyNodes::MinCAVersionGuardForCAFlag"                                 // Direct launch style flag.
const ColdStandbyNodesWaitForInstanceStatus = "ColdStandbyNodes::WaitForInstanceStatus"                                           // Direct launch.
const ColdStandbyNodesWaitForNodeReadiness = "ColdStandbyNodes::WaitForNodeReadiness"                                             // Direct launch.
const ColdStandbyNodesRemoveSuspensionSchedulingConstraintsEarly = "ColdStandbyNodes::RemoveSuspensionSchedulingConstraintsEarly" // Direct launch.
const ColdStandbyNodesReleaseNodesEarly = "ColdStandbyNodes::ReleaseNodesEarly"                                                   // Direct launch.
const ColdStandbyNodesBackoffMinCAVersionFlag = "ColdStandbyNodes::BackoffMinCAVersion"
const ColdStandbyNodesPodAgeFallbackThresholdSecondsFlag = "ColdStandbyNodes::PodAgeFallbackThresholdSeconds"
const ColdStandbyNodesResumeTimeoutSecondsFlag = "ColdStandbyNodes::ResumeTimeoutSeconds"
const ColdStandbyNodesSuspendTimeoutSecondsFlag = "ColdStandbyNodes::SuspendTimeoutSeconds"

// ColdStandbyNodesMinUnsupportedMemoryGBFlag overrides the smallest node memory size, in
// decimal GB, that GCE VM Suspend/Resume cannot handle. Failsafe is
// csn.defaultMinUnsupportedMemoryGB.
const ColdStandbyNodesMinUnsupportedMemoryGBFlag = "ColdStandbyNodes::MinUnsupportedMemoryGB"
const ColdStandbyNodesScaleUpStatusProcessorFlag = "ColdStandbyNodes::ScaleUpStatusProcessor"
const ColdStandbyNodesEmitNodeControllerEventsFlag = "ColdStandbyNodes::EmitNodeControllerEvents"         // Direct launch.
const ColdStandbyNodesSchedulingStartFromLastMatchFlag = "ColdStandbyNodes::SchedulingStartFromLastMatch" // Direct launch.

const SliceOfHardwareReservationSteerLocalSSDFlag = "AutopilotSliceOfHardware::ReservationSteerLocalSSD"
const SliceOfHardwareReservationSteerLocalSSD2Flag = "AutopilotSliceOfHardware::ReservationSteerLocalSSD2"

const DraMinCAVersionFlag = "DRA::MinCAVersion"
const DraEnabledFlag = "DRA::Enabled"

const HtnapEnabledFlag = "HTNAP::Enabled"
const HtnapMinCAVersionFlag = "HTNAP::MinCAVersion"

const IncreasedNapMaxNodesEnabledFlag = "IncreasedNapMaxNodes::Enabled"
const IncreasedNapMaxNodesMinCAVersionFlag = "IncreasedNapMaxNodes::MinCAVersion"

const AutopilotE4ExtendedFallbacksMinCAVersionFlag = "AutopilotE4ExtendedFallbacks::MinCAVersion"
const AutopilotE4NoResizeEnabledFlag = "AutopilotE4::NoResizeEnabled"
const AutopilotE4MinVersionFlag = "AutopilotE4::MinCAVersion"
const AutopilotE4StatefulMinCAVersionFlag = "AutopilotE4Stateful::MinCAVersion"
const AutopilotE4PrioritizationMinCAVersionFlag = "AutopilotE4Prioritization::MinCAVersion"
const AutopilotE4WithResizeEnabledFlag = "AutopilotE4::CoarseGrainedResizeEnabled"
const AutopilotE4WithResizeMinVersionFlag = "AutopilotE4::CoarseGrainedResizeMinCAVersion"
const E4LookaheadPodsV1Flag = "AutopilotE4::LookaheadPodsV1"
const E4LookaheadMaxWorkloadSeparationsFlag = "AutopilotE4::LookaheadMaxWorkloadSeparations"
const E4PreventScheduleOnLookaheadNodesFlag = "AutopilotE4::PreventScheduleOnLookaheadNodes"
const E4MachineTypesFlag = "AutopilotE4::MachineTypes"
const E4DownsizeConfigFlag = "AutopilotE4::DownsizeConfig"
const E4UasUpsizabilityBufferFlag = "AutopilotE4::UasUpsizabilityBuffer"
const E4OnManagedNodesMinCAVersionFlag = "E4OnManagedNodes::MinCaVersion"
const E4OnManagedNodesEnabledFlag = "E4OnManagedNodes::Enabled"

const AutopilotE4aNoResizeEnabledFlag = "AutopilotE4A::EnableAllowlistFeature"
const AutopilotE4aNoResizeMinVersionFlag = "AutopilotE4A::MinCAVersion"
const AutopilotE4aWithResizeEnabledFlag = "AutopilotE4A::CoarseGrainedResizeEnabled"
const AutopilotE4aWithResizeMinVersionFlag = "AutopilotE4A::CoarseGrainedResizeMinCAVersion"
const E4aLookaheadPodsV1Flag = "AutopilotE4A::LookaheadPodsV1"
const E4aLookaheadMaxWorkloadSeparationsFlag = "AutopilotE4A::LookaheadMaxWorkloadSeparations"
const E4aPreventScheduleOnLookaheadNodesFlag = "AutopilotE4A::PreventScheduleOnLookaheadNodes"
const E4aMachineTypesFlag = "AutopilotE4A::MachineTypes"
const E4aDownsizeConfigFlag = "AutopilotE4A::DownsizeConfig"
const E4aUasUpsizabilityBufferFlag = "AutopilotE4A::UasUpsizabilityBuffer"
const E4AOnManagedNodesMinCAVersionFlag = "E4AOnManagedNodes::MinCaVersion"
const E4AOnManagedNodesEnabledFlag = "E4AOnManagedNodes::Enabled"

const AutopilotArmMachineFallbacksMinCAVersionFlag = "AutopilotArmPodFamilyMachineFallbacks::MinCAVersion"
const AutopilotArmMachineFallbacksEnabledFlag = "AutopilotArmPodFamilyMachineFallbacks::Enabled"

// ExtendedDurationPodsOnManagedNodesMinCAVersionFlag enables Extended Duration
// Pods on Autopilot-managed ComputeClasses in GKE Standard clusters for CA
// versions at or above its value. gke-common-webhooks reads the sibling
// ExtendedDurationPodsOnManagedNodes::EnabledMinGCWVersion flag.
// See go/edp-on-gke-managed-nodes.
const ExtendedDurationPodsOnManagedNodesMinCAVersionFlag = "ExtendedDurationPodsOnManagedNodes::EnabledMinCAVersion"

const ZoneTypesEnabledFlag = "ZoneTypes::Enabled"
const ZoneTypesMinCAVersionFlag = "ZoneTypes::MinCAVersion"

const FastpathBinpackingEnabledFlag = "FastpathBinpacking::Enabled"
const FastpathBinpackingMinCAVersionFlag = "FastpathBinpacking::MinCAVersion"

const IncreasedMaxNodesPerScaleUpEnabledFlag = "IncreasedMaxNodesPerScaleUp::Enabled"
const IncreasedMaxNodesPerScaleUpMinCAVersionFlag = "IncreasedMaxNodesPerScaleUp::MinCAVersion"

const FlexAdvisorDWSEnabledFlag = "FlexAdvisorDWS::Enabled"
const FlexAdvisorDWSMinCAVersionFlag = "FlexAdvisorDWS::MinCAVersion"

const FlexAdvisorTPUEnabledFlag = "FlexAdvisorTPU::Enabled"
const FlexAdvisorTPUMinCAVersionFlag = "FlexAdvisorTPU::MinCAVersion"

const FlexAdvisorZoneTypesEnabledFlag = "FlexAdvisorZoneTypes::Enabled"
const FlexAdvisorZoneTypesMinCAVersionFlag = "FlexAdvisorZoneTypes::MinCAVersion"
const FlexAdvisorMinCpuPlatformEnabledFlag = "FlexAdvisorMinCpuPlatform::Enabled"
const FlexAdvisorMinCpuPlatformMinCAVersionFlag = "FlexAdvisorMinCpuPlatform::MinCAVersion"

const FlexAdvisorPCCSupportEnabledFlag = "FlexAdvisorPCCSupport::Enabled"
const FlexAdvisorPCCSupportMinCAVersionFlag = "FlexAdvisorPCCSupport::MinCAVersion"

const FlexAdvisorProcessingEnabledFlag = "FlexAdvisorProcessing::Enabled"
const FlexAdvisorProcessingMinCAVersionFlag = "FlexAdvisorProcessing::MinCAVersion"

const FlexAdvisorRecommendationsBypassEnabledFlag = "FlexAdvisor::RecommendationsBypassEnabled"
const FlexAdvisorRecommendationsBypassMinCAVersionFlag = "FlexAdvisor::RecommendationsBypassMinCAVersion"

// FlexAdvisorRecommendationsBypassMeasurementWindowFlag length in minutes of measurement window within which we should count blocked scale ups that contribute for bypass threshold
const FlexAdvisorRecommendationsBypassMeasurementWindowFlag = "FlexAdvisor::RecommendationsBypassMeasurementWindow"

// FlexAdvisorRecommendationsBypassCountThresholdFlag how many blocked scale ups must happen within window for recommendations enforcement to be paused
const FlexAdvisorRecommendationsBypassCountThresholdFlag = "FlexAdvisor::RecommendationsBypassCountThreshold"

const FlexAdvisorEnableDebugLogsFlag = "FlexAdvisor::EnableDebugLogs"

const FlexAdvisorAwaitInstanceAvailabilityTimeoutSecondsFlag = "FlexAdvisor::AwaitInstanceAvailabilityTimeoutSeconds"

// FlexAdvisorMaxActiveScopes controls the maximum number of active flexibility scopes CA tracks concurrently (default: 50).
const FlexAdvisorMaxActiveScopes = "FlexAdvisor::MaxActiveScopes"

// FlexAdvisorMaxInstanceConfigsFlag controls the maximum number of instance configurations generated/capped per flexibility scope (default: 200).
const FlexAdvisorMaxInstanceConfigsFlag = "FlexAdvisor::MaxInstanceConfigs"

// FlexAdvisorPayPerPodMaxInstanceConfigsFlag controls the maximum number of
// instance configurations generated/capped for the synthetic
// "autopilot-fake-ccc-general-purpose" pay-per-pod flexibility scope (falls
// back to FlexAdvisorMaxInstanceConfigsFlag, default 200, when unset or <= 0).
const FlexAdvisorPayPerPodMaxInstanceConfigsFlag = "FlexAdvisor::PayPerPodMaxInstanceConfigs"

// FlexAdvisorScopeRefreshIntervalSecondsFlag controls the background polling interval in scopeWorker (default: 10s).
const FlexAdvisorScopeRefreshIntervalSecondsFlag = "FlexAdvisor::ScopeRefreshIntervalSeconds"

// FlexAdvisorScopeStalenessThresholdSecondsFlag controls the cache staleness threshold before guidance is considered stale (default: 30s).
const FlexAdvisorScopeStalenessThresholdSecondsFlag = "FlexAdvisor::ScopeStalenessThresholdSeconds"

// FlexAdvisorScopeKeepAliveSecondsFlag controls the duration a scope is retained before being removed (default: 10m).
const FlexAdvisorScopeKeepAliveSecondsFlag = "FlexAdvisor::ScopeKeepAliveSeconds"

const FlexAdvisorGeneratorMachineErrorsCacheEnabledFlag = "FlexAdvisorGeneratorMachineErrorsCache::Enabled"
const FlexAdvisorGeneratorMachineErrorsCacheMinCAVersionFlag = "FlexAdvisorGeneratorMachineErrorsCache::MinCAVersion"

const FlexAdvisorScaleUpLimiterTrackerEnabledFlag = "FlexAdvisorScaleUpLimiterTracker::Enabled"
const FlexAdvisorScaleUpLimiterTrackerMinCAVersionFlag = "FlexAdvisorScaleUpLimiterTracker::MinCAVersion"

const FlexAdvisorEnableReservationSpecificMigsProcessingFlag = "FlexAdvisor::EnableReservationSpecificMigsProcessing"
const FlexAdvisorEnableReservationSpecificMigsProcessingMinCAVersionFlag = "FlexAdvisor::EnableReservationSpecificMigsProcessingMinCAVersion"

const FlexAdvisorNapZoneSetExpansionEnabledFlag = "FlexAdvisorNapZoneSetExpansionEnabled::Enabled"
const FlexAdvisorNapZoneSetExpansionMinCAVersionFlag = "FlexAdvisorNapZoneSetExpansionEnabled::MinCAVersion"

const FlexAdvisorSendRankEnabledFlag = "FlexAdvisorSendRank::Enabled"
const FlexAdvisorSendRankMinCAVersionFlag = "FlexAdvisorSendRank::MinCAVersion"

const FlexAdvisorPodFamilySequentialOrderEnabledFlag = "FlexAdvisorPodFamilySequentialOrder::Enabled"
const FlexAdvisorPodFamilySequentialOrderMinCAVersionFlag = "FlexAdvisorPodFamilySequentialOrder::MinCAVersion"

const FlexAdvisorSkipUnneededSpotConfigsEnabledFlag = "FlexAdvisorSkipUnneededSpotConfigs::Enabled"
const FlexAdvisorSkipUnneededSpotConfigsMinCAVersionFlag = "FlexAdvisorSkipUnneededSpotConfigs::MinCAVersion"

// FlexAdvisorSpotUptimeEnabledFlag controls selective per-cluster/per-project enablement or disablement of sending Spot uptime filters to GCE Flex Advisor.
const FlexAdvisorSpotUptimeEnabledFlag = "FlexAdvisorSpotUptime::Enabled"

// FlexAdvisorSpotUptimeMinCAVersionFlag controls fleet-wide enablement/disablement (minimum CA version, or "999.999.999" as the fleet-wide kill switch) for sending Spot uptime filters to GCE Flex Advisor.
const FlexAdvisorSpotUptimeMinCAVersionFlag = "FlexAdvisorSpotUptime::MinCAVersion"

// FlexAdvisorDefaultSpotUptimeEnabledFlag controls selective per-cluster/per-project enablement or disablement of the default Spot uptime filter (see FlexAdvisorDefaultSpotUptimeMinutesFlag).
const FlexAdvisorDefaultSpotUptimeEnabledFlag = "FlexAdvisorDefaultSpotUptime::Enabled"

// FlexAdvisorDefaultSpotUptimeMinCAVersionFlag controls fleet-wide rollout/disablement (minimum CA version) of the default Spot uptime filter for unset Spot priorities (see FlexAdvisorDefaultSpotUptimeMinutesFlag).
const FlexAdvisorDefaultSpotUptimeMinCAVersionFlag = "FlexAdvisorDefaultSpotUptime::MinCAVersion"

// FlexAdvisorDefaultSpotUptimeMinutesFlag controls the default Spot uptime in minutes applied to Spot priorities without an explicit minEstimatedSpotUptimeMinutes value when FlexAdvisorDefaultSpotUptime is enabled (default: 10).
const FlexAdvisorDefaultSpotUptimeMinutesFlag = "FlexAdvisorDefaultSpotUptime::Minutes"

// FlexAdvisorBinpackerBlockEnabledFlag enables blocking (within the per-loop time budget) in the bin packer
// when waiting for the initial fetch of a flexibility scope.
const FlexAdvisorBinpackerBlockEnabledFlag = "FlexAdvisor::BinpackerBlockEnabled"
const FlexAdvisorBinpackerBlockMinCAVersionFlag = "FlexAdvisor::BinpackerBlockMinCAVersion"

// FlexAdvisorBinpackerBlockTimeBudgetFlag controls how long in seconds the bin packer may block, at most once per
// scale-up pass, waiting for the initial fetch of a flexibility scope (default: 3s, 0 disables blocking).
const FlexAdvisorBinpackerBlockTimeBudgetFlag = "FlexAdvisor::BinpackerBlockTimeBudget"

// FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag controls the background
// polling interval in seconds while a flexibility scope is in slow polling in
// shard-based scheduling mode (default: 20s). Fast polling continues to use
// FlexAdvisor::ScopeRefreshIntervalSeconds (default: 10s).
// Note: if slow polling interval is >= scope staleness threshold (default: 30s), adaptive polling effectiveness goes to zero,
// because recommendations won't be used anyway / will be considered stale.
const FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag = "FlexAdvisor::AdaptivePollingSlowIntervalSeconds"

// FlexAdvisorSchedulingModeFlag controls where and how many flexibility scopes
// are registered and polled: "classic" (before FilterOutSchedulable), "late"
// (after FilterOutSchedulable, before sharding), or "shard-based" (default:
// registers the active shard before scale-up, lazily prefetches the immediate
// next shard at scale-up end when FlexAdvisor::ShardBasedSchedulingPrefetchEnabled
// is true, and uses adaptive polling with a cooldown TTL).
const FlexAdvisorSchedulingModeFlag = "FlexAdvisor::SchedulingMode"

// FlexAdvisorShardBasedSchedulingPrefetchEnabledFlag controls whether
// shard-based scheduling prefetches the immediate next shard's flexibility
// scope in slow polling mode at the end of a scale-up pass (default: true).
const FlexAdvisorShardBasedSchedulingPrefetchEnabledFlag = "FlexAdvisor::ShardBasedSchedulingPrefetchEnabled"

// FlexAdvisorShardBasedSchedulingCooldownSecondsFlag controls how long in
// seconds a flexibility scope is kept alive after the scale-up pass that used
// it finishes in shard-based scheduling mode (default: 300s / 5m).
const FlexAdvisorShardBasedSchedulingCooldownSecondsFlag = "FlexAdvisor::ShardBasedSchedulingCooldownSeconds"

const SalvoScaleUpEnabledFlag = "SalvoScaleUp::Enabled"
const SalvoScaleUpMinCAVersionFlag = "SalvoScaleUp::MinCAVersion"
const SalvoScaleUpBudgetSecondsFlag = "SalvoScaleUp::BudgetSeconds"

const AnyThenFailReservationAffinityThresholdEnabledFlag = "AnyThenFailReservationAffinityThreshold::Enabled"

const FleetEfficiencyStrategyEnabledFlag = "FleetEfficiencyStrategy::Enabled"
const FleetEfficiencyStrategyMinCAVersionFlag = "FleetEfficiencyStrategy::MinCAVersion"

// FleetEfficiencyStrategyScoreToleranceFlag is the absolute tolerance on the GCE preference score.
// Healthy options within this tolerance of the highest score tie and go to the lowest-cost fallback
// (default: 1e-6; values outside [1e-6, 0.1] log an error and use the default).
const FleetEfficiencyStrategyScoreToleranceFlag = "FleetEfficiencyStrategy::ScoreTolerance"

// FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag is the additive bonus applied to the
// per-option GCE preference score of existing and upcoming node groups during selection
// (default: 0; values outside [0, 1] log an error and use the default).
const FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag = "FleetEfficiencyStrategy::ExistingNodeGroupScoreBonus"

const ClusterDefaultAllocationStrategyFlag = "AllocationStrategy::DefaultStrategy"

const DefaultAllocationStrategyEnabledFlag = "DefaultAllocationStrategy::Enabled"
const DefaultAllocationStrategyMinCAVersionFlag = "DefaultAllocationStrategy::MinCAVersion"

const SimshipAutomationApplyCRDMinCAVersionFlag = "SimshipAutomation::ApplyCRDMinCAVersion"
const SimshipAutomationApplyCRDEnabledFlag = "SimshipAutomation::ApplyCRDEnabled"
const SimshipAutomationBigRedButtonFlag = "SimshipAutomation::BigRedButton"

const DemandFungibilityImpactTrackingEnabledFlag = "DemandFungibilityImpactTracking::Enabled"
const DemandFungibilityImpactTrackingMinCAVersionFlag = "DemandFungibilityImpactTracking::MinCAVersion"

const ClusterPendingPodsPerCccFlag = "Metrics::ClusterPendingPodsPerCcc"
const ScaleUpSimulationForSkippedNodeGroupsMinCAVersionFlag = "ScaleUpSimulationForSkippedNodeGroups::MinCAVersion"
const ScaleUpSimulationForSkippedNodeGroupsEnabledFlag = "ScaleUpSimulationForSkippedNodeGroups::Enabled"

const DaemonSetMutationEnabledFlag = "DaemonSetMutation::Enabled"
const DaemonSetMutationMinCAVersionFlag = "DaemonSetMutation::MinCAVersion"

const GracefulDegradationEnabledFlag = "GracefulDegradation::Enabled"
const GracefulDegradationMinCAVersionFlag = "GracefulDegradation::MinCAVersion"

// TODO(b/539947856): Remove once Giraffe experiment is concluded
const EnableNestedVirtualizationEnabledFlag = "EnableNestedVirtualization::Enabled"
const EnableNestedVirtualizationMinCAVersionFlag = "EnableNestedVirtualization::MinCAVersion"

const DefaultReservedResourcesEnabledFlag = "DefaultReservedResources::Enabled"
const DefaultReservedResourcesMinCAVersionFlag = "DefaultReservedResources::MinCAVersion"
const AutopilotNapDefaultFallbackEnabledFlag = "AutopilotNapDefaultFallback::Enabled"
const AutopilotNapDefaultFallbackMinCAVersionFlag = "AutopilotNapDefaultFallback::MinCAVersion"

const BalloonPodIpprResizeEnabledFlag = "BalloonPodIpprResize::Enabled"
const BalloonPodIpprResizeMinCAVersionFlag = "BalloonPodIpprResize::MinCAVersion"

const PayPerPodFleetEfficiencyEnabledFlag = "PayPerPodFleetEfficiency::Enabled"
const PayPerPodFleetEfficiencyMinCAVersionFlag = "PayPerPodFleetEfficiency::MinCAVersion"

const SpecificTypeReservationMatchMinCAVersionFlag = "SpecificTypeReservationMatch::MinCAVersion"
const SpecificTypeReservationMatchEnabledFlag = "SpecificTypeReservationMatch::Enabled"

const SpecificTypeReservationWithoutMatchMinCAVersionFlag = "SpecificTypeReservationWithoutMatch::MinCAVersion"
const SpecificTypeReservationWithoutMatchEnabledFlag = "SpecificTypeReservationWithoutMatch::Enabled"

const ReservationsAnyLocationPolicyOverrideMinCAVersionFlag = "ReservationsAnyLocationPolicyOverride::MinCAVersion"
const ReservationsAnyLocationPolicyOverrideEnabledFlag = "ReservationsAnyLocationPolicyOverride::Enabled"

const FilterMigsByClusterNameEnabledFlag = "FilterMigsByClusterName::Enabled"
const FilterMigsByClusterNameMinCAVersionFlag = "FilterMigsByClusterName::MinCAVersion"

const HighThroughputScaledownEnabledFlag = "HighThroughputScaledown::Enabled"
const HighThroughputScaledownMinCAVersionFlag = "HighThroughputScaledown::MinCAVersion"

const AuthoritativeMachinesCacheEnabledFlag = "AuthoritativeMachinesCache::Enabled"
const AuthoritativeMachinesCacheMinCAVersionFlag = "AuthoritativeMachinesCache::MinCAVersion"
const AuthoritativeMachinesCacheRefreshIntervalMinutesFlag = "AuthoritativeMachinesCache::RefreshIntervalMinutes"

const ScaleDownPriorityEnabledFlag = "ScaleDownPriority::Enabled"
const ScaleDownPriorityMinCAVersionFlag = "ScaleDownPriority::MinCAVersion"

const LockWaitWatchdogEnabledFlag = "LockWaitWatchdog::Enabled"
const LockWaitWatchdogMinCAVersionFlag = "LockWaitWatchdog::MinCAVersion"

const AutopilotManagedNodePoolDefaultSurgeSettingsFlag = "Autopilot::ManagedNodePoolDefaultSurgeSettings" // Direct launch.
const ScopeStorageNodeAffinityFlag = "StorageNodeAffinity::ScopeByComputeClass"                           // Direct launch.

// StandbyModeFeature gates stand-by mode (waiting before starting when a non-*
// CA instance owns no ComputeClasses) via StandbyMode::MinCAVersion and
// StandbyMode::Enabled. Defaults to enabled (failsafe=true) when unset.
// Note: evaluated before GkeManager fetches the Cluster proto, so Giraffe rules
// targeting release_channel won't match here.
const StandbyModeFeature = "StandbyMode"

// ClusterTargetNodeVersionEnableFlag is a separate KCP-component (kcp_prod)
// Giraffe kill-switch that gates using Cluster.TargetNodeVersion in Cluster
// Autoscaler. It defaults to enabled (fail-open) and is independent of Cluster
// Server's ClusterTargetNodeVersion::Enable flag (--env=prod), so disabling
// the server-side flag does not disable this one; both must be mitigated
// separately.
// TODO(b/517121197): Remove once ClusterTargetNodeVersion::Enable is
// cleaned up.
const ClusterTargetNodeVersionEnableFlag = "ClusterTargetNodeVersion::Enable"

// DeletedCccNodePoolCleanupFlag is a direct-launch Giraffe kill-switch that controls
// whether empty autoprovisioned node pools of deleted ComputeClasses are cleaned up
// when cluster-level NAP is disabled.
const DeletedCccNodePoolCleanupFlag = "DeletedCccNodePoolCleanup::Enabled" // Direct launch.

const ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag = "ResizableVmUpsizeBeforeIpprPreemption::Enabled"
const ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag = "ResizableVmUpsizeBeforeIpprPreemption::MinCAVersion"

// IncreaseSizeWithInstances is a direct launch Giraffe switch which controls if instance names are also returned from scaleup.
const IncreaseSizeWithInstances = "IncreaseSizeWithInstances::Enabled" // Direct launch.

const DaemonSetDefragGracePeriodForAllNodesEnabledFlag = "DaemonSetDefragGracePeriodForAllNodes::Enabled"
const DaemonSetDefragGracePeriodForAllNodesMinCAVersionFlag = "DaemonSetDefragGracePeriodForAllNodes::MinCAVersion"
