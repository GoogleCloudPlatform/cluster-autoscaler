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

package gke

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/interfaces"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/dynamicresources"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizablevms"
	resizerequestclient "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizerequest"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/api"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/logging"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/networking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/gpu"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"

	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	gkelocalssdsize "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/placement"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/sandbox"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	gkeutil "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/validators"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	ekvms_customthresholds "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/backoff/customthresholds"
	ekvms_churntracker "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/churntracker"
	lookaheadbuffer_strategy "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	ekvm_provider_interfaces "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/providers/interfaces"
	ekvmsize "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	ekvmtypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	internalmetrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/common"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/manager"
	prpods "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/pods"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/queuedwrapper"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/reconciler"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"

	gce_api "google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
)

const (
	// ClusterRefreshInterval specifies how often the GKE Cluster state is refreshed.
	ClusterRefreshInterval                = 1 * time.Minute
	maxConcurrentRefreshShortLivedUpgrade = 15
	legacyMachinesRefreshInterval         = 1 * time.Hour
	migCreationWaitTimeout                = 120 * time.Second
	migCreationCheckInterval              = 1 * time.Second
	injectedMigCacheTTL                   = 1 * time.Hour
	nodeAutoprovisioningPrefix            = "nap"
	defaultImageType                      = "cos_containerd"
	defaultOsDistribution                 = gce.OperatingSystemDistributionCOS
	autopilotMaxPodsPerNode               = int64(32)
	maxFlexStartRRBatchSize               = 50
	createInstancesRequestLimit           = 1000
)

// GkeMetrics is an interface for recording GKE-specific metrics.
type GkeMetrics interface {
	UpdateCSNEnabled(enabled bool)
	UpdateNapEnabled(enabled bool)
}

// AutoscalingOptionsProvider fetches autoscaling option overrides for a given node group
type AutoscalingOptionsProvider interface {
	ScaleDownUnneededTime(cloudprovider.NodeGroup) (time.Duration, bool, error)
	ScaleDownUtilizationThreshold(cloudprovider.NodeGroup) (float64, bool, error)
	ScaleDownGpuUtilizationThreshold(cloudprovider.NodeGroup) (float64, bool, error)
	// IsNodeGroupOwned returns whether the given node group is owned by this CA
	// instance.
	IsNodeGroupOwned(cloudprovider.NodeGroup) bool
	// IsNodeOwned returns whether the given node is owned by this CA instance,
	// based on its ComputeClass.
	IsNodeOwned(*apiv1.Node) bool
}

// AutoprovisioningEligibility checks if resource is eligible for autoprovisioning related functionalities.
type AutoprovisioningEligibility interface {
	// SetClusterAutoprovisioningEnabled sets the value of cluster NAP flag. Returns true if the flag has
	// changed, false otherwise (in case of a no-op).
	SetClusterAutoprovisioningEnabled(bool) bool
	// IsNodeAutoprovisioningEnabled returns true if cluster NAP or CCC NAP-less autoprovisioning is enabled.
	IsNodeAutoprovisioningEnabled() bool
	// AreClusterLimitsEnabled returns true if NAP cluster limits are enabled.
	AreClusterLimitsEnabled() bool
	// UseAutoprovisioningFeaturesForPodRequirements checks if pod should trigger autoprovisioning features.
	UseAutoprovisioningFeaturesForPodRequirements(req *podrequirements.Requirements) bool
	// UseAutoprovisioningFeaturesForNodeGroup check if node group should trigger autoprovisioning features.
	UseAutoprovisioningFeaturesForNodeGroup(nodeGroup cloudprovider.NodeGroup) bool
}

// GkeManager handles gce communication and data caching.
type GkeManager interface {
	validators.MachineConfigValidator
	api.AdviceProvider
	// IsNodeAutoprovisioningEnabled returns true if NAP is enabled.
	IsNodeAutoprovisioningEnabled() bool
	// UseAutoprovisioningFeaturesForPodRequirements checks if pod should trigger autoprovisioning features.
	UseAutoprovisioningFeaturesForPodRequirements(req *podrequirements.Requirements) bool
	// UseAutoprovisioningFeaturesForNodeGroup check if node group should trigger autoprovisioning features.
	UseAutoprovisioningFeaturesForNodeGroup(nodeGroup cloudprovider.NodeGroup) bool
	// GetAutoprovisioningDefaultFamily returns the default family used for NAP.
	GetAutoprovisioningDefaultFamily() machinetypes.MachineFamily
	// GetMigSize gets MIG size.
	GetMigSize(mig gce.Mig) (int64, error)
	// SetMigSize sets MIG size.
	SetMigSize(mig gce.Mig, size int64) error
	// IsMigStable returns whether the MIG is stable.
	IsMigStable(mig gce.Mig) (bool, error)
	// DeleteInstances deletes the given instances. All instances must be controlled by the same MIG.
	DeleteInstances(instances []gce.GceRef) error
	// GetMigForInstance returns the MIG the given instance belongs to. found is
	// false, with a nil MIG and a nil error, when the instance does not belong
	// to any known MIG.
	GetMigForInstance(instance gce.GceRef) (mig gce.Mig, found bool, err error)
	// IsMigBlocked returns whether the given MIG is currently marked as blocked.
	IsMigBlocked(migRef gce.GceRef) bool
	// GetMigNodes returns mig nodes.
	GetMigNodes(mig gce.Mig) ([]gce.GceInstance, error)
	// Refresh updates both GCE and GKE resources.
	Refresh() error
	// RefreshLocalSSDSizes updates local SSD sizes.
	RefreshLocalSSDSizes()
	// GetResourceLimiter returns resource limiter.
	GetResourceLimiter(n NodeGroupFromNode) (*cloudprovider.ResourceLimiter, error)
	// Cleanup cleans up open resources before the cloud provider is destroyed, i.e. go routines etc.
	Cleanup() error
	// GetGkeMigs returns a list of registered MIGs.
	GetGkeMigs() []*GkeMig
	// IsMigOwned returns whether a MIG is owned by this CA instance.
	IsMigOwned(mig cloudprovider.NodeGroup) bool
	// IsNodeOwned returns whether a node is owned by this CA instance, based on
	// its ComputeClass. Always true if IsMigOwnershipFilteringEnabled is false.
	IsNodeOwned(node *apiv1.Node) bool
	// IsMigOwnershipFilteringEnabled returns whether MIGs are filtered by CA
	// instance ownership (--autoscaler-names is set). If it returns false,
	// IsMigOwned always returns true.
	IsMigOwnershipFilteringEnabled() bool
	// GetBlockedGkeMigs returns a list of irretrievable migs blocked for any of the given reasons.
	GetBlockedGkeMigs(reasons ...IrretrievableMigBlockReason) []*GkeMig
	// GetAllNodePoolNames returns all node pool names
	GetAllNodePoolNames() sets.Set[string]
	// CreateNodePool creates a MIG based on blueprint and returns the newly created MIG.
	CreateNodePool(mig *GkeMig) (MigCreateNodePoolResult, error)
	// CreateNodePoolAsync creates node pool asynchronously. Immediately reruns upcoming node groups.
	CreateNodePoolAsync(mig *GkeMig, updater interfaces.AsyncNodeGroupUpdater, initializer interfaces.AsyncNodeGroupInitializer) (MigCreateNodePoolResult, error)
	// IsUpcoming checks if node group is being created asynchronously.
	IsUpcoming(mig *GkeMig) bool
	// DeleteNodePool deletes a MIG from cloud provider.
	DeleteNodePool(toBeRemoved *GkeMig) error
	// UpdateNodePoolLabels updates node pool labels.
	UpdateNodePoolLabels(name string, labels map[string]string) error
	// DeleteNodePoolAsync deletes node pool asynchronously. Returns immediately.
	DeleteNodePoolAsync(mig *GkeMig, finalizer interfaces.AsyncNodeGroupFinalizer) error
	// GetMigsTargetSize gets sum of MIGs target sizes.
	GetMigsTargetSize(migs []gce.GceRef) (int64, error)
	// GetLocation returns cluster's location.
	GetLocation() string
	// GetProjectId returns id of GCE project to which the cluster belongs.
	GetProjectId() string
	// GetReleaseChannel returns the release channel.
	GetReleaseChannel() string
	// GetClusterName returns the name of the GKE cluster.
	GetClusterName() string
	// GetClusterVersion returns the version of the GKE cluster.
	GetClusterVersion() string
	// GetTargetNodeVersion returns the cluster-level default node version for
	// new node pools, or an empty string if unset or disabled by
	// ClusterTargetNodeVersion::Enable.
	GetTargetNodeVersion() string
	// GetEmulatedClusterVersion returns the "<major>.<minor>" version emulated by the control plane during
	// phase 1 of a rollback-safe upgrade, or an empty string if the control plane doesn't emulate a version.
	GetEmulatedClusterVersion() string
	// GetDowngradableVersion returns the version GKE assigns to new node pools created without an explicit
	// version during phase 1 of a rollback-safe upgrade, or an empty string otherwise.
	GetDowngradableVersion() string
	// IsGCFSEnabled returns whether GCFS (Image Streaming) is enabled in the cluster-level node pool defaults.
	IsGCFSEnabled() bool
	// GetClusterNetwork returns the GCE Network resource of the cluster's VPC
	GetClusterNetwork() (*gce_api.Network, error)
	// RecommendLocations returns recommendation made by recommendLocations API.
	RecommendLocations(ctx context.Context, region string, request gceclient.RecommendLocationsRequest) (*gceclient.RecommendLocationsResponse, error)
	// GetFutureReservationsInProject returns future reservations in a given project.
	GetFutureReservationsInProject(projectID string) ([]*gceclient.GceFutureReservation, error)
	// GetReservationBlocksInReservation returns the reservation blocks for a particular reservation, in specfied project and zone.
	GetReservationBlocksInReservation(reservationRef gceclient.ReservationRef) ([]*gceclient.GceReservationBlock, error)
	// GetReservationSubblocksInReservationBlock returns the reservation subblocks for a particular reservation block, in specfied reservation, project, and zone.
	GetReservationSubBlocksInReservationBlock(reservationRef gceclient.ReservationRef) ([]*gceclient.GceReservationSubBlock, error)
	// GetResourcePolicies lists the resource policies in the provided project and region from GCE.
	// It is the data source of the ResourcePolicyPuller; other callers should read the pulled
	// policies via GetPulledResourcePolicy instead of calling GCE.
	GetResourcePolicies(projectId, region string) ([]*gceclient.GceResourcePolicy, error)
	// SetResourcePolicyPuller sets the puller backing GetPulledResourcePolicy. It must be called
	// before the autoscaler starts running.
	SetResourcePolicyPuller(puller placement.ResourcePolicyPuller)
	// GetPulledResourcePolicy returns the resource policy with the given name in the given project
	// from the ResourcePolicyPuller cache. It returns nil if no puller is set, the project is not
	// the cluster project, or the policy has not been pulled (yet).
	GetPulledResourcePolicy(projectId, name string) *gceclient.GceResourcePolicy
	// GetZonesInRegion returns all zones within a given region.
	GetZonesInRegion(region string) ([]string, error)
	// GetStandardZones returns all Standard zones within a given region.
	GetStandardZonesInRegion(region string) ([]string, error)
	// GetAIZonesInRegion returns all AI zones within a given region.
	GetAIZonesInRegion(region string) ([]string, error)
	// GetMigInstanceTemplate returns an instance template for MIG.
	GetMigInstanceTemplate(mig *GkeMig) (*gce_api.InstanceTemplate, error)
	// GetMigKubeEnv returns the kube-env for MIG.
	GetMigKubeEnv(mig *GkeMig) (gce.KubeEnv, error)
	// GetMigTemplateNodeInfo returns a template NodeInfo for MIG.
	GetMigTemplateNodeInfo(mig *GkeMig) (*framework.NodeInfo, error)
	// GetExistingNodeGroupLocations returns a list of locations for created node groups
	GetExistingNodeGroupLocations() []string
	// GetAutoprovisioningLocations returns a list of locations where NAP can create new nodepools.
	GetAutoprovisioningLocations() []string
	// Client returns the authenticated GKE http client.
	Client() *http.Client
	// GetMachineType gets gce.MachineType for a given type name and location.
	// Note that this is only meant to be used in NAP context, for any scenario involving
	// a real MIG, you should retrieve this information via MigInfoProvider to get
	// proper error handling.
	GetMachineType(machineType string, zone string) (gce.MachineType, error)
	// GetNumberOfSurgeNodesInMig get the number of surge nodes in a mig.
	GetNumberOfSurgeNodesInMig(mig *GkeMig) int
	// AreConfidentialNodesEnabled checks if ConfidentialNodes are enabled in cluster.
	AreConfidentialNodesEnabled() bool
	// GetConfidentialInstanceType returns the confidential instance type of the cluster.
	GetConfidentialInstanceType() string
	// GetDefaultNodePoolDiskType returns a default node pool disk type
	GetDefaultNodePoolDiskType() string
	// GetDefaultNodePoolMinCpuPlatform returns a default node pool min cpu platform
	GetDefaultNodePoolMinCpuPlatform() string
	// GetDefaultNodePoolDiskSizeGB returns a default node pool disk size GiB
	GetDefaultNodePoolDiskSizeGB() int64
	// IsMachineSerenityLabelsEnabled returns whether machine serenity labels are enabled.
	IsMachineSerenityLabelsEnabled() bool
	// GetImageTypeForNap returns the Node Autoprovisioning Image Type for a mig.
	GetImageTypeForNap(mig *GkeMig) string
	// GetOsDistributionForNap returns the Node Autoprovisioning Operating System distribution for a mig.
	GetOsDistributionForNap(mig *GkeMig) gce.OperatingSystemDistribution
	// GetNewNodePoolDaemonSetConditions returns the flags for gke daemon sets
	GetNewNodePoolDaemonSetConditions() *DaemonSetConditions
	// CreateInstances creates delta new instances in a mig.
	CreateInstances(mig gce.Mig, delta int64) ([]cloudprovider.Instance, error)
	// CreateFlexResizeRequests creates delta new single VM Resize Requests in a mig
	// TODO(b/381046789): add async_gke_manager.go CreateFlexResizeRequests implementation for NAP support
	// TODO(b/381046606): remove FSNQ CreateFlexResizeRequests after migration to CreateInstances API
	CreateFlexResizeRequests(mig gce.Mig, delta int64) error
	// CreateQueuedInstances queues creation of VMs
	CreateQueuedInstances(pr prpods.ProvReqID, mig *GkeMig, delta int64, shouldUpdateProvReqDetails manager.ShouldUpdateProvReqDetails) error
	// CreateResizeRequest creates a RR with the Resize Request API using atomic/flex client.
	CreateResizeRequest(mig gce.Mig, delta int64) error
	// AdvanceResizeRequestCleanUp (re)triggers a new cancel/delete operation based on the Resize Request state or checks the status of the existing operation.
	AdvanceResizeRequestCleanUp(resizeRequest resizerequestclient.ResizeRequestStatus) error
	// ReportState returns the report state of the particular Resize Request
	ReportState(resizeRequest resizerequestclient.ResizeRequestStatus) resizerequestclient.ResizeRequestReportState
	// SetReportState sets the report state of the particular Resize Request
	SetReportState(resizeRequest resizerequestclient.ResizeRequestStatus, state resizerequestclient.ResizeRequestReportState)
	// ResetFailedResizeRequestsCreation returns map of failed Resize Creation errors and number of not created Resize Requests and clears the map
	ResetFailedResizeRequestsCreation(migRef gce.GceRef) map[error]int
	// IsResizeRequestErrorHandlingEnabled returns if the resize request errors should be handled.
	IsResizeRequestErrorHandlingEnabled() bool
	// SetScaleUpTimeProvider sets the ScaleUpTimeProvider
	SetScaleUpTimeProvider(provider ScaleUpTimeProvider)
	// GetClusterCreateTime gets the cluster create time
	GetClusterCreateTime() time.Time
	// ClusterStarted lets you know if the cluster started
	ClusterStarted() (bool, error)
	// IsClusterUsingPSCInfrastructure checks if cluster is using PSC infrastructure. If so, cluster support public and private nodes.
	IsClusterUsingPSCInfrastructure() bool
	// GetDefaultEnablePrivateNodes return default value for enablePrivateNodes.
	GetDefaultEnablePrivateNodes() bool
	// IsDataplaneV2Enabled returns if dataplane is enabled in cluster.
	IsDataplaneV2Enabled() bool
	// RegisterInitializationFunc registers an initialization func, which would be called once
	// after the first successful Refresh of the cluster state.
	RegisterInitializationFunc(f InitializationFunc)
	// ResizeRequests returns all Resize Requests for a given node group.
	ResizeRequests(mig *GkeMig) ([]resizerequestclient.ResizeRequestStatus, error)
	// ResizeVm resizes a given VM Instance to a given size.
	ResizeVm(context.Context, gce.GceRef, ekvmsize.VmSize) error
	// GetCurrentResizableVmState fetches the current size of given resizable VM.
	GetCurrentResizableVmState(provider *machinetypes.MachineConfigProvider, instance gce.GceRef) (ekvmtypes.ResizableVmState, error)
	// BulkFetchCurrentResizableVmStates fetches current sizes of resizable VMs from GCE.
	BulkFetchCurrentResizableVmStates(provider *machinetypes.MachineConfigProvider) (map[gce.GceRef]ekvmtypes.ResizableVmState, error)
	// QueuedProvisioningNodeHasScaleDownImmunity returns true if the provided QueuedProvisioning node still shouldn't get scaled down,
	// i.e. additionalImmunity hasn't ran out yet.
	QueuedProvisioningNodeHasScaleDownImmunity(node *apiv1.Node, migSpec *reconciler.QueuedProvisioningMigSpec, now time.Time) bool
	// InstanceByRef returns GceInstance from cache. It returns nil when the corresponding instance is not cached.
	InstanceByRef(ref gce.GceRef) *gce.GceInstance
	// GetListManagedInstancesResults returns the pagination behavior of the listManagedInstances API method for a given MIG ref
	GetListManagedInstancesResults(migRef gce.GceRef) (string, error)
	// ResumeInstances resumes instances
	ResumeInstances(migRef gce.GceRef, instances []gce.GceRef) error
	// PollUntilActionStops polls instances until each one has stopped running action, the poll times
	// out, or ctx is cancelled. See gceclient.AutoscalingInternalGceClient for the full contract.
	PollUntilActionStops(ctx context.Context, action gceclient.InstanceAction, migRef gce.GceRef, instances []gce.GceRef) gceclient.ActionPollSeq
	// SuspendInstances suspends instances
	SuspendInstances(migRef gce.GceRef, instances []gce.GceRef, forceSuspend bool) error
	// FetchManagedInstances fetches ManagedInstances for a given MIG.
	FetchManagedInstances(migRef gce.GceRef, filter string) ([]*gceclient.ManagedInstance, error)
	// IsDefaultCCCEnabled returns if default CCC is enabled in cluster.
	IsDefaultCCCEnabled() bool

	CalculatePhysicalEphemeralStorageGiB(mig *GkeMig, allocatableBytes int64) int64

	// ScaleDownUnreadyTimeOverride fetches an override for scaledown unready time
	ScaleDownUnreadyTimeOverride(mig *GkeMig) (time.Duration, bool)
	// ScaleDownUnneededTimeOverride fetches an override for scaledown unneeded time
	ScaleDownUnneededTimeOverride(cloudprovider.NodeGroup) (time.Duration, bool, error)
	// ScaleDownUtilizationThresholdOverride fetches an override for scaledown utilization threshold
	ScaleDownUtilizationThresholdOverride(cloudprovider.NodeGroup) (float64, bool, error)
	// ScaleDownGpuUtilizationThresholdOverride fetches an override for scaledown gpu utilization threshold
	ScaleDownGpuUtilizationThresholdOverride(cloudprovider.NodeGroup) (float64, bool, error)
	// ValidateLocationForDiskType validate if the disk type is available in the given location.
	ValidateLocationForDiskType(location string, requestedDiskType string) (ok bool, reason string, err error)
	// ResizingEnabled checks if resizing is enabled for the given machine family.
	ResizingEnabled(machineFamily string) bool
	// IsResizableVmEnabledInAutopilot returns true if resizable VM for the given family should be used for autoprovisioning in Autopilot.
	IsResizableVmEnabledInAutopilot(machineFamily string) bool
	// IsE4StatefulEnabledInAutopilot returns true if E4 is enabled for stateful autoprovisioning in Autopilot.
	IsE4StatefulEnabledInAutopilot() bool
	// IsE4PrioritizationEnabledInAutopilot returns true if E4 prioritization is enabled in Autopilot.
	IsE4PrioritizationEnabledInAutopilot() bool
	// IsResizableVmWithinPodFamilyEnabled returns true if resizable VMs for the given family can be used within a pod family.
	IsResizableVmWithinPodFamilyEnabled(machineFamily string) bool
	// IsExtendedFallbacksEnabled returns true if extended fallbacks are enabled.
	IsExtendedFallbacksEnabled() bool
	// GetNodesScaleDownAllowedFromCache retrieves the scale-down information for nodes from the cache.
	GetNodesScaleDownAllowedFromCache([]string) map[string]bool
	// UpdateNodesScaleDownAllowedCache updates the scale-down information for nodes in the cache.
	// The cache is updated once per CA loop.
	UpdateNodesScaleDownAllowedCache(map[string]bool)
	// InvalidateNodesScaleDownAllowedCache invalidates the cache storing information about whether nodes are allowed to be scaled down.
	InvalidateNodesScaleDownAllowedCache()
	// GetInjectedMig returns an injected mig for this existing mig.
	GetInjectedMig(mig *GkeMig) *GkeMig
	// SetInjectedMig sets an injected mig for existing mig.
	SetInjectedMig(real, injected *GkeMig)
	// IsArmMachineFallbacksEnabled returns true if machine fallbacks to N4A and C4A are enabled.
	IsArmMachineFallbacksEnabled() bool
	// CapacityCheckWaitTimeSeconds returns capacityCheckWaitTimeSeconds for the given mig based on default experiment values and custom capacityCheckWaitTimeSeconds override.
	CapacityCheckWaitTimeSeconds(mig *GkeMig) (time.Duration, error)
	// EvaluateCapacityCheckWaitTimeSeconds returns capacityCheckWaitTimeSeconds for the given mig based on default experiment values and custom capacityCheckWaitTimeSeconds override.
	EvaluateCapacityCheckWaitTimeSeconds(mig *GkeMig) (time.Duration, error)
	GetMaxNodeProvisioningTimeOverride(mig *GkeMig) (time.Duration, bool)
	// GetDeploymentType returns the MIG's deployment type based on the reservation type
	GetDeploymentType(gceRef gce.GceRef, spec *gkeclient.NodePoolSpec) DeploymentTypeEnum
	// ExistingMigsInNodePool returns a list of registered node groups (existing MIGs) that belong to a given node pool.
	ExistingMigsInNodePool(nodePoolName string) []*GkeMig
	// GetBasenameForMig returns basename for this existing MIG
	GetBasenameForMig(mig *GkeMig) (string, error)
	// NodePoolSpecForNode returns the node pool spec for a particular node
	NodePoolSpecForNode(node *apiv1.Node) (*gkeclient.NodePoolSpec, error)
	// TrimLocationsForMachineConfig cross-checks each location for mig specification, and rejects locations where mig cannot be created.
	TrimLocationsForMachineConfig(locations []string, machineType string, acceleratorConfig *gke_api_beta.AcceleratorConfig, minCpuPlatform string, diskType string) []string
	// PlannedNodePoolLocations returns the locations that a node pool created from the given (not yet existing) MIG
	// would span. It is the same computation that is used to build the node pool spec on creation.
	PlannedNodePoolLocations(mig *GkeMig) ([]string, error)
	// MachineConfigProvider return the MachineConfigProvider.
	MachineConfigProvider() *machinetypes.MachineConfigProvider
	// ExperimentsManager returns the experiments.Manager.
	ExperimentsManager() experiments.Manager
	// SetRecommendation tracks a recommendation.
	SetRecommendation(migId string, rec ScaleUpRecommendation)
	// PopRecommendation returns and removes a recommendation.
	PopRecommendation(migId string) (rec ScaleUpRecommendation, ok bool)
	// ClearRecommendations removes all tracked recommendations.
	ClearRecommendations()
	// GetGeneralPurposeMachineFamilies returns the list of machine families enabled for general purpose workloads.
	GetGeneralPurposeMachineFamilies() []string
}

type ScaleUpTimeProvider interface {
	NodeGroupScaleUpTime(nodeGroup cloudprovider.NodeGroup) (time.Time, error)
}

// MigCreateNodePoolResult represent a set of MIGs created with call to GkeManager.CreateNodePool.
type MigCreateNodePoolResult struct {
	MainCreatedMig   *GkeMig
	ExtraCreatedMigs []*GkeMig
}

// AllCreatedMigs returns all created migs, main mig with extra migs.
func (r MigCreateNodePoolResult) AllCreatedMigs() []*GkeMig {
	var result []*GkeMig
	if r.MainCreatedMig != nil && !reflect.ValueOf(r.MainCreatedMig).IsNil() {
		result = append(result, r.MainCreatedMig)
	}
	result = append(result, r.ExtraCreatedMigs...)
	return result
}

// gkeConfigurationCache is used for storing cached cluster configuration.
type gkeConfigurationCache struct {
	sync.Mutex
	autoprovisioningLocations []string
}

// DaemonSetConditions gathers flags of daemon sets enabled on the cluster
type DaemonSetConditions struct {
	NodeLocalDNSEnabled          bool
	MetadataServerEnabled        bool
	WorkloadIdentityEnabled      bool
	WIImagePullMinVersion        *version.Version
	DisableWIImagePullForRiptide bool
	HighThroughputLoggingEnabled bool
	NetdEnabled                  bool
	IpMasqAgentEnabled           bool
}

type ScaleUpRecommendation struct {
	RecommendationId string
	// Either raw Flex Advisor integer string or 128-bit BLAKE3 hex hash of an RLA string specification.
	SpecKey string
	Source  internalmetrics.DemandFungibilitySource
}

// InitializationFunc type of function to be run ran once after the first successful refresh of cluster state.
type InitializationFunc func() error

func (cache *gkeConfigurationCache) setAutoprovisioningLocations(locations []string) {
	cache.Lock()
	defer cache.Unlock()

	cache.autoprovisioningLocations = make([]string, len(locations))
	copy(cache.autoprovisioningLocations, locations)
}

func (cache *gkeConfigurationCache) getAutoprovisioningLocations() []string {
	cache.Lock()
	defer cache.Unlock()

	locations := make([]string, len(cache.autoprovisioningLocations))
	copy(locations, cache.autoprovisioningLocations)
	return locations
}

type ClusterLocationsObserver interface {
	SetLocations(locations []string)
}

// gkeManagerImpl handles gce communication and data caching.
type gkeManagerImpl struct {
	// cache stores all MIGs of autoscaled node pools, regardless of which CA
	// instance owns them. MIGs stay registered when they get blocked (blocking
	// only flags them). Use it for bookkeeping (register/unregister,
	// invalidation) and node-pool-wide views; use migLister for anything that
	// acts on MIGs.
	cache                    *GkeCache
	gkeConfigurationCache    gkeConfigurationCache
	lastRefresh              time.Time
	machinesCacheLastRefresh time.Time
	machinesCacheRefresher   *machinesCacheRefresher
	validators.MachineConfigValidator
	surgeUpgradeResourceTracker *SurgeUpgradeResourceTracker
	defaultMaxPodsPerNode       atomic.Int64
	dataplaneV2Enabled          atomic.Bool
	isDefaultCCCEnabled         atomic.Bool
	targetNodeVersion           atomic.Pointer[string]
	downgradableVersion         atomic.Pointer[string]

	// configMu and cluster configuration fields protected by it.
	configMu                         sync.RWMutex
	confidentialNodesEnabled         bool
	confidentialInstanceType         string
	isClusterUsingPSCInfrastructure  bool
	defaultEnablePrivateNodes        bool
	NewNodePoolDaemonSetConditions   *DaemonSetConditions
	releaseChannel                   string
	clusterVersion                   string
	emulatedClusterVersion           string // Only contains the major and minor version, example value: "1.33"
	autoprovisioningNodePoolDefaults *gke_api_beta.AutoprovisioningNodePoolDefaults
	nodePoolDefaults                 *gke_api_beta.NodePoolDefaults
	clusterCreateTime                time.Time
	network                          *gce_api.Network
	networkPath                      string
	subnetworkPath                   string
	subnetwork                       string

	gkeService                 gkeclient.AutoscalingGkeClient
	gceService                 gceclient.AutoscalingInternalGceClient
	resizableVmService         resizablevms.Client
	recommendLocationsService  gceclient.RecommendLocationsClient
	atomicResizeRequestService resizerequestclient.ResizeRequestClient
	// TODO(b/381046606): Temporary service until migration to CreateInstance API
	flexResizeRequestService   resizerequestclient.ResizeRequestClient
	flexAdvisorService         api.AdviceProvider
	provisioningRequestManager manager.ProvisioningRequestManager
	matcher                    networking.Matcher
	reservationsPuller         *gceclient.ReservationsPuller
	resourcePolicyPuller       placement.ResourcePolicyPuller

	// migLister is backed by cache and limits it to the MIGs this CA instance
	// acts on: GetMigs/GetGkeMigs return unblocked MIGs, GetBlockedGkeMigs
	// blocked ones, and with --autoscaler-names all of them are limited to MIGs
	// owned by this instance. It also manages the blocklist (HandleMigIssue).
	migLister                     migListerInterface
	migInfoProvider               gce.MigInfoProvider
	availableCpuPlatformsProvider AvailableCpuPlatformsProvider
	availableDiskTypesProvider    AvailableDiskTypesProvider

	clusterName                   string
	location                      string
	projectId                     string
	domainUrl                     string
	napDefaultMachineTypeFamily   machinetypes.MachineFamily
	generalPurposeMachineFamilies []string
	templates                     *GkeTemplateBuilder
	interrupt                     chan struct{}
	client                        *http.Client
	clusterStarted                bool
	reserved                      *GkeReserved

	managerOptions      GkeManagerOptions
	gceConnectionConfig GceConnectionConfig

	initializationFuncs []InitializationFunc
	gkeMetrics          GkeMetrics
	initializationOnce  sync.Once

	allowlistedSystemLabelsMatcher *gkelabels.Matcher
	clusterLocationsObserver       ClusterLocationsObserver

	localSSDDiskSizeProvider *gkelocalssdsize.DynamicLocalSSDDiskSizeProvider

	autoscalingOptsProvider             AutoscalingOptionsProvider
	autoprovisioningEligibility         AutoprovisioningEligibility
	resizableVmAutoprovisioningProvider ekvm_provider_interfaces.ResizableVmAutoprovisioningProvider
	lookaheadBufferStrategyProvider     *lookaheadbuffer_strategy.Provider
	optsTracker                         *optstracking.OptionsTracker
	// migOwnershipFilteringEnabled is set iff --autoscaler-names is set, i.e.
	// migLister filters MIGs by ownership.
	migOwnershipFilteringEnabled bool
	// injectedMig is set for all existing node pools created by this instance of Cluster Autoscaler
	// and represents an injected specification of this MIG (before part of the spec was filled
	// on the GKE API side).
	// injectedMig is intended to use as a read-only copy
	migIdToInjectedNg map[gce.GceRef]*GkeMig
	// migIdToInjectedNgMutex guards migIdToInjectedNg as it's modified from a separate goroutine
	// after asynchronous node group creation in asyncGkeManager.
	migIdToInjectedNgMutex sync.Mutex
	draResourcePredictor   *dynamicresources.ResourcePredictor
	machineConfigProvider  *machinetypes.MachineConfigProvider

	// unownedMigsAtLastRefresh holds MIGs that were registered but not owned by
	// this CA instance during the last refreshNodePools. It lets
	// refreshNodePools validate templates of MIGs that become owned without
	// otherwise changing. The map is replaced on each refresh, never mutated.
	unownedMigsAtLastRefresh      map[gce.GceRef]bool
	unownedMigsAtLastRefreshMutex sync.Mutex

	resizableVmCustomThresholdsProvider ekvms_customthresholds.CustomThresholdsProvider
	churnTrackerConfigProvider          ekvms_churntracker.ConfigProvider
	recommendations                     sync.Map
}

// GceConnectionConfig is a config for GCE connection.
type GceConnectionConfig struct {
	UserAgent                      string
	Endpoint                       string
	ConcurrentRefreshes            int
	MigInstancesMinRefreshWaitTime time.Duration
}

// GkeManagerOptions contains option flags for GKE Manager.
type GkeManagerOptions struct {
	Regional                          bool
	AutopilotEnabled                  bool
	AutopilotHigherMaxPodsPerNode     bool
	ResizeRequestErrorHandlingEnabled bool
	MultiNetworkSupportEnabled        bool
	MultitenancyEnabled               bool
	WIImagePullMinVersion             *version.Version
	DisableWIImagePullForRiptide      bool
	bootDiskConfigEnabled             bool
	napDefaultMachineTypeFamily       string
	bulkGceMigInstancesListingEnabled bool
	allowlistedSystemLabelsMatcher    *gkelabels.Matcher
	cccAllowedSystemLabels            sets.Set[string]
	cpMaxParallelOps                  int
	cpMaxQueuedOps                    int
	asyncNodePoolsEnabled             bool
	enableUserAnyZoneSelection        bool
	MachineSerenityLabelsEnabled      bool
	DefaultReservedResourcesV2Enabled bool
	AuthoritativeMachinesCacheEnabled bool
	generalPurposeMachineFamilies     []string
}

// CreateGkeManager constructs GkeManager object.
func CreateGkeManager(
	ctx context.Context,
	projectId string,
	location string,
	client InternalClient,
	gceCache *gce.GceCache,
	cache *GkeCache,
	gceConnectionConfig GceConnectionConfig,
	managerOptions GkeManagerOptions,
	clusterName string,
	tracker *SurgeUpgradeResourceTracker,
	gkeReserved *GkeReserved,
	matcher networking.Matcher,
	clusterLocationsObserver ClusterLocationsObserver,
	optsTracker *optstracking.OptionsTracker,
	localSSDDiskSizeProvider localssdsize.LocalSSDSizeProvider,
	autoscalingOptsProvider AutoscalingOptionsProvider,
	autoprovisioningEligibility AutoprovisioningEligibility,
	resizableVmAutoprovisioningProvider ekvm_provider_interfaces.ResizableVmAutoprovisioningProvider,
	lookaheadBufferStrategyProvider *lookaheadbuffer_strategy.Provider,
	draResourcePredictor *dynamicresources.ResourcePredictor,
	reservationsPuller *gceclient.ReservationsPuller,
	resizableVmCustomThresholdsProvider ekvms_customthresholds.CustomThresholdsProvider,
	churnTrackerConfigProvider ekvms_churntracker.ConfigProvider,
) (GkeManager, error) {
	// Create cache and mig lister
	migLister := NewGkeMigLister(cache, BlockListRefreshIntervalTime, MarkedIrretrievableRefreshIntervalTime, MaxIrretrievableErrsBeforeBlocked)

	var autoscalerNames []string
	if optsTracker != nil {
		autoscalerNames = optsTracker.Options().AutoscalerNames
	}
	effectiveMigLister := NewFilteredMigLister(migLister, autoscalingOptsProvider, autoscalerNames)

	domainUrl := strings.TrimSuffix(gceConnectionConfig.Endpoint, "/")
	gceService := client.GCE
	napDefaultMachineTypeFamily, err := client.MachineConfigProvider.ToMachineFamily(managerOptions.napDefaultMachineTypeFamily)
	if err != nil {
		return nil, fmt.Errorf("error finding machine family %s", managerOptions.napDefaultMachineTypeFamily)
	}

	var dynamicLocalSSDDiskSizeProvider *gkelocalssdsize.DynamicLocalSSDDiskSizeProvider
	var ok bool
	if dynamicLocalSSDDiskSizeProvider, ok = localSSDDiskSizeProvider.(*gkelocalssdsize.DynamicLocalSSDDiskSizeProvider); !ok {
		return nil, fmt.Errorf("expected DynamicLocalSSDSizeProvider, got %v", reflect.TypeOf(localSSDDiskSizeProvider))
	}

	manager := &gkeManagerImpl{
		cache:                               cache,
		gceService:                          gceService,
		gkeService:                          client.GKE,
		resizableVmService:                  client.ResizableVmClient,
		recommendLocationsService:           client.RecommendLocations,
		flexAdvisorService:                  client.FlexAdvisor,
		atomicResizeRequestService:          client.AtomicResizeRequest,
		flexResizeRequestService:            client.FlexResizeRequest,
		provisioningRequestManager:          client.ProvisioningRequestManager,
		migLister:                           effectiveMigLister,
		migInfoProvider:                     gce.NewCachingMigInfoProvider(gceCache, effectiveMigLister, gceService, projectId, gceConnectionConfig.ConcurrentRefreshes, gceConnectionConfig.MigInstancesMinRefreshWaitTime, managerOptions.bulkGceMigInstancesListingEnabled, managerOptions.MultitenancyEnabled),
		availableCpuPlatformsProvider:       NewCachingAvailableCpuPlatformsProvider(cache, gceService),
		availableDiskTypesProvider:          NewCachingAvailableDiskTypesProvider(cache, gceService),
		MachineConfigValidator:              validators.NewCachedMachineConfigValidator(gceService, gceService, client.MachineConfigProvider),
		location:                            location,
		projectId:                           projectId,
		clusterName:                         clusterName,
		templates:                           &GkeTemplateBuilder{machineSerenityLabelsEnabled: managerOptions.MachineSerenityLabelsEnabled, defaultReservedResourcesV2Enabled: managerOptions.DefaultReservedResourcesV2Enabled},
		interrupt:                           make(chan struct{}),
		surgeUpgradeResourceTracker:         tracker,
		clusterCreateTime:                   time.Time{},
		reserved:                            gkeReserved,
		gceConnectionConfig:                 gceConnectionConfig,
		managerOptions:                      managerOptions,
		initializationFuncs:                 []InitializationFunc{},
		matcher:                             matcher,
		domainUrl:                           domainUrl,
		allowlistedSystemLabelsMatcher:      managerOptions.allowlistedSystemLabelsMatcher,
		generalPurposeMachineFamilies:       managerOptions.generalPurposeMachineFamilies,
		clusterLocationsObserver:            clusterLocationsObserver,
		localSSDDiskSizeProvider:            dynamicLocalSSDDiskSizeProvider,
		autoscalingOptsProvider:             autoscalingOptsProvider,
		autoprovisioningEligibility:         autoprovisioningEligibility,
		resizableVmAutoprovisioningProvider: resizableVmAutoprovisioningProvider,
		lookaheadBufferStrategyProvider:     lookaheadBufferStrategyProvider,
		optsTracker:                         optsTracker,
		migOwnershipFilteringEnabled:        len(autoscalerNames) > 0,
		migIdToInjectedNg:                   map[gce.GceRef]*GkeMig{},
		draResourcePredictor:                draResourcePredictor,
		reservationsPuller:                  reservationsPuller,
		machineConfigProvider:               client.MachineConfigProvider,
		napDefaultMachineTypeFamily:         napDefaultMachineTypeFamily,
		resizableVmCustomThresholdsProvider: resizableVmCustomThresholdsProvider,
		churnTrackerConfigProvider:          churnTrackerConfigProvider,
		gkeMetrics:                          internalmetrics.Metrics,
	}
	manager.machinesCacheRefresher = newMachinesCacheRefresher(manager)

	if err := manager.forceRefreshResources(); err != nil {
		return nil, err
	}

	// Computing options immediately after the initial Cluster proto is stored in forceRefreshResources()
	// The subsequent init logic relies on OptionsTracker fields calculated based on Cluster proto
	if optsTracker != nil {
		if err := optsTracker.RecomputeOptions(); err != nil {
			return nil, fmt.Errorf("failed to compute initial autoscaling options: %w", err)
		}
	}

	go wait.Until(func() {
		if err := manager.migInfoProvider.RegenerateMigInstancesCache(context.TODO()); err != nil {
			klog.Errorf("Error while regenerating Mig cache: %v", err)
		}
	}, time.Hour, ctx.Done())

	if managerOptions.asyncNodePoolsEnabled {
		var extGkeManager extendedGkeManager = manager
		return newAsyncGkeManager(ctx, extGkeManager, cache, managerOptions.cpMaxParallelOps, managerOptions.cpMaxQueuedOps, domainUrl), nil
	}

	return manager, nil
}

// Cleanup closes the channel to signal the go routine to stop that is handling the cache
func (m *gkeManagerImpl) Cleanup() error {
	close(m.interrupt)
	return nil
}

func (m *gkeManagerImpl) SetRecommendation(migId string, rec ScaleUpRecommendation) {
	m.recommendations.Store(migId, rec)
}

func (m *gkeManagerImpl) PopRecommendation(migId string) (rec ScaleUpRecommendation, ok bool) {
	if val, loaded := m.recommendations.LoadAndDelete(migId); loaded {
		data := val.(ScaleUpRecommendation)
		return data, true
	}
	return ScaleUpRecommendation{}, false
}

func (m *gkeManagerImpl) ClearRecommendations() {
	m.recommendations.Clear()
}

// IsMigOwned returns whether a MIG is owned by this CA instance. It's always
// true if MIG ownership filtering is disabled.
func (m *gkeManagerImpl) IsMigOwned(mig cloudprovider.NodeGroup) bool {
	if !m.IsMigOwnershipFilteringEnabled() || m.migLister == nil {
		return true
	}
	return m.migLister.IsMigOwned(mig)
}

// IsNodeOwned returns whether the node is owned by this CA instance, based on
// its ComputeClass. It's always true if MIG ownership filtering is disabled.
func (m *gkeManagerImpl) IsNodeOwned(node *apiv1.Node) bool {
	if !m.IsMigOwnershipFilteringEnabled() || !m.haveAutoscalingOptionsProvider() {
		return true
	}
	return m.autoscalingOptsProvider.IsNodeOwned(node)
}

// IsMigOwnershipFilteringEnabled returns whether MIGs are filtered by CA
// instance ownership.
func (m *gkeManagerImpl) IsMigOwnershipFilteringEnabled() bool {
	return m != nil && m.migOwnershipFilteringEnabled
}

// Client returns the authenticated GKE http client.
func (m *gkeManagerImpl) Client() *http.Client {
	return m.client
}

// GetCluster returns GKE cluster representation
func (m *gkeManagerImpl) GetCluster() (gkeclient.Cluster, error) {
	return m.gkeService.GetCluster()
}

// SetScaleUpTimeProvider sets the ScaleUpTimeProvider
func (m *gkeManagerImpl) SetScaleUpTimeProvider(provider ScaleUpTimeProvider) {
	if m.cache != nil {
		m.cache.scaleUpTimeProvider = provider
	}
}

func (m *gkeManagerImpl) validateNAPEnabled() error {
	if !m.IsNodeAutoprovisioningEnabled() {
		return caerrors.NewAutoscalerError(caerrors.InternalError, "This should be called only when Autoprovisioning is enabled")
	}
	return nil
}

func (m *gkeManagerImpl) refreshNodePools(nodePools []gkeclient.NodePool, allNodePoolNames sets.Set[string]) {
	existingMigs := map[gce.GceRef]struct{}{}
	newOrModifiedMigs := map[*GkeMig]bool{}
	nodePoolSpecs := make(map[string]*gkeclient.NodePoolSpec, len(nodePools))
	nodePoolStatuses := make(map[string]string, len(nodePools))
	// Invalidating the cache getting previously blocked migs
	prevBlockedMigs := m.migLister.InvalidateIrretrievableMigsCacheIfExpired()
	m.migLister.InvalidateOwnershipCache()

	m.unownedMigsAtLastRefreshMutex.Lock()
	prevUnownedMigs := m.unownedMigsAtLastRefresh
	m.unownedMigsAtLastRefreshMutex.Unlock()
	unownedMigs := map[gce.GceRef]bool{}

	for _, nodePool := range nodePools {
		nodePoolStatuses[nodePool.Name] = nodePool.Status
		nodePoolMigs, err := nodePoolMIGs(m, m.domainUrl, nodePool)
		unblockedMigs := make([]*GkeMig, 0, len(nodePoolMigs))

		if err != nil {
			// Errors in one node pool shouldn't affect others (or the other node pools should also get errors), so it's
			// probably better to skip a node pool in case of errors than to short-circuit the whole refresh.
			klog.Errorf("Failed to refresh node pool %q, skipping (it won't be autoscaled until the next refresh): %v", nodePool.Name, err)
			continue
		}
		for _, mig := range nodePoolMigs {
			migRef := mig.GceRef()
			// Check if the MIG was previously blocked
			if _, wasBlocked := prevBlockedMigs[migRef]; wasBlocked {
				klog.V(4).Infof("Revalidating previously blocked mig: %s", migRef.Name)
				m.validateMigTemplateNode(mig)
			}
			// Register MIG if not blocked
			if blocked, reason := m.cache.BlockReason(migRef); !blocked {
				unblockedMigs = append(unblockedMigs, mig)
			} else {
				klog.Warningf("Skipping registering blocked irretrievable mig %s to cache, reason: %v", migRef.Name, reason)
			}
		}
		// AddMigsToNodePool must be called with all MIGs belonging to the same node pool
		// before RegisterMig is called. This is because RegisterMig uses DeepEqual, which
		// includes comparing the nodePool field. Since `unblockedMigs` contains
		// all unblocked MIGs from the current `nodePool`, this assignment ensures
		// `nodePool` is correctly set for each MIG in this node pool.

		if nodePool.Autoscaled {
			AddMigsToNodePool(nodePool.Name, unblockedMigs...)
			for _, mig := range unblockedMigs {
				existingMigs[mig.GceRef()] = struct{}{}
				isOwned := m.migLister.IsMigOwned(mig)
				// Register all MIGs in cache (for ExistingMigsInNodePool), but
				// only validate templates for owned MIGs to avoid uncached GCE
				// template fetches. MIGs that became owned since the last
				// refresh are validated even if they didn't change.
				registered := m.cache.RegisterMig(mig)
				if isOwned && (registered || prevUnownedMigs[mig.GceRef()]) {
					newOrModifiedMigs[mig] = true
				}
				if !isOwned {
					unownedMigs[mig.GceRef()] = true
				}
			}
		}

		// We add all node pools specs to the map, whether they are autoscaled or not
		nodePoolSpecs[nodePool.Name] = nodePool.Spec
	}
	m.cache.InvalidateNodePoolSpecCache()
	m.cache.RegisterNodePoolSpecs(nodePoolSpecs)
	m.cache.SetNodePoolStatuses(nodePoolStatuses)
	for mig := range newOrModifiedMigs {
		m.validateMigTemplateNode(mig)
	}
	m.unownedMigsAtLastRefreshMutex.Lock()
	m.unownedMigsAtLastRefresh = unownedMigs
	m.unownedMigsAtLastRefreshMutex.Unlock()

	// Iterate over m.cache (not m.migLister) so deleted unowned MIGs are also
	// unregistered.
	for _, mig := range m.cache.GetGkeMigs() {
		if m.cache.IsMigBlocked(mig.GceRef()) {
			continue
		}
		if _, found := existingMigs[mig.GceRef()]; !found {
			m.cache.UnregisterMig(mig)
		}
	}
	m.cleanUpOutdatedMigIdToInjectedNg()
	m.cache.SetAllNodePoolNames(allNodePoolNames)
}

func (m *gkeManagerImpl) cleanUpOutdatedMigIdToInjectedNg() {
	m.migIdToInjectedNgMutex.Lock()
	defer m.migIdToInjectedNgMutex.Unlock()
	for migRef := range m.migIdToInjectedNg {
		if time.Now().After(m.cache.LastMigRegistration(migRef).Add(injectedMigCacheTTL)) {
			delete(m.migIdToInjectedNg, migRef)
		}
	}
}

// validateMigTemplateNode validates the MIG and if an error of type CloudProviderError
// is found the mig is blocked to not cause CA breaking the loop
func (m *gkeManagerImpl) validateMigTemplateNode(mig *GkeMig) {
	_, err := m.GetMigTemplateNodeInfo(mig)
	if err != nil && isCloudProviderError(err) {
		klog.Errorf("An error occurred when processing mig %s: %v", mig.GceRef().Name, err)
		m.cache.MarkIrretrievableMig(mig.GceRef(), 1, IrretrievableMigReasonCloudProviderError)
	}
}

func nodePoolMIGs(gkeManager GkeManager, domainUrl string, nodePool gkeclient.NodePool) ([]*GkeMig, error) {
	var migs []*GkeMig
	for _, igurl := range nodePool.InstanceGroupUrls {

		project, zone, name, err := gce.ParseIgmUrl(igurl)
		if err != nil {
			return nil, err
		}
		blueGreenInfo, err := getMigBlueGreenInfo(nodePool.BlueGreenInfo, igurl)
		if err != nil {
			// This probably means that there's an ongoing B/G update, but there's something wrong with how we consume
			// the B/G API. In that case, it seems better to return an error here and skip scaling this node pool until
			// the update finishes. This means that CA won't be able to scale it beyond the original capacity if more pods
			// appear. An alternative could be treating the node pool as if the update wasn't happening (i.e. set
			// blueGreenInfo to nil without returning an error), but then we risk CA scaling down blue MIGs.
			return nil, fmt.Errorf("couldn't parse B/G info for node pool %q: %w", nodePool.Name, err)
		}
		gceRef := gce.GceRef{
			Name:    name,
			Zone:    zone,
			Project: project,
		}
		mig := NewGkeMig(gceRef, domainUrl, gkeManager)
		mig.exist = true
		mig.autoprovisioned = nodePool.Autoprovisioned
		mig.nodeConfig = &NodeConfig{
			ThreadsPerCore:     nodePool.ThreadsPerCore,
			Version:            nodePool.Version,
			IsConfidentialNode: nodePool.ConfidentialNodesEnabled,
		}
		mig.minSize = int(nodePool.MinNodeCount)
		mig.maxSize = int(nodePool.MaxNodeCount)
		mig.totalMinSize = int(nodePool.TotalMinNodeCount)
		mig.totalMaxSize = int(nodePool.TotalMaxNodeCount)
		mig.locationPolicy = toLocationPolicyEnum(nodePool.LocationPolicy)
		mig.spec = nodePool.Spec
		mig.blueGreenInfo = blueGreenInfo
		mig.queuedProvisioning = nodePool.QueuedProvisioning
		// TODO(b/420880764): verify whether shortLivedUpgradeInProgress is correctly propagated despite missing here
		mig.status = nodePool.Status
		mig.deploymentType = gkeManager.GetDeploymentType(gceRef, nodePool.Spec)
		migs = append(migs, mig)
	}

	return migs, nil
}

func getMigBlueGreenInfo(blueGreenInfo *gkeclient.BlueGreenInfo, migUrl string) (*MigBlueGreenInfo, error) {
	if blueGreenInfo == nil {
		// No B/G update in progress in this node pool.
		return nil, nil
	}
	for _, greenMigUrl := range blueGreenInfo.GreenMigUrls {
		if migUrl == greenMigUrl {
			if blueGreenInfo.Autoscaled {
				return &MigBlueGreenInfo{Color: GreenMig, Phase: blueGreenInfo.Phase, IsAutoScaled: true}, nil
			}
			return &MigBlueGreenInfo{Color: GreenMig, Phase: blueGreenInfo.Phase}, nil
		}
	}
	for _, blueMigUrl := range blueGreenInfo.BlueMigUrls {
		if migUrl == blueMigUrl {
			if blueGreenInfo.Autoscaled {
				return &MigBlueGreenInfo{Color: BlueMig, Phase: blueGreenInfo.Phase, IsAutoScaled: true}, nil
			}
			return &MigBlueGreenInfo{Color: BlueMig, Phase: blueGreenInfo.Phase}, nil
		}
	}
	return nil, fmt.Errorf("MIG %q is not marked as blue or green", migUrl)
}

// GetNumberOfSurgeNodesInMig get the number of surge nodes in a mig.
func (m *gkeManagerImpl) GetNumberOfSurgeNodesInMig(mig *GkeMig) int {
	if m.surgeUpgradeResourceTracker == nil {
		return 0
	}
	if !mig.Exist(context.TODO()) {
		return 0
	}

	surgeNodes, err := m.surgeUpgradeResourceTracker.SurgeNodesInMIG(mig)
	if err != nil {
		klog.Errorf("could not get surge nodes in group; %v", err)
		return 0
	}
	return surgeNodes
}

// AreConfidentialNodesEnabled checks if ConfidentialNodes are enabled in cluster.
// AreConfidentialNodesEnabled returns true if confidential nodes are enabled or a specific confidential instance type is requested.
func (m *gkeManagerImpl) AreConfidentialNodesEnabled() bool {
	m.configMu.RLock()
	enabled := m.confidentialNodesEnabled
	confidentialInstanceType := m.confidentialInstanceType
	m.configMu.RUnlock()
	if enabled {
		return true
	}
	return confidentialInstanceType != "" && confidentialInstanceType != gkelabels.UnspecifiedConfidentialNodeTypeValue
}

// GetConfidentialInstanceType returns the confidential instance type of the cluster.
func (m *gkeManagerImpl) GetConfidentialInstanceType() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.confidentialInstanceType
}

// IsMachineSerenityLabelsEnabled returns whether machine serenity labels are enabled.
func (m *gkeManagerImpl) IsMachineSerenityLabelsEnabled() bool {
	return m.managerOptions.MachineSerenityLabelsEnabled
}

// IsClusterUsingPSCInfrastructure checks if cluster is using PSC infrastructure. If so, cluster support public and private nodes.
func (m *gkeManagerImpl) IsClusterUsingPSCInfrastructure() bool {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.isClusterUsingPSCInfrastructure
}

// GetDefaultEnablePrivateNodes returns cluster default private nodes setting.
func (m *gkeManagerImpl) GetDefaultEnablePrivateNodes() bool {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.defaultEnablePrivateNodes
}

// GetDefaultNodePoolDiskType returns a default node pool disk type
// Configured on cluster creation:
// ref: https://cloud.google.com/kubernetes-engine/docs/how-to/custom-boot-disks#specify
func (m *gkeManagerImpl) GetDefaultNodePoolDiskType() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	if m.autoprovisioningNodePoolDefaults != nil {
		return m.autoprovisioningNodePoolDefaults.DiskType
	}
	return gce.DefaultBootDiskType
}

// GetDefaultNodePoolMinCpuPlatform returns a default node pool min cpu platform
func (m *gkeManagerImpl) GetDefaultNodePoolMinCpuPlatform() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	if m.autoprovisioningNodePoolDefaults != nil {
		return m.autoprovisioningNodePoolDefaults.MinCpuPlatform
	}
	return ""
}

// GetDefaultNodePoolDiskSizeGB returns a default node pool disk size GiB
func (m *gkeManagerImpl) GetDefaultNodePoolDiskSizeGB() int64 {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	if m.autoprovisioningNodePoolDefaults != nil && m.autoprovisioningNodePoolDefaults.DiskSizeGb != 0 {
		return m.autoprovisioningNodePoolDefaults.DiskSizeGb
	}
	if m.managerOptions.AutopilotEnabled {
		return machinetypes.DefaultDiskSizeGBForAutopilot
	}
	return machinetypes.DefaultDiskSizeGBForStandard
}

// GetNewNodePoolDaemonSetConditions returns the flags for gke daemon sets
func (m *gkeManagerImpl) GetNewNodePoolDaemonSetConditions() *DaemonSetConditions {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	if m.NewNodePoolDaemonSetConditions == nil {
		return &DaemonSetConditions{}
	}
	return m.NewNodePoolDaemonSetConditions
}

// GetExistingNodeGroupLocations returns a list of locations for created node groups
func (m *gkeManagerImpl) GetExistingNodeGroupLocations() []string {
	return m.migLister.GetGkeMigsLocations()
}

// GetAutoprovisioningLocations returns a list of locations where NAP can create new nodepools.
func (m *gkeManagerImpl) GetAutoprovisioningLocations() []string {
	if err := m.validateNAPEnabled(); err != nil {
		return []string{}
	}
	return m.gkeConfigurationCache.getAutoprovisioningLocations()
}

// DeleteNodePool deletes a node pool corresponding to the given MIG.
func (m *gkeManagerImpl) DeleteNodePool(toBeRemoved *GkeMig) error {
	err := m.DeleteNodePoolNoRefresh(toBeRemoved)
	if err != nil {
		return err
	}
	return m.refreshGkeResources()
}

// DeleteNodePoolNoRefresh deletes a node pool corresponding to the given MIG but does not refresh cluster resources.
func (m *gkeManagerImpl) DeleteNodePoolNoRefresh(toBeRemoved *GkeMig) error {
	if err := m.validateNAPEnabled(); err != nil {
		return err
	}

	if !toBeRemoved.Autoprovisioned(context.TODO()) {
		return fmt.Errorf("only autoprovisioned node pools can be deleted")
	}
	// TODO: handle multi-zonal node pools.
	err := m.gkeService.DeleteNodePool(toBeRemoved.NodePoolName())
	if err == nil {
		// Remove nodepool from the cache so NAP cleanup does not analyze already removed migs previously marked as missing.
		m.cache.UnregisterNodePool(toBeRemoved.NodePoolName())
	}
	return err
}

// DeleteNodePoolAsync deletes node pool asynchronously. Returns immediately.
func (m *gkeManagerImpl) DeleteNodePoolAsync(toBeRemoved *GkeMig, finalizer interfaces.AsyncNodeGroupFinalizer) error {
	return fmt.Errorf("async node pool removal is not supported by gkeManager")
}

// GetMigsTargetSize gets sum of MIGs target sizes.
func (m *gkeManagerImpl) GetMigsTargetSize(migRefs []gce.GceRef) (int64, error) {
	var migsTargetSize int64
	for _, migRef := range migRefs {
		migSize, err := m.migInfoProvider.GetMigTargetSize(context.TODO(), migRef)
		if err != nil {
			return 0, fmt.Errorf("could not get mig size for mig (%s), got error: %v", migRef.String(), err)
		}
		migsTargetSize += migSize
	}
	return migsTargetSize, nil
}

func (m *gkeManagerImpl) validateLocationForMachineConfig(location string, machineType string, acceleratorConfig *gke_api_beta.AcceleratorConfig) (ok bool, reason string, err error) {
	err = m.ValidateMachineTypeConfig(machineType, location)
	if err != nil {
		return false,
			fmt.Sprintf("Machine type %s is not supported in zone %v", machineType, location),
			nil
	}
	if acceleratorConfig == nil {
		return true, "", nil
	}
	machine, err := m.GetMachineType(machineType, location)
	if err != nil {
		if isNonQuotaHTTP403Error(err) {
			return false, fmt.Sprintf("Machine type %s is not available in zone %v", machineType, location), nil
		}
		return false, "",
			fmt.Errorf("couldn't get cpus and mem for machineType %s in zone %s; %w", machineType, location, err)
	}
	// We provide an empty gpuPartitionSize and gpuMaxSharedClients because the accelerator count was already recalculated according to partitioning.
	err = m.ValidateGpuConfig(acceleratorConfig.AcceleratorType, "", "", "", machineType, acceleratorConfig.AcceleratorCount, location, machine.CPU, machine.Memory)
	if err != nil {
		return false,
			fmt.Sprintf("GPU configuration (gpuType %s, gpuCount %d, machineType %s) is not supported in zone %v",
				acceleratorConfig.AcceleratorType, acceleratorConfig.AcceleratorCount, machineType, location),
			nil
	}
	return true, "", nil
}

func (m *gkeManagerImpl) validateLocationForMinCpuPlatform(location string, requestedMinCpuPlatform string) (ok bool, reason string, err error) {
	if requestedMinCpuPlatform == "" {
		return true, "", nil
	}
	availableCpuPlatforms, err := m.availableCpuPlatformsProvider.GetAvailableCpuPlatforms(location)
	if err != nil {
		return false, "", err
	}
	for _, cpuPlatform := range availableCpuPlatforms {
		if cpuPlatform == requestedMinCpuPlatform {
			return true, "", nil
		}
	}
	return false, fmt.Sprintf("CPU platform %v is not supported in zone %v; supported CPU platforms %#v", requestedMinCpuPlatform, location, availableCpuPlatforms), nil
}

func (m *gkeManagerImpl) ValidateLocationForDiskType(location string, requestedDiskType string) (ok bool, reason string, err error) {
	if requestedDiskType == "" {
		return true, "", nil
	}

	availableDiskTypes, err := m.availableDiskTypesProvider.GetAvailableDiskTypes(location)
	if err != nil {
		return false, "", err
	}

	for _, diskType := range availableDiskTypes {
		if diskType == requestedDiskType {
			return true, "", nil
		}
	}

	return false, fmt.Sprintf("Disk type %s is not supported in zone %v; supported disk types: %#v", requestedDiskType, location, availableDiskTypes), nil
}

func (m *gkeManagerImpl) limitNodePoolLocations(
	mainZone string,
	specifiedLocations []string,
	machineType string,
	diskType string,
	acceleratorConfig *gke_api_beta.AcceleratorConfig,
	requestedMinCpuPlatform string,
	compactPlacement bool,
	reservationZoneSpecified bool) ([]string, error) {
	reasons := make(map[string]string)
	testFunctions := []func(location string) (ok bool, reason string, err error){
		func(location string) (ok bool, reason string, err error) {
			return m.validateLocationForMachineConfig(location, machineType, acceleratorConfig)
		},
		func(location string) (ok bool, reason string, err error) {
			return m.validateLocationForMinCpuPlatform(location, requestedMinCpuPlatform)
		},
		func(location string) (ok bool, reason string, err error) {
			return m.ValidateLocationForDiskType(location, diskType)
		},
	}

	var allZones []string
	if m.managerOptions.enableUserAnyZoneSelection {
		clusterRegion, err := gkeutil.GetRegionFromLocation(m.GetLocation())
		if err != nil {
			return nil, err
		}
		allZones, err = m.GetZonesInRegion(clusterRegion)
		if err != nil {
			return nil, err
		}
	} else {
		allZones = m.GetAutoprovisioningLocations()
	}

	for _, location := range allZones {
		for _, testFunction := range testFunctions {
			ok, reason, err := testFunction(location)
			if err != nil {
				if !isNonQuotaHTTP403Error(err) {
					return nil, err
				}
				ok = false
				reason = fmt.Sprintf("Zone %v is forbidden: %v", location, err)
			}
			if !ok {
				oldReason := reasons[location]
				if oldReason != "" {
					reason = fmt.Sprintf("%s; %v", oldReason, reason)
				}
				reasons[location] = reason
			}
		}
	}

	klog.V(6).Infof("Filtering out some locations; %v", reasons)

	if _, masterLocationFailed := reasons[mainZone]; masterLocationFailed {
		return nil, fmt.Errorf("cannot create node pool for master location %v; %v", mainZone, reasons[mainZone])
	}

	if compactPlacement && len(specifiedLocations) > 1 {
		return nil, fmt.Errorf("cannot create node pool for multiple specified locations %v when using compact placement", specifiedLocations)
	}

	// Compact Placement node pools and/or node pools which request reservation have to be limited to a single zone,
	// so we're choosing pre-selected zone
	if compactPlacement || reservationZoneSpecified {
		return []string{mainZone}, nil
	}

	// Prioritize specified locations if available.
	if len(specifiedLocations) > 0 {
		allZonesMap := make(map[string]bool)
		for _, loc := range allZones {
			allZonesMap[loc] = true
		}

		// TODO(b/517095739): Reject node pool options with bad specified zones - reject all requirements for bad specified zones in injection.go.
		// We should not create an option with specified zones outside of
		// AP locations or all zones. Such a option should be discarded early.
		failedReasons := make([]string, 0)
		failed := false
		for _, location := range specifiedLocations {
			if _, found := allZonesMap[location]; !found {
				newReason := fmt.Sprintf("location %v not configured for autoprovisioning", location)
				failedReasons = append(failedReasons, newReason)
				failed = true
			}
			if _, locationFailed := reasons[location]; locationFailed {
				// TODO(b/517095162): report this to CRD Validator
				failedReasons = append(failedReasons, reasons[location])
				failed = true
			}
		}
		if failed {
			errMsg := strings.Join(failedReasons, "; ")
			return nil, fmt.Errorf("cannot create node pool for specified locations: %v; %v", specifiedLocations, errMsg)
		}

		return specifiedLocations, nil
	}

	// Fallback to Autoprovisioning Locations if not specified.
	var validLocations []string
	for _, location := range m.GetAutoprovisioningLocations() {
		if _, failedLocation := reasons[location]; !failedLocation {
			validLocations = append(validLocations, location)
		}
	}

	return validLocations, nil
}

func usesPlacement(mig *GkeMig) bool {
	return mig.spec.PlacementGroup.UsesPlacement() || mig.spec.TpuMultiHost
}

// reservationZoneSpecified validates the reservation zone, if present.
// if affinity is specific and reservation zone is present,
// then the node pool locations should be limited to reservation zone.
func reservationZoneSpecified(mig *GkeMig) bool {
	if len(mig.spec.Labels) == 0 {
		return false
	}
	zone := mig.spec.Labels[gkelabels.ReservationZoneLabel]
	return mig.spec.ReservationAffinity != nil && mig.spec.ReservationAffinity.ConsumeReservationType == gkeclient.ReservationAffinitySpecific && zone == mig.gceRef.Zone
}

// CreateNodePool creates a node pool based on provided spec and returns newly created MIG.
func (m *gkeManagerImpl) CreateNodePool(mig *GkeMig) (MigCreateNodePoolResult, error) {
	nodePoolSpec, err := m.NewNodePoolSpec(mig)
	if err != nil {
		return MigCreateNodePoolResult{}, err
	}
	err = m.CreateNodePoolNoRefresh(mig.NodePoolName(), nodePoolSpec)
	// opErr is set when the create operation failed, but the node pool may still exist and be usable
	// (e.g. only some of its zones failed). The outcome is then decided below based on the node pool state.
	var opErr error
	switch {
	case err == nil:
	case requiresNodePoolStateCheck(err):
		klog.Warningf("Node pool %s create operation did not complete cleanly, checking node pool state: %v", mig.NodePoolName(), err)
		opErr = err
	case caerrors.ToAutoscalerError(caerrors.InternalError, err).Type() == gkeclient.GkePersistentOperationError:
		klog.V(2).Infof("Node pool creation has failed with err: %v, delete broken node pool: %s", err, mig.NodePoolName())
		m.CleanUpBrokenNodePool(mig.NodePoolName())
		return MigCreateNodePoolResult{}, err
	default:
		// The request was rejected, so no node pool was created, the existing one (ALREADY_EXISTS) may not be ours,
		// or the error doesn't warrant clean-up (e.g. prioritized-subnet exhaustion).
		klog.V(2).Infof("Node pool create request has failed, err: %v", err)
		return MigCreateNodePoolResult{}, err
	}

	// The node pool counts as created only once a MIG is listed for the main zone. If only the main zone failed in a
	// multi-zonal (RUNNING_WITH_ERROR) node pool, either no main-zone MIG is listed, so CA deletes the node pool after
	// the timeout, or GKE still lists the never-created MIG, which CA then returns without checking it exists in GCE.
	// TODO: fall back to a healthy zone's MIG when the main zone failed.

	// lastRefreshErr is the error of the last cluster refresh, if it failed. Refresh errors are retried until the
	// timeout, so that a broken node pool is still cleaned up and the create operation error isn't lost.
	var lastRefreshErr error
	for start := time.Now(); time.Since(start) < migCreationWaitTimeout; time.Sleep(migCreationCheckInterval) {
		if lastRefreshErr = m.refreshGkeResources(); lastRefreshErr != nil {
			klog.Warningf("Failed to refresh GKE resources while waiting for node pool %s, retrying: %v", mig.NodePoolName(), lastRefreshErr)
			continue
		}
		// Check the status first: an ERROR node pool may have no main-zone MIG and would otherwise be deleted only after the timeout.
		if status, _ := m.cache.NodePoolStatus(mig.NodePoolName()); status == NodePoolErrorStatus {
			klog.Warningf("Node pool creation has failed: node pool has error status, delete broken node pool: %s", mig.NodePoolName())
			m.CleanUpBrokenNodePool(mig.NodePoolName())
			return MigCreateNodePoolResult{}, nodePoolCreationError(fmt.Sprintf("node pool %s has error status", mig.NodePoolName()), opErr)
		}
		result := m.getNodePoolCreationResult(mig)
		if result != nil && result.MainCreatedMig != nil {
			if opErr != nil {
				klog.Warningf("Node pool %s is usable (status: %s) despite create operation error: %v", mig.NodePoolName(), result.MainCreatedMig.Status(), opErr)
			}
			for _, createdMig := range result.AllCreatedMigs() {
				m.SetInjectedMig(createdMig, mig)
			}
			extraMigsRefs := make([]gce.GceRef, 0, len(result.ExtraCreatedMigs))
			for _, extraMig := range result.ExtraCreatedMigs {
				extraMigsRefs = append(extraMigsRefs, extraMig.GceRef())
			}
			klog.Infof("created main MIG %+v and following extra MIGs %+v", result.MainCreatedMig, extraMigsRefs)
			return *result, nil
		}
	}
	klog.V(2).Infof("Node pool creation has failed: main MIG wasn't found, delete broken node pool: %s", mig.NodePoolName())
	m.CleanUpBrokenNodePool(mig.NodePoolName())
	failure := fmt.Sprintf("could not find main MIG for node pool %s", mig.NodePoolName())
	if lastRefreshErr != nil {
		failure = fmt.Sprintf("%s (last refresh error: %v)", failure, lastRefreshErr)
	}
	return MigCreateNodePoolResult{}, nodePoolCreationError(failure, opErr)
}

// PlannedNodePoolLocations returns the locations that a node pool created from the given (not yet existing) MIG
// would span. The MIG's zone is the main zone of the node pool. The result depends only on the MIG spec and
// cached zonal machine configuration data; it does not account for scale-up backoff.
func (m *gkeManagerImpl) PlannedNodePoolLocations(mig *GkeMig) ([]string, error) {
	if mig == nil {
		return nil, fmt.Errorf("mig is nil")
	}
	if mig.spec == nil {
		return nil, fmt.Errorf("could not find mig spec for mig %s", mig.NodePoolName())
	}
	if len(mig.spec.Accelerators) > 1 {
		return nil, fmt.Errorf("autoprovisioning for MIG with multiple accelerators is not supported (%s)", mig.NodePoolName())
	}

	var acceleratorConfig *gke_api_beta.AcceleratorConfig
	if len(mig.spec.Accelerators) > 0 {
		acceleratorConfig = mig.spec.Accelerators[0]
	}

	// non-empty specifiedLocations can currently only be a result of CCC zonal preferences
	specifiedLocations := mig.spec.Locations
	return m.limitNodePoolLocations(mig.GceRef().Zone, specifiedLocations, mig.spec.MachineType, mig.spec.DiskType, acceleratorConfig, mig.spec.MinCpuPlatform,
		usesPlacement(mig), reservationZoneSpecified(mig))
}

// NewNodePoolSpec creates node-pool spec based on mig definition.
func (m *gkeManagerImpl) NewNodePoolSpec(mig *GkeMig) (*gkeclient.NodePoolSpec, error) {
	if err := m.validateNAPEnabled(); err != nil {
		return nil, err
	}

	locations, err := m.PlannedNodePoolLocations(mig)
	if err != nil {
		return nil, err
	}

	// Make copy-by-value.
	nodePoolSpec := *mig.spec
	nodePoolSpec.Locations = locations

	// Remove internal Labels and Taints.
	nodePoolSpec.Labels = filterOutExternalSystemLabels(nodePoolSpec.Labels, m.allowlistedSystemLabelsMatcher, m.managerOptions)
	nodePoolSpec.Taints = filterOutSystemTaints(nodePoolSpec.Taints)

	m.applyClusterConfig(&nodePoolSpec)
	if mig.spec.Labels != nil {
		// GKE client in its createNodePoolRequest uses the ClusterSubnetworkName in configuring the additional networks to exclude it from the update operation.
		// In MT we want to exclude the tenant default network instead of the cluster default network, hence this override.
		if tenantUID, ok := mig.spec.Labels[multitenancy.TenantUIDLabel]; ok && tenantUID != "" {
			nodePoolSpec.ClusterSubnetwork = "gke-" + tenantUID
		}
	}
	return &nodePoolSpec, nil
}

func (m *gkeManagerImpl) applyClusterConfig(nodePoolSpec *gkeclient.NodePoolSpec) {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	nodePoolSpec.Defaults = gkeclient.CloneAutoprovisioningNodePoolDefaults(m.autoprovisioningNodePoolDefaults)
	nodePoolSpec.ClusterNetworkPath = m.networkPath
	nodePoolSpec.ClusterSubnetworkPath = m.subnetworkPath
	nodePoolSpec.ClusterSubnetwork = m.subnetwork
}

// CreateNodePoolNoRefresh initiates node pool creation, but does not wait for node pools to be created and registered in GKE.
func (m *gkeManagerImpl) CreateNodePoolNoRefresh(nodePoolName string, nodePoolSpec *gkeclient.NodePoolSpec) error {
	if err := m.validateNAPEnabled(); err != nil {
		return err
	}
	return m.gkeService.CreateNodePool(nodePoolName, nodePoolSpec)
}

// UpdateNodePoolLabels updates node pool labels.
func (m *gkeManagerImpl) UpdateNodePoolLabels(nodePoolName string, labels map[string]string) error {
	return m.gkeService.UpdateNodePoolLabels(nodePoolName, labels)
}

// getNodePoolCreationResult returns node pool creation result based on registered migs.
func (m *gkeManagerImpl) getNodePoolCreationResult(mig *GkeMig) *MigCreateNodePoolResult {
	result := MigCreateNodePoolResult{}
	for _, gkeMig := range m.migLister.GetGkeMigs() {
		if gkeMig.NodePoolName() == mig.NodePoolName() {
			// Compact Placement node pools are always in a single zone, but the zone is picked at random,
			// so it may be different than the zone originally assigned to the mig.
			if gkeMig.gceRef.Zone == mig.gceRef.Zone || usesPlacement(mig) {
				result.MainCreatedMig = gkeMig
			} else {
				result.ExtraCreatedMigs = append(result.ExtraCreatedMigs, gkeMig)
			}
		}
	}
	if result.MainCreatedMig != nil {
		return &result
	}
	return nil
}

// CreateNodePoolAsync implements GkeManager. Returns error as only AsyncGkeManager handles async node pool creation.
func (m *gkeManagerImpl) CreateNodePoolAsync(mig *GkeMig, _ interfaces.AsyncNodeGroupUpdater, _ interfaces.AsyncNodeGroupInitializer) (MigCreateNodePoolResult, error) {
	return MigCreateNodePoolResult{}, fmt.Errorf("async node pool creation is not supported by sync gkeManager")
}

// IsUpcoming implements GkeManager. Always returns false as only AsyncGkeManager handles upcoming node groups.
func (m *gkeManagerImpl) IsUpcoming(mig *GkeMig) bool {
	return false
}

// GetImageTypeForNap returns the default Node Autoprovisioning Image Type for a mig.
func (m *gkeManagerImpl) GetImageTypeForNap(mig *GkeMig) string {
	if mig.spec != nil {
		itype := strings.ToLower(mig.spec.ImageType)
		if itype == string(gce.OperatingSystemImageCOSContainerd) || itype == string(gce.OperatingSystemImageUbuntuContainerd) || itype == "custom_containerd" {
			return itype
		} else if itype != "" {
			klog.Warningf("Invalid ImageType for a mig: %v, using default image type.", itype)
		}
	}
	m.configMu.RLock()
	defaults := m.autoprovisioningNodePoolDefaults
	m.configMu.RUnlock()
	if defaults != nil && defaults.ImageType != "" {
		return defaults.ImageType
	}
	return strings.ToLower(defaultImageType)
}

// GetOsDistributionForNap returns the Node Autoprovisioning Operating System distribution for a mig.
func (m *gkeManagerImpl) GetOsDistributionForNap(mig *GkeMig) gce.OperatingSystemDistribution {
	imageType := m.GetImageTypeForNap(mig)
	switch imageType {
	case string(gce.OperatingSystemImageCOS):
		return gce.OperatingSystemDistributionCOS
	case string(gce.OperatingSystemImageUbuntu):
		return gce.OperatingSystemDistributionUbuntu
	case string(gce.OperatingSystemImageCOSContainerd):
		return gce.OperatingSystemDistributionCOS
	case string(gce.OperatingSystemImageUbuntuContainerd):
		return gce.OperatingSystemDistributionUbuntu
	case "custom_containerd":
		if mig != nil && mig.spec != nil && mig.spec.SelfServiceMetadata != nil {
			imageName := strings.ToLower(mig.spec.SelfServiceMetadata[selfservice.CustomImageNameMetadataKey])
			if strings.Contains(imageName, "ubuntu") {
				return gce.OperatingSystemDistributionUbuntu
			}
		}
		return gce.OperatingSystemDistributionCOS
	default:
		klog.Errorf("Unknown OperatingSystemDistribution for %s, using default OS Distribution", imageType)
		return defaultOsDistribution
	}
}

func (m *gkeManagerImpl) refreshMachinesCacheIfStale() error {
	if !m.managerOptions.AuthoritativeMachinesCacheEnabled {
		return m.legacyRefreshMachinesCacheIfStale()
	}
	return m.machinesCacheRefresher.refreshIfStale()
}

// legacyRefreshMachinesCacheIfStale refreshes machines cache using legacy polling method if lastRefresh + refreshInterval >= time.Now()
// Warning: ...IfStale in the name regards only timeout interval and not whether set of zones that should be queried changed - this is actually a known issue where this method is not reacting to new zones appropriately
func (m *gkeManagerImpl) legacyRefreshMachinesCacheIfStale() error {
	if m.machinesCacheLastRefresh.Add(legacyMachinesRefreshInterval).After(time.Now()) {
		return nil
	}
	// Machine types cache is only updated directly after refreshing cluster resources, so value from cache should be good enough.
	migLocations := m.migLister.GetGkeMigsLocations()
	locations := make(map[string]struct{}, len(migLocations))
	for _, l := range migLocations {
		locations[l] = struct{}{}
	}
	if m.IsNodeAutoprovisioningEnabled() {
		for _, l := range m.GetAutoprovisioningLocations() {
			locations[l] = struct{}{}
		}
	}
	machinesCache := make(map[gce.MachineTypeKey]gce.MachineType)
	var firstForbiddenErr error
	succeededZones := 0
	for location := range locations {
		machineTypes, err := m.gceService.FetchMachineTypes(location)
		if err != nil {
			if isNonQuotaHTTP403Error(err) {
				klog.Warningf("Skipping forbidden zone %q while refreshing machine types cache: %v", location, err)
				if firstForbiddenErr == nil {
					firstForbiddenErr = err
				}
				continue
			}
			return err
		}
		succeededZones++
		for _, machineType := range machineTypes {
			gceMt, err := gce.NewMachineTypeFromAPI(machineType.Name, machineType)
			if err != nil {
				klog.Errorf("Failed to parse machine type information for %v/%v", location, machineType.Name)
				continue
			}
			machinesCache[gce.MachineTypeKey{Zone: location, MachineTypeName: machineType.Name}] = gceMt
		}
	}
	if len(locations) > 0 && succeededZones == 0 && firstForbiddenErr != nil {
		return firstForbiddenErr
	}
	m.cache.SetMachines(machinesCache)
	nextRefresh := time.Now()
	m.machinesCacheLastRefresh = nextRefresh
	klog.V(2).Infof("Refreshed machine types, next refresh after %v", nextRefresh)
	return nil
}

// IsNodeAutoprovisioningEnabled returns true if NAP is enabled.
func (m *gkeManagerImpl) IsNodeAutoprovisioningEnabled() bool {
	return m.autoprovisioningEligibility.IsNodeAutoprovisioningEnabled()
}

// AreClusterLimitsEnabled returns true if NAP cluster limits are enabled.
func (m *gkeManagerImpl) AreClusterLimitsEnabled() bool {
	return m.autoprovisioningEligibility.AreClusterLimitsEnabled()
}

// UseAutoprovisioningFeaturesForPodRequirements checks if pod should trigger autoprovisioning features.
func (m *gkeManagerImpl) UseAutoprovisioningFeaturesForPodRequirements(req *podrequirements.Requirements) bool {
	return m.autoprovisioningEligibility.UseAutoprovisioningFeaturesForPodRequirements(req)
}

// UseAutoprovisioningFeaturesForNodeGroup check if node group should trigger autoprovisioning features.
func (m *gkeManagerImpl) UseAutoprovisioningFeaturesForNodeGroup(nodeGroup cloudprovider.NodeGroup) bool {
	return m.autoprovisioningEligibility.UseAutoprovisioningFeaturesForNodeGroup(nodeGroup)
}

// GetMigSize gets MIG size.
func (m *gkeManagerImpl) GetMigSize(mig gce.Mig) (int64, error) {
	if !mig.Exist(context.TODO()) {
		return 0, nil
	}
	return m.migInfoProvider.GetMigTargetSize(context.TODO(), mig.GceRef())
}

// SetMigSize sets MIG size.
func (m *gkeManagerImpl) SetMigSize(mig gce.Mig, size int64) error {
	klog.V(0).Infof("Setting mig with id=%s size to %d", mig.Id(), size)
	m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
	err := m.gceService.ResizeMig(context.TODO(), mig.GceRef(), size)
	if err != nil {
		// Invalidate again on error to clear any target size cached while
		// ResizeMig was in flight.
		m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
		return err
	}
	m.cache.SetMigTargetSize(mig.GceRef(), size)
	return nil
}

// IsMigStable returns whether the MIG is stable.
func (m *gkeManagerImpl) IsMigStable(mig gce.Mig) (bool, error) {
	return m.migInfoProvider.GetMigIsStable(context.TODO(), mig.GceRef())
}

func (m *gkeManagerImpl) CreateInstances(mig gce.Mig, delta int64) ([]cloudprovider.Instance, error) {
	var rec *ScaleUpRecommendation
	if popped, ok := m.PopRecommendation(mig.Id()); ok {
		rec = &popped
	}
	return m.createInstances(mig, delta, rec)
}

func (m *gkeManagerImpl) CreateInstancesWithRecommendation(mig gce.Mig, delta int64, rec ScaleUpRecommendation) ([]cloudprovider.Instance, error) {
	return m.createInstances(mig, delta, &rec)
}

func (m *gkeManagerImpl) createInstances(mig gce.Mig, delta int64, rec *ScaleUpRecommendation) ([]cloudprovider.Instance, error) {
	klog.V(0).Infof("Adding %d new instances to mig %v.", delta, mig.Id())
	instances, err := m.GetMigNodes(mig)
	if err != nil {
		return nil, fmt.Errorf("could not get mig instances: %v", err)
	}
	existingIds := make([]string, 0, len(instances))
	for _, ins := range instances {
		existingIds = append(existingIds, ins.Id)
	}
	basename, err := m.migInfoProvider.GetMigBasename(context.TODO(), mig.GceRef())
	if err != nil {
		return nil, fmt.Errorf("can't create instances in %s: failed to fetch basename: %v", mig.GceRef(), err)
	}
	m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
	totalReqs := int((delta + createInstancesRequestLimit - 1) / createInstancesRequestLimit)
	remaining := delta

	var recommendationString string
	var recommendationSource internalmetrics.DemandFungibilitySource
	if experiments.IsDemandFungibilityImpactTrackingEnabled(m.ExperimentsManager()) {
		if rec != nil && rec.RecommendationId != "" {
			recommendationString = fmt.Sprintf("1/%s//%s", rec.RecommendationId, rec.SpecKey)
			recommendationSource = rec.Source
		}
	}

	defer m.cache.InvalidateMigInstances(context.TODO(), mig.GceRef())

	var createdInstances []cloudprovider.Instance
	for i := range totalReqs {
		increment := min(remaining, createInstancesRequestLimit)
		if totalReqs > 1 {
			klog.Infof("Sending chunked GCE createInstances request. Request: %d/%d RequestSize: %v/%v MIG: %v", i+1, totalReqs, increment, delta, mig.Id())
		}
		var newIds []string
		if recommendationString != "" {
			newIds, err = m.gceService.CreateInstancesWithRecommendation(mig.GceRef(), basename, increment, existingIds, recommendationString)
			if err == nil && recommendationSource != "" {
				internalmetrics.Metrics.RegisterDemandFungibilityInjected(recommendationSource)
			}
		} else {
			newIds, err = m.gceService.CreateInstances(context.TODO(), mig.GceRef(), basename, increment, existingIds)
		}
		if err != nil {
			return nil, err
		}
		for _, id := range newIds {
			createdInstances = append(createdInstances, cloudprovider.Instance{
				Id: id,
				Status: &cloudprovider.InstanceStatus{
					State: cloudprovider.InstanceCreating,
				},
			})
		}
		remaining -= increment
		existingIds = append(existingIds, newIds...)
	}
	return createdInstances, nil
}

// CreateFlexResizeRequests handles DWS Flex scale up by creating Resize Requests requesting single VMs
func (m *gkeManagerImpl) CreateFlexResizeRequests(mig gce.Mig, delta int64) error {
	ctx := context.Background()
	m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())

	gkeMig, ok := mig.(*GkeMig)
	if !ok {
		return fmt.Errorf(`unexpected NodeGroup type: want "*gke.GkeMig", got %q`, reflect.TypeOf(mig))
	}

	// Looping over a very big delta could take too long and invalidate the timestamp for liveness probes, so we split it into batches
	batchSize := min(delta, maxFlexStartRRBatchSize)
	if delta > maxFlexStartRRBatchSize {
		klog.V(2).Infof("Creating only %d out of %d Flex Resize Requests in this CA loop due to scalability limitations", batchSize, delta)
		// Register the remainder as failed-to-create so error_reporter.go will correct it by: RegisterScaleUp(-remainder)
		m.flexResizeRequestService.RegisterFailedResizeRequestsCreation(mig.GceRef(), fragmentedResizeRequestWarning(delta, batchSize), int(delta-maxFlexStartRRBatchSize))
	}

	rrNamePrefix := resizerequestclient.NewFlexStartNonQueuedScaleUpId()
	klog.V(0).Infof("Adding %d new instances via Resize Requests to mig %v, DWS flex scale up ID: %q", batchSize, mig.Id(), rrNamePrefix)

	for instanceIndex := range batchSize {
		resizeRequestName := resizerequestclient.FlexStartNonQueuedResizeRequestName(rrNamePrefix, int(instanceIndex))
		klog.V(2).Infof("Creating Flex Resize Request %q for %v-th new instance in mig %v.", resizeRequestName, instanceIndex, mig.Id())

		duration, err := queuedwrapper.MaxRunDurationFromStringOrDefaultWithWarning(gkeMig.spec.MaxRunDurationInSeconds)
		if err != nil {
			return fmt.Errorf("got error while parsing MaxRunDuration GkeMig %+v field, value: %q, error: %v", mig.GceRef(), gkeMig.spec.MaxRunDurationInSeconds, err)
		}
		createRequest := resizerequestclient.ResizeRequestCreateRequest{
			Name:                 resizeRequestName,
			ResizeBy:             1,
			RequestedRunDuration: duration,
		}

		err = m.flexResizeRequestService.CreateResizeRequest(ctx, mig.GceRef(), createRequest)
		if err != nil {
			klog.Errorf("Create Flex Resize Request failed: %v", err)

			// We didn't create any ResizeRequests successfully yet, so fail the scale up
			if instanceIndex == 0 {
				return err
			}

			// Some of the Resize Requests already got created successfully, so
			// we will return without error as if the scale up succeeded fully, but we'll save:
			// * how many RRs (VMs) didn't get created
			// * what was the error
			// so that on the next MIG Refresh in error_reporter.go we will correct the number by: RegisterScaleUp(-failedRRs)
			klog.Warningf("Failed creating the %d-th Resize Request %q with error: %v; Scale up will proceed as successful and the number of requested nodes (%d) will be corrected by %d on a failed scale up registration later on", instanceIndex, resizeRequestName, err, delta, delta-instanceIndex)
			m.flexResizeRequestService.RegisterFailedResizeRequestsCreation(mig.GceRef(), err, int(batchSize-instanceIndex))
			break
		}
	}
	return nil
}

// QueuedProvisioningNodeHasScaleDownImmunity returns true if the provided QueuedProvisioning node still shouldn't get scaled down,
// i.e. additionalImmunity hasn't ran out yet.
func (m *gkeManagerImpl) QueuedProvisioningNodeHasScaleDownImmunity(node *apiv1.Node, migSpec *reconciler.QueuedProvisioningMigSpec, now time.Time) bool {
	if m.provisioningRequestManager == nil {
		return false
	}
	return m.provisioningRequestManager.QueuedProvisioningNodeHasScaleDownImmunity(node, migSpec, now)
}

// CreateQueuedInstances queues creation of VMs
func (m *gkeManagerImpl) CreateQueuedInstances(pr prpods.ProvReqID, mig *GkeMig, delta int64, shouldUpdateProvReqDetails manager.ShouldUpdateProvReqDetails) error {
	if m.provisioningRequestManager == nil {
		return fmt.Errorf("cannot queue instances for mig %v: ProvisioningRequests are disabled", mig.Id())
	}
	spec := &manager.ProvisioningRequestDetailsSpec{
		ProjectID:          mig.GceRef().Project,
		ProvReqNamespace:   pr.Namespace,
		ProvReqName:        pr.Name,
		Zone:               mig.GceRef().Zone,
		Delta:              delta,
		MigName:            mig.GceRef().Name,
		MigAutoProvisioned: mig.Autoprovisioned(context.TODO()),
		NodePoolName:       mig.NodePoolName(),
		AcceleratorType:    mig.Accelerators(),

		ProvisioningMode: queuedwrapper.ProvisioningModeResizeRequest,
	}

	bulkProvisioning := mig.UsesBulkProvisioning()
	if bulkProvisioning {
		spec.ProvisioningMode = queuedwrapper.ProvisioningModeBulkMig
	}

	klog.V(0).Infof("Queueing for %d new instances in mig %v nodepool %q with accelerator type %q. Bulk provisioning: %v", delta, mig.Id(), spec.NodePoolName, spec.AcceleratorType, bulkProvisioning)

	if bulkProvisioning {
		err := m.provisioningRequestManager.CreateQueuedBulkInstances(mig, spec)
		if err == nil {
			m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
		}
		return err
	}
	err := m.provisioningRequestManager.CreateResizeRequest(spec, shouldUpdateProvReqDetails)
	if err == nil {
		m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
	}
	return err
}

// CreateResizeRequest creates a RR with the Resize Request API using client specified by mode.
func (m *gkeManagerImpl) CreateResizeRequest(mig gce.Mig, delta int64) error {
	gkeMig, ok := mig.(*GkeMig)
	if !ok {
		return fmt.Errorf(`unexpected NodeGroup type: want "*gke.GkeMig", got %q`, reflect.TypeOf(mig))
	}

	mode := resizerequestclient.ResizeRequestModeAtomic
	service := m.atomicResizeRequestService
	if gkeMig.FlexStartNonQueued() {
		mode = resizerequestclient.ResizeRequestModeFlex
		service = m.flexResizeRequestService
	}

	klog.V(0).Infof("Creating %v Resize Request for %d new instances in mig %v.", mode, delta, mig.GceRef())
	ctx := context.Background()

	rrCreateReq, err := createRequest(gkeMig, mode, delta)
	if err != nil {
		return err
	}

	err = service.CreateResizeRequest(ctx, mig.GceRef(), rrCreateReq)
	if err != nil {
		klog.Errorf("Create %v Resize Request failed: %v", mode, err)
		return err
	}
	m.cache.InvalidateMigTargetSize(context.TODO(), mig.GceRef())
	return nil
}

func createRequest(mig *GkeMig, mode resizerequestclient.ResizeRequestMode, delta int64) (resizerequestclient.ResizeRequestCreateRequest, error) {
	switch mode {
	case resizerequestclient.ResizeRequestModeAtomic:
		return resizerequestclient.ResizeRequestCreateRequest{
			Name:     resizerequestclient.AtomicResizeRequestName(),
			ResizeBy: delta,
		}, nil
	case resizerequestclient.ResizeRequestModeFlex:
		duration, err := queuedwrapper.MaxRunDurationFromStringOrDefaultWithWarning(mig.spec.MaxRunDurationInSeconds)
		if err != nil {
			return resizerequestclient.ResizeRequestCreateRequest{}, fmt.Errorf("got error while parsing MaxRunDuration GkeMig %v field, value: %q, error: %v", mig.GceRef(), mig.spec.MaxRunDurationInSeconds, err)
		}
		return resizerequestclient.ResizeRequestCreateRequest{
			Name:                 resizerequestclient.FlexStartNonQueuedResizeRequestName(resizerequestclient.NewFlexStartNonQueuedScaleUpId(), 0),
			ResizeBy:             delta,
			RequestedRunDuration: duration,
		}, nil
	default:
		return resizerequestclient.ResizeRequestCreateRequest{}, fmt.Errorf("Create Resize Request: Unsupported Resize Request mode %q invoked for MIG %v", mode, mig.GceRef())
	}
}

// AdvanceResizeRequestCleanUp deletes the specified resize request.
func (m *gkeManagerImpl) AdvanceResizeRequestCleanUp(resizeRequest resizerequestclient.ResizeRequestStatus) error {
	if m.cache.FlexStartNonQueued(gce.GceRef{Zone: resizeRequest.Zone, Name: resizeRequest.MigName, Project: resizeRequest.ProjectID}) {
		return m.flexResizeRequestService.AdvanceResizeRequestCleanUp(context.Background(), resizeRequest)
	}
	return m.atomicResizeRequestService.AdvanceResizeRequestCleanUp(context.Background(), resizeRequest)
}

// ResetFailedResizeRequestsCreation returns map of failed Resize Creation errors and number of not created Resize Requests and clears the map
func (m *gkeManagerImpl) ResetFailedResizeRequestsCreation(migRef gce.GceRef) map[error]int {
	return m.flexResizeRequestService.ResetFailedResizeRequestsCreation(migRef)
}

// ReportState returns the report state of the particular Resize Request
func (m *gkeManagerImpl) ReportState(resizeRequest resizerequestclient.ResizeRequestStatus) resizerequestclient.ResizeRequestReportState {
	return m.flexResizeRequestService.ReportState(resizeRequest)
}

// SetReportState sets the report state of the particular Resize Request
func (m *gkeManagerImpl) SetReportState(resizeRequest resizerequestclient.ResizeRequestStatus, state resizerequestclient.ResizeRequestReportState) {
	m.flexResizeRequestService.SetReportState(resizeRequest, state)
}

// IsResizeRequestErrorHandlingEnabled returns if the resize request errors should be handled.
func (m *gkeManagerImpl) IsResizeRequestErrorHandlingEnabled() bool {
	return m.managerOptions.ResizeRequestErrorHandlingEnabled
}

// DeleteInstances deletes the given instances. All instances must be controlled by the same MIG.
func (m *gkeManagerImpl) DeleteInstances(instances []gce.GceRef) error {
	if len(instances) == 0 {
		return nil
	}
	commonMig, found, err := m.GetMigForInstance(instances[0])
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("instance %v does not belong to any known MIG", instances[0])
	}
	for _, instance := range instances {
		mig, found, err := m.GetMigForInstance(instance)
		if err != nil {
			return err
		}
		if !found || mig != commonMig {
			return fmt.Errorf("cannot delete instances which don't belong to the same MIG")
		}
	}
	if gkeMig, ok := commonMig.(*GkeMig); ok && gkeMig.ResizeAtomically() {
		// If we got here, it means the MIG is going to atomically
		// scale down to 0 nodes. DeleteInstances call will not work in
		// this scenario, but since it is an atomic removal of all VMs
		// in the MIG, we can just set the target size to 0 instead.
		return m.SetMigSize(commonMig, 0)
	}
	m.cache.InvalidateMigTargetSize(context.TODO(), commonMig.GceRef())
	// Invalidate again after DeleteInstances returns to clear any pre-deletion
	// target size cached while the GCE operation was in flight.
	defer m.cache.InvalidateMigTargetSize(context.TODO(), commonMig.GceRef())
	return m.gceService.DeleteInstances(context.TODO(), commonMig.GceRef(), instances)
}

func (m *gkeManagerImpl) GetGkeMigs() []*GkeMig {
	return m.migLister.GetGkeMigs()
}

func (m *gkeManagerImpl) GetBlockedGkeMigs(reasons ...IrretrievableMigBlockReason) []*GkeMig {
	return m.migLister.GetBlockedGkeMigs(reasons...)
}

func (m *gkeManagerImpl) GetAllNodePoolNames() sets.Set[string] {
	return m.cache.GetAllNodePoolNames()
}

// GetMigForInstance returns MIG to which the given instance belongs.
func (m *gkeManagerImpl) GetMigForInstance(instance gce.GceRef) (gce.Mig, bool, error) {
	// The OSS MigInfoProvider reports "not found" as (nil, nil); translate it
	// into an explicit found flag at this boundary.
	mig, err := m.migInfoProvider.GetMigForInstance(context.TODO(), instance)
	if err != nil {
		return nil, false, err
	}
	if mig == nil {
		return nil, false, nil
	}
	return mig, true, nil
}

// IsMigBlocked returns whether the given MIG is currently marked as blocked.
func (m *gkeManagerImpl) IsMigBlocked(migRef gce.GceRef) bool {
	return m.cache.IsMigBlocked(migRef)
}

// GetMigNodes returns instances that belong to a MIG.
func (m *gkeManagerImpl) GetMigNodes(mig gce.Mig) ([]gce.GceInstance, error) {
	return m.migInfoProvider.GetMigInstances(context.TODO(), mig.GceRef())
}

// GetLocation returns cluster's location.
func (m *gkeManagerImpl) GetLocation() string {
	return m.location
}

// GetProjectId returns id of GCE project to which the cluster belongs.
func (m *gkeManagerImpl) GetProjectId() string {
	return m.projectId
}

// GetReleaseChannel returns release channel of the cluster.
func (m *gkeManagerImpl) GetReleaseChannel() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.releaseChannel
}

// GetClusterName returns the name of GKE cluster.
func (m *gkeManagerImpl) GetClusterName() string {
	return m.clusterName
}

// GetClusterVersion returns the version of GKE cluster.
func (m *gkeManagerImpl) GetClusterVersion() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.clusterVersion
}

// GetTargetNodeVersion returns the cluster-level default node version for new
// node pools, or an empty string if unset or disabled by
// ClusterTargetNodeVersion::Enable.
func (m *gkeManagerImpl) GetTargetNodeVersion() string {
	if v := m.targetNodeVersion.Load(); v != nil {
		return *v
	}
	return ""
}

// GetEmulatedClusterVersion returns the "<major>.<minor>" version emulated by the control plane during
// phase 1 of a rollback-safe upgrade, or an empty string if the control plane doesn't emulate a version.
func (m *gkeManagerImpl) GetEmulatedClusterVersion() string {
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	return m.emulatedClusterVersion
}

// GetDowngradableVersion returns the version GKE assigns to new node pools created without an explicit
// version during phase 1 of a rollback-safe upgrade, or an empty string otherwise.
func (m *gkeManagerImpl) GetDowngradableVersion() string {
	if v := m.downgradableVersion.Load(); v != nil {
		return *v
	}
	return ""
}

// GetClusterNetwork returns the GCE Network resource of the cluster's VPC
// This function will call Network GCE API once per gkeManager instance lifecycle,
// then retrieve the cached result on each following call.
func (m *gkeManagerImpl) GetClusterNetwork() (*gce_api.Network, error) {
	m.configMu.RLock()
	networkPath := m.networkPath
	network := m.network
	m.configMu.RUnlock()
	// Make sure networkPath is defined to avoid a race condition when GetClusterNetwork
	// is called before refreshGkeResources() defines cluster resources.
	if networkPath == "" {
		return nil, fmt.Errorf("networkPath is not defined")
	}
	projectId, networkName := parseNetworkPath(networkPath)
	if projectId == "" || networkName == "" {
		return nil, fmt.Errorf("invalid network string: must have format projects/{PROJECT_ID}/global/networks/{NETWORK_NAME} but got %s", networkPath)
	}

	if network != nil {
		return network, nil
	}

	// Only fetch the network resource if it is currently undefined, without
	// holding configMu across the GCE API call.
	network, err := m.gceService.FetchNetwork(projectId, networkName)
	if err != nil {
		return nil, err
	}
	m.configMu.Lock()
	if m.network == nil {
		m.network = network
	}
	network = m.network
	m.configMu.Unlock()
	return network, nil
}

func parseNetworkPath(networkPath string) (string, string) {
	// networkPath must be in the following format: projects/{PROJECT_ID}/global/networks/{NETWORK_NAME}
	parts := strings.Split(networkPath, "/")
	if len(parts) != 5 {
		return "", ""
	}
	projectId := parts[1]
	networkName := parts[4]
	return projectId, networkName
}

// RecommendLocations returns recommendation made by recommendLocations API.
func (m *gkeManagerImpl) RecommendLocations(ctx context.Context, region string, request gceclient.RecommendLocationsRequest) (*gceclient.RecommendLocationsResponse, error) {
	return m.recommendLocationsService.RecommendLocations(ctx, region, request)
}

func (m *gkeManagerImpl) FetchCapacityGuidance(ctx context.Context, flexibilityScopeKey string, instanceConfigs map[string]*api.InstanceConfig) (map[string]*api.InstanceAvailability, error) {
	return m.flexAdvisorService.FetchCapacityGuidance(ctx, flexibilityScopeKey, instanceConfigs)
}

func (m *gkeManagerImpl) SendCapacityDecision(ctx context.Context, decision api.ProvisioningDecisionNotification) error {
	return m.flexAdvisorService.SendCapacityDecision(ctx, decision)
}

// GetZonesInRegion returns all zones within a given region.
func (m *gkeManagerImpl) GetZonesInRegion(region string) ([]string, error) {
	return zonesInRegion(m.cache, m.gceService, region)
}

// GetStandardZonesInRegion returns all standard zones within a given region.
func (m *gkeManagerImpl) GetStandardZonesInRegion(region string) ([]string, error) {
	zones, found := m.cache.GetStandardZonesInRegion(region)
	if found {
		return zones, nil
	}

	zones, err := m.gceService.FetchStandardZones(region)
	if err != nil {
		return nil, err
	}

	m.cache.SetStandardZonesInRegion(region, zones)
	return zones, nil
}

// GetAIZonesInRegion returns all AI zones within a given region.
func (m *gkeManagerImpl) GetAIZonesInRegion(region string) ([]string, error) {
	aiZones, found := m.cache.GetAIZonesInRegion(region)
	if found {
		return aiZones, nil
	}

	aiZones, err := m.gceService.FetchAIZones(region)
	if err != nil {
		return nil, err
	}

	m.cache.SetAIZonesInRegion(region, aiZones)
	return aiZones, nil
}

func (m *gkeManagerImpl) GetFutureReservationsInProject(projectID string) ([]*gceclient.GceFutureReservation, error) {
	return m.gceService.FetchFutureReservationsInProject(projectID)
}

// GetReservationBlocksInReservation returns the reservation blocks for a particular reservation, in specfied project and zone.
func (m *gkeManagerImpl) GetReservationBlocksInReservation(reservationRef gceclient.ReservationRef) ([]*gceclient.GceReservationBlock, error) {
	return m.gceService.FetchReservationBlocksInReservation(reservationRef)
}

func (m *gkeManagerImpl) GetReservationSubBlocksInReservationBlock(reservationRef gceclient.ReservationRef) ([]*gceclient.GceReservationSubBlock, error) {
	return m.gceService.FetchReservationSubBlocksInReservationBlock(reservationRef)
}

// GetResourcePolicies returns the resource policies in the provided project and region.
func (m *gkeManagerImpl) GetResourcePolicies(projectId, region string) ([]*gceclient.GceResourcePolicy, error) {
	return m.gceService.FetchResourcePolicies(projectId, region)
}

// SetResourcePolicyPuller sets the puller backing GetPulledResourcePolicy.
func (m *gkeManagerImpl) SetResourcePolicyPuller(puller placement.ResourcePolicyPuller) {
	m.resourcePolicyPuller = puller
}

// GetPulledResourcePolicy returns the resource policy with the given name from the
// ResourcePolicyPuller cache. The puller only pulls the cluster project, so policies from other
// projects are never returned.
func (m *gkeManagerImpl) GetPulledResourcePolicy(projectId, name string) *gceclient.GceResourcePolicy {
	if m.resourcePolicyPuller == nil || name == "" || projectId != m.projectId {
		return nil
	}
	return m.resourcePolicyPuller.GetResourcePolicy(name)
}

// GetMigInstanceTemplate returns instance template for a given mig.
func (m *gkeManagerImpl) GetMigInstanceTemplate(mig *GkeMig) (*gce_api.InstanceTemplate, error) {
	return m.migInfoProvider.GetMigInstanceTemplate(context.TODO(), mig.GceRef())
}

// GetMigKubeEnv returns kube-env for a given mig.
func (m *gkeManagerImpl) GetMigKubeEnv(mig *GkeMig) (gce.KubeEnv, error) {
	return m.migInfoProvider.GetMigKubeEnv(context.TODO(), mig.GceRef())
}

// RefreshForce triggers complete refresh of cluster cached resources.
func (m *gkeManagerImpl) RefreshForce() error {
	return m.refresh(true)
}

// Refresh triggers refresh of cluster cached resources if they are stale.
func (m *gkeManagerImpl) Refresh() error {
	return m.refresh(false)
}

// refresh invalidates cache and refreshes GKE and GCE resources.
func (m *gkeManagerImpl) refresh(force bool) error {
	m.migLister.InvalidateOwnershipCache()
	m.cache.InvalidateAllMigInstances(context.TODO())
	m.refreshShortLivedUpgradeInProgress()
	m.cache.InvalidateAllMigTargetSizes(context.TODO())
	m.cache.InvalidateAllMigIsStable(context.TODO())
	m.cache.InvalidateAllMigBasenames()
	m.cache.InvalidateAllListManagedInstancesResults()
	m.cache.InvalidateAllMigInstanceTemplateNames(context.TODO())
	m.cache.InvalidateMigListingErrors()
	m.InvalidateNodesScaleDownAllowedCache()
	m.cache.InvalidateCapacityCheckWaitTimes()

	// TODO(b/348360895): Cleanup after EK experiment is over.
	m.resizableVmAutoprovisioningProvider.Refresh()

	// TODO(b/377482817): Cleanup after LA experiment is over.
	m.lookaheadBufferStrategyProvider.Refresh()

	m.lookaheadBufferStrategyProvider.SetResizingEnabled(m.resizableVmAutoprovisioningProvider)

	// TODO(b/486148603): Cleanup experiment flag for custom thresholds when the experiment is over
	m.resizableVmCustomThresholdsProvider.RefreshCustomThresholds()

	// TODO(b/573600967): Cleanup experiment flag for the lookahead churn circuit breaker when the experiment is over.
	if m.churnTrackerConfigProvider != nil {
		m.churnTrackerConfigProvider.Refresh()
	}

	m.refreshCSNMetrics()

	if m.surgeUpgradeResourceTracker != nil {
		err := m.surgeUpgradeResourceTracker.Refresh()
		if err != nil {
			return fmt.Errorf("could not refresh surgeUpgradeResourceTracker; %v", err)
		}
	}
	if force || m.lastRefresh.Add(ClusterRefreshInterval).Before(time.Now()) {
		if err := m.forceRefreshResources(); err != nil {
			return err
		}

		// Once GCE MIGs list got updated drop instance templates for no longer tracked instance groups
		m.dropInstanceTemplatesForUnregisteredMigs()
	}
	// ProvisioningRequest Manager depends on MIG status it should be refreshed after the main loop
	if m.provisioningRequestManager != nil {
		rrMigs, bulkMigs := m.queuedProvisioningMigGceRefs()
		if err := m.provisioningRequestManager.Refresh(rrMigs, bulkMigs, time.Now()); err != nil {
			return fmt.Errorf("could not refresh provisioningRequestManager: %w", err)
		}
	}
	return m.initializeOnce()
}

// dropInstanceTemplatesForUnregisteredMigs drops cached instance templates of
// MIGs that are no longer registered, note that templates of temporarily
// blocked MIGs are kept so that we don't refetch them after getting unblocked
func (m *gkeManagerImpl) dropInstanceTemplatesForUnregisteredMigs() {
	m.cache.DropInstanceTemplatesForMissingMigs(context.TODO(), m.cache.GetMigs())
}

func (m *gkeManagerImpl) queuedProvisioningMigGceRefs() (map[gce.GceRef]common.GkeMigWrapper, map[gce.GceRef]common.GkeMigWrapper) {
	gkeMigs := m.GetGkeMigs()
	rrMigs := make(map[gce.GceRef]common.GkeMigWrapper)
	bulkMigs := make(map[gce.GceRef]common.GkeMigWrapper)

	for _, mig := range gkeMigs {
		if !mig.queuedProvisioning {
			continue
		}
		if mig.UsesBulkProvisioning() {
			bulkMigs[mig.gceRef] = mig
		} else {
			rrMigs[mig.gceRef] = mig
		}
	}
	return rrMigs, bulkMigs
}

// forceRefreshResources forcefully refreshes GKE and GCE resources
func (m *gkeManagerImpl) forceRefreshResources() error {
	if err := m.refreshGkeResources(); err != nil {
		klog.Errorf("Failed to refresh GKE cluster resources: %v", err)
		return err
	}
	if err := m.refreshMachinesCacheIfStale(); err != nil {
		klog.Errorf("Failed to fetch machine types: %v", err)
		return err
	}
	m.lastRefresh = time.Now()
	klog.V(2).Infof("Refreshed GCE resources, next refresh after %v", m.lastRefresh.Add(ClusterRefreshInterval))
	return nil
}

// refreshGkeResources refreshes GKE resources only
func (m *gkeManagerImpl) refreshGkeResources() error {
	cluster, err := m.gkeService.GetCluster()
	if err != nil {
		return err
	}
	maxPodsPerNode := gkelabels.DefaultMaxPodsPerNode
	if cluster.DefaultMaxPodsConstraint != nil && !m.managerOptions.AutopilotEnabled {
		maxPodsPerNode = cluster.DefaultMaxPodsConstraint.MaxPodsPerNode
	}
	if changed := m.autoprovisioningEligibility.SetClusterAutoprovisioningEnabled(cluster.NodeAutoprovisioningEnabled); changed {
		klog.Infof("Cluster NAP enabled flag was updated to %v", cluster.NodeAutoprovisioningEnabled)
	}
	m.configMu.Lock()
	m.releaseChannel = cluster.ReleaseChannel
	m.clusterCreateTime = cluster.CreateTime
	m.clusterVersion = cluster.ClusterVersion
	m.emulatedClusterVersion = cluster.EmulatedClusterVersion
	m.downgradableVersion.Store(&cluster.DowngradableVersion)
	m.autoprovisioningNodePoolDefaults = cluster.AutoprovisioningNodePoolDefaults
	m.nodePoolDefaults = cluster.NodePoolDefaults
	m.confidentialNodesEnabled = cluster.ConfidentialNodesEnabled
	m.confidentialInstanceType = cluster.ConfidentialInstanceType
	m.isClusterUsingPSCInfrastructure = cluster.IsClusterUsingPSCInfrastructure
	m.defaultEnablePrivateNodes = cluster.EnablePrivateNodes
	m.dataplaneV2Enabled.Store(cluster.DataplaneV2Enabled)
	m.networkPath = cluster.NetworkPath
	m.subnetworkPath = cluster.SubnetworkPath
	m.subnetwork = cluster.Subnetwork
	m.NewNodePoolDaemonSetConditions = &DaemonSetConditions{
		NetdEnabled:                  cluster.NetdEnabled(),
		NodeLocalDNSEnabled:          cluster.NodeLocalDNSEnabled,
		MetadataServerEnabled:        cluster.MetadataServerEnabled(),
		WorkloadIdentityEnabled:      cluster.WorkloadIdentityEnabled,
		WIImagePullMinVersion:        m.managerOptions.WIImagePullMinVersion,
		DisableWIImagePullForRiptide: m.managerOptions.DisableWIImagePullForRiptide,
		HighThroughputLoggingEnabled: cluster.HighThroughputLoggingEnabled,
		IpMasqAgentEnabled:           m.managerOptions.AutopilotEnabled && cluster.DataplaneV2Enabled,
	}
	m.configMu.Unlock()
	m.defaultMaxPodsPerNode.Store(maxPodsPerNode)
	m.isDefaultCCCEnabled.Store(cluster.DefaultCCCEnabled)

	m.refreshNodePools(cluster.NodePools, cluster.AllNodePoolNames)
	m.refreshResourceLimiter(cluster.ResourceLimiter)
	if m.IsNodeAutoprovisioningEnabled() {
		m.refreshAutoprovisioningLocations(&cluster)
	}

	// emit a metric specifying if AutoprovisioningNodePoolDefaults.MinCpuPlatform is in use
	napDefaultsMinCpuPlatform := m.GetDefaultNodePoolMinCpuPlatform()
	internalmetrics.Metrics.UpdateNapDefaultsMinCpuPlatformEnabled(napDefaultsMinCpuPlatform)
	m.gkeMetrics.UpdateNapEnabled(cluster.NodeAutoprovisioningEnabled)

	if m.optsTracker != nil {
		m.optsTracker.ExperimentsManager().UpdateReleaseChannel(cluster.ReleaseChannel)
		// Storing the cluster state for recomputing options at the end of the autoscaler loop.
		// This is done so that options are consistent during loop execution.
		m.optsTracker.StoreCluster(cluster)
	}
	var targetNodeVersion *string
	if cluster.TargetNodeVersion != "" {
		if em := m.ExperimentsManager(); em == nil || em.EvaluateBoolFlagOrFailsafe(experiments.ClusterTargetNodeVersionEnableFlag, true) {
			targetNodeVersion = &cluster.TargetNodeVersion
		}
	}
	m.targetNodeVersion.Store(targetNodeVersion)

	return nil
}

func (m *gkeManagerImpl) refreshResourceLimiter(resourceLimiter *cloudprovider.ResourceLimiter) {
	if m.AreClusterLimitsEnabled() {
		if resourceLimiter != nil {
			klog.V(2).Infof("Refreshed resource limits: %s", resourceLimiter.String())
			m.cache.SetResourceLimiter(resourceLimiter)
		} else if oldLimits, _ := m.cache.GetResourceLimiter(); oldLimits != nil {
			klog.Errorf("Resource limits should always be defined in NAP mode, but they appear to be empty. Using possibly outdated limits: %v", oldLimits.String())
		} else {
			klog.Errorf("Resource limits should always be defined in NAP mode, but they appear to be empty, and there aren't any previous limits.")
		}
	} else {
		m.cache.SetResourceLimiter(nil)
	}
}

func (m *gkeManagerImpl) refreshAutoprovisioningLocations(cluster *gkeclient.Cluster) {
	var autoprovisioningLocations []string
	if cluster.AutoprovisioningLocations != nil {
		klog.V(2).Infof("Refreshed autoprovisioning locations %v using autoprovisioning locations field", cluster.AutoprovisioningLocations)
		autoprovisioningLocations = cluster.AutoprovisioningLocations
	} else {
		klog.V(2).Infof("Refreshed autoprovisioning locations %v", cluster.Locations)
		autoprovisioningLocations = cluster.Locations
	}
	m.gkeConfigurationCache.setAutoprovisioningLocations(autoprovisioningLocations)
	if m.clusterLocationsObserver != nil {
		if m.resizableVmAutoprovisioningProvider.HasActiveResizableNodes() {
			// Updates locations, closes old streams, and connects new ones.
			m.clusterLocationsObserver.SetLocations(autoprovisioningLocations)
		} else {
			// Closes all UAS recommendation streams.
			m.clusterLocationsObserver.SetLocations(nil)
		}
	}
}

func (m *gkeManagerImpl) refreshShortLivedUpgradeInProgress() {
	loggingQuota := logging.NodeGroupLoggingQuota()
	eg := new(errgroup.Group)
	eg.SetLimit(maxConcurrentRefreshShortLivedUpgrade)

	for _, mig := range m.migLister.GetGkeMigs() {
		if !mig.QueuedProvisioning() && !mig.FlexStartNonQueued() {
			continue
		}
		mig := mig
		eg.Go(func() error {
			mig.shortLivedUpgradeInProgress = false

			migRef := mig.GceRef()
			migInstanceTemplate, err := m.migInfoProvider.GetMigInstanceTemplateName(context.TODO(), migRef)
			if err != nil {
				klog.Errorf("[refreshShortLivedUpgradeInProgress] GetMigInstanceTemplate failed for %v with err=%v", migRef, err)
				return nil
			}

			instances, err := m.migInfoProvider.GetMigInstances(context.TODO(), migRef)
			if err != nil {
				klog.Errorf("[refreshShortLivedUpgradeInProgress] GetMigInstances failed for %v with err=%v", migRef, err)
				return nil
			}
			for _, instance := range instances {
				if instance.InstanceTemplateName != "" && instance.InstanceTemplateName != migInstanceTemplate.Name {
					klogx.V(1).UpTo(loggingQuota).Infof("MIG %v has ShortLived upgrade in progress - MIG has instance template %q, but there's instance with ID %s with different instance template %q", migRef, migInstanceTemplate.Name, instance.Id, instance.InstanceTemplateName)
					mig.shortLivedUpgradeInProgress = true
					break
				}
			}
			return nil
		})
	}
	_ = eg.Wait()
	klogx.V(1).Over(loggingQuota).Infof("There are also %d other MIGs having ShortLived upgrade in progress", -loggingQuota.Left())
}

func (m *gkeManagerImpl) refreshCSNMetrics() {
	if m.optsTracker != nil {
		m.gkeMetrics.UpdateCSNEnabled(m.optsTracker.Options().CSNEnabled)
	}
}

func (m *gkeManagerImpl) RefreshLocalSSDSizes() {
	m.localSSDDiskSizeProvider.UpdateDiskSizes(m.machineConfigProvider.LocalSSDDiskSizes())
}

func (m *gkeManagerImpl) initializeOnce() error {
	multiError := utils.NewMultiErr(len(m.initializationFuncs))
	m.initializationOnce.Do(func() {
		for _, initFunc := range m.initializationFuncs {
			if err := initFunc(); err != nil {
				multiError.Append(err)
			}
		}
	})
	return multiError.ErrorOrNil()
}

// RegisterInitializationFunc registers an initialization func, which would be called once
// after the first successful Refresh of the cluster state.
func (m *gkeManagerImpl) RegisterInitializationFunc(f InitializationFunc) {
	m.initializationFuncs = append(m.initializationFuncs, f)
}

func (m *gkeManagerImpl) GetClusterCreateTime() time.Time {
	m.configMu.RLock()
	createTime := m.clusterCreateTime
	m.configMu.RUnlock()
	if createTime.IsZero() {
		klog.Error("ClusterCreateTime is not set and should be. This could lead to un-intended scale up at cluster creation")
	}
	return createTime
}

// ClusterStarted lets you know if the cluster started
func (m *gkeManagerImpl) ClusterStarted() (bool, error) {
	if m.clusterStarted {
		return m.clusterStarted, nil
	}
	cluster, err := m.gkeService.GetCluster()
	if err != nil {
		return false, err
	}
	if cluster.Status != "PROVISIONING" && cluster.Status != "STATUS_UNSPECIFIED" {
		m.clusterStarted = true
	}
	return m.clusterStarted, nil
}

// GetResourceLimiter returns resource limiter from cache.
func (m *gkeManagerImpl) GetResourceLimiter(n NodeGroupFromNode) (*cloudprovider.ResourceLimiter, error) {
	resourceLimiter, err := m.cache.GetResourceLimiter()
	if err != nil {
		klog.Errorf("error getting resourceLimiter; %v", err)
		return nil, err
	}
	if m.surgeUpgradeResourceTracker == nil {
		return resourceLimiter, nil
	}
	resourcesConsumedInSurgeUpgrade, err := m.surgeUpgradeResourceTracker.GetSurgeResources(n)
	if err != nil {
		klog.Errorf("error calculating resources consumed during surge upgrade; %v", err)
		return nil, err
	}
	return gkeutil.RightShiftTransformResourceLimiter(resourceLimiter, resourcesConsumedInSurgeUpgrade), nil
}

// GetAutoprovisioningDefaultFamily returns the default machine family used for autoprovisioned node pools.
func (m *gkeManagerImpl) GetAutoprovisioningDefaultFamily() machinetypes.MachineFamily {
	return m.napDefaultMachineTypeFamily
}

// GetGeneralPurposeMachineFamilies returns the list of machine families enabled for general purpose workloads.
func (m *gkeManagerImpl) GetGeneralPurposeMachineFamilies() []string {
	return m.generalPurposeMachineFamilies
}

// Return information about EK launch phase and source and if it is disabled by Cluster Proto

// ResizeRequests returns all Resize Requests for a given node group.
func (m *gkeManagerImpl) ResizeRequests(mig *GkeMig) ([]resizerequestclient.ResizeRequestStatus, error) {
	switch {
	case mig.QueuedProvisioning():
		if m.provisioningRequestManager == nil {
			return nil, nil
		}
		return m.provisioningRequestManager.ResizeRequests(mig.GceRef())
	case mig.FlexStartNonQueued():
		return m.flexResizeRequestService.ResizeRequests(context.Background(), mig.GceRef())
	default:
		return m.atomicResizeRequestService.ResizeRequests(context.Background(), mig.GceRef())
	}
}

func (m *gkeManagerImpl) IsDefaultCCCEnabled() bool {
	return m.isDefaultCCCEnabled.Load()
}

func cacheTTLForMig(mig *GkeMig) time.Duration {
	if multinetworkingConfiguredForMig(mig) {
		// Cache node templates for Migs with multi-networking configured
		// for a short period of time only, as such node templates have dynamic properties.
		return nodetemplate.ShortTTL
	}
	return nodetemplate.LongTTL
}

func (m *gkeManagerImpl) prepareNodeBeforeAddingToCache(node *apiv1.Node) {
	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	gkelabels.UpdateDeprecatedLabels(node.Labels)
}

func (m *gkeManagerImpl) fetchExistingMigTemplateNode(mig *GkeMig) (*apiv1.Node, error) {
	template, err := m.GetMigInstanceTemplate(mig)
	if err != nil {
		return nil, err
	}

	cacheKey := nodetemplate.BuildKeyForCA(template.Id)
	if node, exists := m.cache.nodeTemplateCache.Get(cacheKey); exists {
		klog.V(5).Infof("Node template cache hit for MIG: %s, template: %v", mig.Id(), template.Id)
		return node, nil
	}

	node, err := m.nodeTemplateFromInstanceTemplate(mig, template)
	if err != nil {
		return nil, err
	}

	m.prepareNodeBeforeAddingToCache(node)

	m.cache.nodeTemplateCache.Add(cacheKey, node, cacheTTLForMig(mig))

	return node, nil
}

func (m *gkeManagerImpl) fetchAutoprovisionedMigTemplateNode(mig *GkeMig) (*apiv1.Node, error) {
	cacheKey := ""
	// Read the template inputs that refreshGkeResources can change concurrently once, and use the
	// same values for the cache key and the template, so they cannot disagree.
	gcfsEnabled := m.IsGCFSEnabled()
	migVersion := mig.Version()

	if migVersion != "" {
		cacheKey = nodetemplate.BuildKeyForNAP(mig.Spec(), string(m.GetOsDistributionForNap(mig)), migVersion, mig.gceRef.Zone, gcfsEnabled)
		if node, exists := m.cache.nodeTemplateCache.Get(cacheKey); exists {
			klog.V(5).Infof("Node template cache hit for autoprovisioned MIG: %s", mig.Id())
			return node, nil
		}
	} else {
		klog.Warning("Unable to determine cluster version, instance templates are not cached")
	}

	node, err := m.nodeTemplateFromMigSpec(mig, migVersion, gcfsEnabled)
	if err != nil {
		return nil, err
	}

	m.prepareNodeBeforeAddingToCache(node)

	if cacheKey != "" {
		m.cache.nodeTemplateCache.Add(cacheKey, node, cacheTTLForMig(mig))
	}

	return node, nil
}

// GetMigTemplateNodeInfo constructs a NodeInfo with static Pods (DS Pods are not included):
// - from GCE instance template of the given MIG, if the MIG already exists,
// - from MIG spec, if it doesn't exist, but may be autoprovisioned.
// WARNING: Returned NodeInfo can be shared among multiple goroutines and shouldn't be modified.
// Concurrent modification can lead to data races and panics.
func (m *gkeManagerImpl) GetMigTemplateNodeInfo(mig *GkeMig) (*framework.NodeInfo, error) {
	var node *apiv1.Node
	var err error
	if mig.Exist(context.TODO()) {
		node, err = m.fetchExistingMigTemplateNode(mig)
	} else if mig.Autoprovisioned(context.TODO()) {
		node, err = m.fetchAutoprovisionedMigTemplateNode(mig)
	} else {
		return nil, fmt.Errorf("unable to get node info for %s", mig.GceRef().String())
	}
	if err != nil {
		return nil, err
	}

	resourceSlices, err := m.draResourcePredictor.ResourceSlicesForNode(mig.spec, node)
	if err != nil {
		return nil, err
	}

	nodeInfo := framework.NewNodeInfo(node, resourceSlices)
	if !m.IsDataplaneV2Enabled() {
		nodeInfo.AddPod(framework.NewPodInfo(cloudprovider.BuildKubeProxy(mig.Id()), nil))
	}

	return nodeInfo, nil
}

func (m *gkeManagerImpl) nodeTemplateFromInstanceTemplate(mig *GkeMig, template *gce_api.InstanceTemplate) (*apiv1.Node, error) {
	kubeEnv, err := m.GetMigKubeEnv(mig)
	if err != nil {
		return nil, err
	}

	gceMachineType, err := m.migInfoProvider.GetMigMachineType(context.TODO(), mig.GceRef())
	if err != nil {
		return nil, err
	}
	gkeMachineType, err := m.machineConfigProvider.ToMachineType(template.Properties.MachineType)
	if err != nil {
		klog.Errorf("couldn't convert template machine type %s to GKE machine type, falling back to gceMachineType.Name %s", template.Properties.MachineType, gceMachineType.Name)
		gkeMachineType, err = m.machineConfigProvider.ToMachineType(gceMachineType.Name)
		if err != nil {
			klog.Errorf("couldn't convert GCE machine type %s to GKE machine type, falling back to UnknownMachineType placeholder", gceMachineType.Name)
			gkeMachineType = machinetypes.UnknownMachineType
		}
	}
	threadsPerCore := gkeMachineType.GetThreadsPerCore()
	if template.Properties.AdvancedMachineFeatures != nil && template.Properties.AdvancedMachineFeatures.ThreadsPerCore > 0 {
		threadsPerCore = template.Properties.AdvancedMachineFeatures.ThreadsPerCore
	}
	cpu, err := getMachineTypeCpu(gkeMachineType, gceMachineType, threadsPerCore)
	if err != nil {
		return nil, err
	}
	pods := getMaxPodsForNodeForTemplate(mig, m.managerOptions.AutopilotEnabled, m.managerOptions.AutopilotHigherMaxPodsPerNode, gceMachineType.CPU)
	gceMigOsInfo, err := m.templates.MigOsInfo(context.TODO(), mig.Id(), kubeEnv)
	if err != nil {
		return nil, err
	}
	gkeMigOsInfo := NewGkeMigOsInfo(gceMigOsInfo, mig.Version(), mig.IsConfidentialNode())
	node, err := m.templates.BuildNodeFromTemplate(context.TODO(), mig, gkeMigOsInfo, template, kubeEnv, cpu, gceMachineType.Memory, pods, m.reserved, m.localSSDDiskSizeProvider)
	if err != nil {
		return node, err
	}

	if !dynamicresources.GpuDraDriverEnabled(node) {
		node, err = m.addGpuPartitioningCapacity(node)
		if err != nil {
			return node, err
		}
	} else {
		// GPU capacity and allocatable are injected by BuildNodeFromTemplate
		// while in case of DRA driver enablement - those values are supposed
		// to be missing. Per driver enablement of DRA is GKE-specific
		// mechanism which can't be easily open-sourced at the moment.
		//
		// Context: go/dra-enablement-on-gke
		clearGpuCapacityInplace(node)
	}

	if !dynamicresources.TpuDraDriverEnabled(node) {
		node, err = m.addTpuCapacity(node, gceMachineType.Name)
		if err != nil {
			return node, err
		}
	}

	node, err = addPodBucketingCapacity(node)
	if err != nil {
		return node, err
	}

	node = addHugepagesCapacity(node, mig)

	if err := m.addSupportedDiskTypeLabelsToNode(node, mig); err != nil {
		return node, err
	}

	// Add an annotation to easily distinguish nodeInfos generated from real nodes from the ones generated from templates.
	addAnnotation(node, gkelabels.NodeGeneratedFromTemplateAnnotation, "true")

	if m.managerOptions.MultiNetworkSupportEnabled && m.matcher != nil {
		node, err = addMultiNetworkCapacity(node, mig, m.matcher)
		if err != nil {
			return node, err
		}
	}

	return node, nil
}

func (m *gkeManagerImpl) nodeTemplateFromMigSpec(mig *GkeMig, nodeVersion string, gcfsEnabled bool) (*apiv1.Node, error) {
	machineTypeStr := mig.Spec().MachineType
	gceMachineType, err := m.GetMachineType(machineTypeStr, mig.GceRef().Zone)
	if err != nil {
		return nil, err
	}
	gkeMachineType, err := m.machineConfigProvider.ToMachineType(gceMachineType.Name)
	if err != nil {
		return nil, err
	}
	cpu, err := getMachineTypeCpu(gkeMachineType, gceMachineType, 0)
	if err != nil {
		return nil, err
	}
	pods := getMaxPodsForNodeForTemplate(mig, m.managerOptions.AutopilotEnabled, m.managerOptions.AutopilotHigherMaxPodsPerNode, gceMachineType.CPU)
	// TODO: Operating system will need to changed if we ever want NAP for windows.
	gkeMigOsInfo := NewGkeMigOsInfo(gce.NewMigOsInfo(gce.OperatingSystemLinux, m.GetOsDistributionForNap(mig), mig.GetSystemArchitecture()), nodeVersion, mig.IsConfidentialNode())
	defaultMaxPodsPerNode := m.defaultMaxPodsPerNode.Load()
	node, err := m.templates.BuildNodeFromMigSpec(mig, gkeMigOsInfo, cpu, gceMachineType.Memory, pods, m.GetNewNodePoolDaemonSetConditions(), gcfsEnabled, m.reserved, m.localSSDDiskSizeProvider, defaultMaxPodsPerNode)
	if err != nil {
		return nil, err
	}

	// Add an annotation to easily distinguish nodeInfos generated from real nodes from the ones generated from templates.
	addAnnotation(node, gkelabels.NodeGeneratedFromTemplateAnnotation, "true")

	if m.managerOptions.MultiNetworkSupportEnabled && m.matcher != nil {
		node, err = addMultiNetworkCapacity(node, mig, m.matcher)
		if err != nil {
			return node, err
		}
	}

	return node, nil
}

// addSupportedDiskTypeLabelsToNode adds supported disk type labels to a node based on its machine family.
func (m *gkeManagerImpl) addSupportedDiskTypeLabelsToNode(node *apiv1.Node, mig *GkeMig) error {
	machineFamily, err := mig.MachineConfigProvider().GetMachineFamilyFromMachineName(mig.Spec().MachineType)
	if err != nil {
		klog.Warningf("Failed to get disk type labels for mig_name=[%s], machine_type=[%s], error=[%v]", mig.Id(), mig.Spec().MachineType, err)
		return nil
	}

	for _, diskType := range machineFamily.ListSupportedDisks(mig.IsConfidentialNode()) {
		node.Labels[gkelabels.SupportedDiskTypeKey(diskType)] = "true"
	}
	return nil
}

// IsGCFSEnabled returns whether GCFS (Image Streaming) is enabled in the cluster-level node pool defaults.
func (m *gkeManagerImpl) IsGCFSEnabled() bool {
	m.configMu.RLock()
	defaults := m.nodePoolDefaults
	m.configMu.RUnlock()
	return defaults != nil &&
		defaults.NodeConfigDefaults != nil &&
		defaults.NodeConfigDefaults.GcfsConfig != nil &&
		defaults.NodeConfigDefaults.GcfsConfig.Enabled
}

func (m *gkeManagerImpl) addGpuPartitioningCapacity(node *apiv1.Node) (*apiv1.Node, error) {
	gpuName, gpuTypeFound := node.Labels[gkelabels.GPULabel]
	gpuPartitionSize, gpuPartitionSizeFound := node.Labels[gkelabels.GPUPartitionSizeLabel]
	gpuMaxSharedClients, gpuMaxSharedClientsFound := node.Labels[gkelabels.GPUMaxSharedClientsLabel]
	if !gpuTypeFound || (!gpuPartitionSizeFound && !gpuMaxSharedClientsFound) {
		return node, nil
	}
	gpuCapacity := node.Status.Capacity[gpu.ResourceNvidiaGPU]
	gpuAllocatable := node.Status.Allocatable[gpu.ResourceNvidiaGPU]
	gpuType, ok := m.machineConfigProvider.ToGpuType(gpuName)
	if !ok {
		return nil, caerrors.NewAutoscalerErrorf(caerrors.InternalError, "provided GPU is not supported: %s", gpuName)
	}
	partitionCount, err := gpuType.GetPartitionCount(gpuPartitionSize)
	if err != nil {
		return nil, err
	}
	maxSharedClients, err := machinetypes.GetMaxGpuSharedClients(gpuMaxSharedClients)
	if err != nil {
		return nil, err
	}
	additionalGpu := resource.NewQuantity((partitionCount*maxSharedClients-1)*gpuCapacity.Value(), resource.DecimalSI)
	gpuCapacity.Add(*additionalGpu)
	gpuAllocatable.Add(*additionalGpu)

	node.Status.Capacity[gpu.ResourceNvidiaGPU] = gpuCapacity
	node.Status.Allocatable[gpu.ResourceNvidiaGPU] = gpuAllocatable
	return node, nil
}

func clearGpuCapacityInplace(node *apiv1.Node) {
	delete(node.Status.Capacity, gpu.ResourceNvidiaGPU)
	delete(node.Status.Allocatable, gpu.ResourceNvidiaGPU)
}

func (m *gkeManagerImpl) addTpuCapacity(node *apiv1.Node, machineType string) (*apiv1.Node, error) {
	_, tpuTypeFound := node.Labels[gkelabels.TPULabel]
	if !tpuTypeFound {
		return node, nil
	}
	tpuCount, err := m.machineConfigProvider.GetTpuCountForMachineType(machineType)
	if err != nil {
		return nil, err
	}
	tpuQuantity := resource.NewQuantity(tpuCount, resource.DecimalSI)
	node.Status.Capacity[tpu.ResourceGoogleTPU] = *tpuQuantity
	node.Status.Allocatable[tpu.ResourceGoogleTPU] = *tpuQuantity
	return node, nil
}

func multinetworkingConfiguredForMig(mig *GkeMig) bool {
	return mig.Spec() != nil && len(mig.Spec().NetworkConfigs) >= 1
}

func addMultiNetworkCapacity(node *apiv1.Node, mig *GkeMig, matcher networking.Matcher) (*apiv1.Node, error) {
	if !multinetworkingConfiguredForMig(mig) {
		return node, nil
	}
	resources, err := matcher.GetNetworkingResourcesFromNetworkConfig(mig.spec.NetworkConfigs)
	if err != nil {
		return nil, err
	}
	for resourceName, resourceVal := range resources {
		node.Status.Capacity[apiv1.ResourceName(resourceName)] = resourceVal
		node.Status.Allocatable[apiv1.ResourceName(resourceName)] = resourceVal
	}
	return node, nil
}

func addPodBucketingCapacity(node *apiv1.Node) (*apiv1.Node, error) {
	podCapacity := node.Labels[gkelabels.PodCapacityLabel]
	if podCapacity == "" {
		return node, nil
	}
	capacity, err := resource.ParseQuantity(podCapacity)
	if err != nil {
		return node, fmt.Errorf("failed to parse quanity %q: %w", podCapacity, err)
	}
	node.Status.Capacity[gkelabels.PodCapacityLabel] = capacity
	node.Status.Allocatable[gkelabels.PodCapacityLabel] = capacity
	return node, nil
}

func addHugepagesCapacity(node *apiv1.Node, mig *GkeMig) *apiv1.Node {
	// For every huge page reservation, we need to remove it from allocatable memory:
	// https://github.com/kubernetes/kubernetes/blob/84cacae7046df93c1f6f8ea97c912d948e1ad06a/pkg/kubelet/nodestatus/setters.go#L323
	if hugepage1g := mig.GetHugepageSize1gBytes(); hugepage1g > 0 {
		node.Status.Capacity[HugepageSize1gResourceName] = *resource.NewQuantity(hugepage1g, resource.DecimalSI)
		node.Status.Allocatable[HugepageSize1gResourceName] = *resource.NewQuantity(hugepage1g, resource.DecimalSI)
		node.Status.Allocatable[apiv1.ResourceMemory] = subtract(node.Status.Allocatable[apiv1.ResourceMemory], node.Status.Capacity[HugepageSize1gResourceName])
	}
	if hugepage2m := mig.GetHugepageSize2mBytes(); hugepage2m > 0 {
		node.Status.Capacity[HugepageSize2mResourceName] = *resource.NewQuantity(hugepage2m, resource.DecimalSI)
		node.Status.Allocatable[HugepageSize2mResourceName] = *resource.NewQuantity(hugepage2m, resource.DecimalSI)
		node.Status.Allocatable[apiv1.ResourceMemory] = subtract(node.Status.Allocatable[apiv1.ResourceMemory], node.Status.Capacity[HugepageSize2mResourceName])
	}
	return node
}

func subtract(a, b resource.Quantity) resource.Quantity {
	value := a.DeepCopy()
	pValue := &value
	pValue.Sub(b)
	if pValue.Sign() < 0 {
		// Negative Allocatable resources don't make sense.
		pValue.Set(0)
	}
	return *pValue
}

// legacyGetMachineType runs legacy/deprecated routing for GetMachineType. Should be removed if new version is running in prod for meaningful time
// and AuthoritativeMachinesCache::Enabled is removed
func (m *gkeManagerImpl) legacyGetMachineType(machineName string, zone string) (gce.MachineType, error) {
	if gce.IsCustomMachine(machineName) {
		return gce.NewCustomMachineType(machineName)
	}

	// Cache hit: return the machine type immediately (also supersedes any prior
	// negatively cached error after a successful cache refresh).
	if machine, found := m.cache.GetMachine(machineName, zone); found {
		return machine, nil
	}

	// Check the error cache to avoid GCE API call spam if the machine type is known to be malformed, non-existent, or unavailable in the zone.
	if err, found := m.cache.GetMachineTypeError(machineName, zone); found {
		klog.V(5).Infof("GetMachineType: negative cache hit for machine type %q in zone %q; returning cached error: %v", machineName, zone, err)
		return gce.MachineType{}, err
	}

	// Cache miss: fetch from GCE API.
	rawMachine, err := m.gceService.FetchMachineType(context.TODO(), zone, machineName)
	if err != nil {
		// Cache the error (if cacheable) to prevent GCE API spam on subsequent calls.
		if ttl, cached := m.cache.AddMachineTypeError(machineName, zone, err); cached {
			klog.V(2).Infof("GetMachineType: GCE API returned error for machine type %q in zone %q: %v. Caching this error for %v to prevent API spam.", machineName, zone, err, ttl)
		}
		return gce.MachineType{}, err
	}

	machine, err := gce.NewMachineTypeFromAPI(machineName, rawMachine)
	if err != nil {
		return gce.MachineType{}, err
	}

	m.cache.AddMachine(machine, zone)
	return machine, nil
}

func (m *gkeManagerImpl) GetMachineType(machineName string, zone string) (gce.MachineType, error) {
	if !m.managerOptions.AuthoritativeMachinesCacheEnabled {
		return m.legacyGetMachineType(machineName, zone)
	}

	if gce.IsCustomMachine(machineName) {
		return gce.NewCustomMachineType(machineName)
	}

	state := m.machinesCacheRefresher.zoneState.Load()
	if state != nil && !state.fetchedZones.Has(zone) {
		// Use rate.Limiter.Allow() instead of logging.NewLogRateLimiter so that sets.List(state.fetchedZones)
		// is not evaluated (avoiding slice allocation and sorting) when the log is rate-limited.
		if m.machinesCacheRefresher.missingZoneLogLimiter.Allow() {
			klog.Warningf("GetMachineType: requested zone=%v not present in fetchedZones=%v", zone, sets.List(state.fetchedZones))
		}
		return gce.MachineType{}, machineNotAvailableErr(machineName, zone, state)
	}

	if state != nil && state.machines != nil {
		if machine, found := state.machines[gce.MachineTypeKey{Zone: zone, MachineTypeName: machineName}]; found {
			return machine, nil
		}
		return gce.MachineType{}, machineNotAvailableErr(machineName, zone, state)
	}

	// Fallback for pre-refresh state or unit tests that populate m.cache directly.
	if machine, found := m.cache.GetMachine(machineName, zone); found {
		return machine, nil
	}

	return gce.MachineType{}, machineNotAvailableErr(machineName, zone, state)
}

func machineNotAvailableErr(machineName, zone string, state *machinesCacheZoneState) error {
	if state != nil {
		if err := state.forbiddenErrs[zone]; err != nil {
			return fmt.Errorf("machine %s not available in zone %s due to error while fetching GCE endpoints: %w", machineName, zone, err)
		}
	}
	return fmt.Errorf("machine %s not available in %s", machineName, zone)
}

func (m *gkeManagerImpl) IsDataplaneV2Enabled() bool {
	return m.dataplaneV2Enabled.Load()
}

func toLocationPolicyEnum(s string) LocationPolicyEnum {
	switch s {
	case "ANY":
		return LocationPolicyAny
	case "BALANCED":
		return LocationPolicyBalanced
	default:
		// The default value is set to BALANCED to trigger the GKE Fungibility logic
		// in case the control plane defaulting fails to set the location policy.
		return LocationPolicyBalanced
	}
}

func getMachineTypeCpu(gkeMachineType machinetypes.MachineType, gceMachineType gce.MachineType, templateThreadsPerCore int64) (int64, error) {
	baseCpu := gceMachineType.CPU
	machineThreadsPerCore := gkeMachineType.GetThreadsPerCore()
	if machineThreadsPerCore == 1 {
		// Some machine types like ct6e-standard-8t have a non-default SMT=1 configuration in GKE.
		// GCE vCPU count assumes SMT=2, so it can't be used for those machines.
		if gkeMachineType.CPU == 0 {
			return 0, fmt.Errorf("SHOULD NEVER HAPPEN: machine type %s with %d cpus reported non-default threads per core %d", gkeMachineType.Name, gkeMachineType.CPU, machineThreadsPerCore)
		}
		baseCpu = gkeMachineType.CPU
	}
	if templateThreadsPerCore == 0 || templateThreadsPerCore == machineThreadsPerCore {
		return baseCpu, nil
	}
	threads := baseCpu * templateThreadsPerCore
	if threads%machineThreadsPerCore != 0 {
		if threads > machineThreadsPerCore {
			return 0, fmt.Errorf("machine type %s has inconsistent number of guestCpu and threadsPerCore: (%d, %d)", gceMachineType.Name, baseCpu, templateThreadsPerCore)
		}
		// Less threads than VM type would suggest. Don't scale them
		// down: this can happen with 1-core VMs using gVisor.
		return baseCpu, nil
	}
	return threads / machineThreadsPerCore, nil
}

// getMaxPodsForNodeForTemplate is used to set the max pods per node when it's
// not a gke standard default value. However, these values are only used for simulation
// and the properties of the nodepool is being set in the control plane.
// Changing this will not affect the max pods per node in a newly created nodepool.
func getMaxPodsForNodeForTemplate(mig *GkeMig, autopilotEnabled bool, autopilotHigherMaxPodsPerNode bool, cpuCount int64) *int64 {
	var pods int64 = 0
	if mig.spec != nil && mig.spec.MaxPodsPerNode != 0 {
		return &mig.spec.MaxPodsPerNode
	}
	if autopilotEnabled {
		if autopilotHigherMaxPodsPerNode {
			pods = getAutopilotHigherMaxPodsPerNodePerCpuCount(cpuCount)
		} else {
			pods = autopilotMaxPodsPerNode
		}
		return &pods
	}
	return nil
}

func getAutopilotHigherMaxPodsPerNodePerCpuCount(cpuCount int64) int64 {
	if cpuCount <= 4 {
		return 32
	} else if cpuCount <= 8 {
		return 64
	} else {
		return 128
	}
}

func filterOutSystemTaints(taints []apiv1.Taint) []apiv1.Taint {
	var nodeTaints []apiv1.Taint
	for _, taint := range taints {
		if taint.Key == gpu.ResourceNvidiaGPU || taint.Key == sandbox.RuntimeTaintKey || taint.Key == tpu.ResourceGoogleTPU {
			continue
		}
		nodeTaints = append(nodeTaints, taint)
	}
	return nodeTaints
}

// filterOutExternalSystemLabels filters out system labels, apart from those which
// are added by Cluster Autoscaler or allow listed to be passed to GKE Control Plane.
func filterOutExternalSystemLabels(labels map[string]string, matcher *gkelabels.Matcher, options GkeManagerOptions) map[string]string {
	result := make(map[string]string)
	for k, v := range labels {
		if !gkelabels.IsSystemLabel(k) ||
			gkelabels.IsAddedByClusterAutoscaler(k, options.bootDiskConfigEnabled) ||
			options.cccAllowedSystemLabels.Has(k) ||
			matcher.Match(k) {
			result[k] = v
		}
	}
	return result
}

func (m *gkeManagerImpl) CleanUpBrokenNodePool(name string) {
	deleteErr := m.gkeService.DeleteNodePool(name)
	if deleteErr != nil {
		klog.Errorf("Error during node pool deletion, node pool: %s, err: %v", name, deleteErr)
	}
}

func (m *gkeManagerImpl) ResizeVm(ctx context.Context, instance gce.GceRef, desiredSize ekvmsize.VmSize) error {
	return m.resizableVmService.ResizeVm(ctx, instance, desiredSize.MilliCpus, desiredSize.KBytes)
}

func (m *gkeManagerImpl) GetCurrentResizableVmState(machineConfigProvider *machinetypes.MachineConfigProvider, instance gce.GceRef) (ekvmtypes.ResizableVmState, error) {
	return m.resizableVmService.GetCurrentResizableVmState(machineConfigProvider, instance)
}

func (m *gkeManagerImpl) BulkFetchCurrentResizableVmStates(machineConfigProvider *machinetypes.MachineConfigProvider) (map[gce.GceRef]ekvmtypes.ResizableVmState, error) {
	return m.resizableVmService.BulkFetchCurrentResizableVmStates(machineConfigProvider, m.projectId, m.clusterName)
}

func (m *gkeManagerImpl) GetMaxNodeProvisioningTimeOverride(mig *GkeMig) (time.Duration, bool) {
	if !mig.IsSingleHostTpuMig() || mig.QueuedProvisioning() {
		return time.Duration(0), false
	}
	fallbackValue := tpuMigMaxNodeProvisionTime
	if mig.FlexStartNonQueued() {
		fallbackValue = DefaultFlexStartCapacityCheckWaitTime + maxNodeProvisionTimeOffset
	}
	return m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.NodeProvisionTimeSingleHostTPU, fallbackValue), true
}

// CapacityCheckWaitTimeSeconds returns capacityCheckWaitTimeSeconds based on default experiment values and custom capacityCheckWaitTimeSeconds override
// or returns error in case the feature is not supported.
func (m *gkeManagerImpl) CapacityCheckWaitTimeSeconds(mig *GkeMig) (time.Duration, error) {
	return m.cache.CapacityCheckWaitTimeSeconds(mig.gceRef)
}

// EvaluateCapacityCheckWaitTimeSeconds returns capacityCheckWaitTimeSeconds based on default experiment values and custom capacityCheckWaitTimeSeconds override
// or returns error in case the feature is not supported.
func (m *gkeManagerImpl) EvaluateCapacityCheckWaitTimeSeconds(mig *GkeMig) (time.Duration, error) {
	if mig.QueuedProvisioning() {
		return time.Duration(0), fmt.Errorf("CapacityCheckWaitTimeSeconds not supported for queued provisioning mig %v", mig.gceRef)
	}
	ccwtTpuSupportEnabled := m.optsTracker.ExperimentsManager().EvaluateMinimumVersionFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsMultiHostTpuEnabledFlag, false)
	if !mig.FlexStartNonQueued() && !mig.IsSingleHostTpuMig() && (!mig.IsMultiHostTpuMig() || !ccwtTpuSupportEnabled) {
		return time.Duration(0), fmt.Errorf("CapacityCheckWaitTimeSeconds not supported for non Flex Start mig %v", mig.gceRef)
	}

	defaultTime, err := m.fetchDefaultCheckCapacityWaitTime(mig)
	if err != nil {
		return time.Duration(0), err
	}

	capacityCheckWaitTimeSecondsEnabled := m.customCapacityCheckWaitTimeSecondsEnabled(mig)
	if !capacityCheckWaitTimeSecondsEnabled || mig.Spec() == nil || mig.Spec().Labels == nil {
		return defaultTime, nil
	}
	customTime, ok := capacityCheckWaitTimeSecondsLabelValue(mig.Spec().Labels, defaultTime)
	if !ok {
		return defaultTime, nil
	}
	return customTime, nil
}

func (m *gkeManagerImpl) fetchDefaultCheckCapacityWaitTime(mig *GkeMig) (time.Duration, error) {
	switch {
	case mig.IsSingleHostTpuMig():
		fallbackValue := tpuMigMaxNodeProvisionTime - maxNodeProvisionTimeOffset
		if mig.FlexStartNonQueued() {
			fallbackValue = DefaultFlexStartCapacityCheckWaitTime
		}
		return m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.NodeProvisionTimeSingleHostTPU, fallbackValue), nil
	case mig.FlexStartNonQueued() && !mig.IsTpuMig():
		return m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsDefaultValueGpuFlag, DefaultFlexStartCapacityCheckWaitTime), nil
	case mig.FlexStartNonQueued() && mig.IsMultiHostTpuMig():
		return m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsFlexValueMultiHostTpuFlag, DefaultFlexStartCapacityCheckWaitTime), nil
	case mig.IsMultiHostTpuMig():
		return m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsNonFlexValueMultiHostTpuFlag, tpuMigMaxNodeProvisionTime-maxNodeProvisionTimeOffset), nil
	default:
		return time.Duration(0), fmt.Errorf("CapacityCheckWaitTimeSeconds not supported for non Flex Start mig %v", mig.gceRef)
	}
}

func (m *gkeManagerImpl) customCapacityCheckWaitTimeSecondsEnabled(mig *GkeMig) bool {
	switch {
	case mig.FlexStartNonQueued():
		return m.optsTracker.ExperimentsManager().EvaluateMinimumVersionFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsFlexStartEnabledFlag, false)
	// Non-Flex-Start single-host TPUs share the legacy multi-host TPU flag;
	// the preceding case handles Flex Start TPUs.
	case mig.IsTpuMig():
		return m.optsTracker.ExperimentsManager().EvaluateMinimumVersionFlagOrFailsafe(experiments.CapacityCheckWaitTimeSecondsMultiHostTpuEnabledFlag, false)
	default:
		return false
	}
}

func capacityCheckWaitTimeSecondsLabelValue(labels map[string]string, minDefaultTime time.Duration) (time.Duration, bool) {
	val, found := labels[gkelabels.CapacityCheckWaitTimeSecondsLabel]
	if !found {
		return time.Duration(0), false
	}

	ccwt, err := strconv.ParseInt(val, 10, 64)
	if err != nil || ccwt < 1 {
		klog.Warningf("CapacityCheckWaitTimeSeconds label %q value %q is not valid", gkelabels.CapacityCheckWaitTimeSecondsLabel, val)
		return time.Duration(0), false
	}

	waitTime := time.Duration(ccwt) * time.Second
	if waitTime < minDefaultTime {
		klog.Infof("CapacityCheckWaitTimeSeconds label %q value %q is lower than the default value %v; ignoring the label value and defaulting", gkelabels.CapacityCheckWaitTimeSecondsLabel, val, minDefaultTime)
		return minDefaultTime, true
	}
	return waitTime, true
}

// InstanceByRef returns GceInstance from cache. It returns nil when the corresponding instance is not cached.
func (m *gkeManagerImpl) InstanceByRef(ref gce.GceRef) *gce.GceInstance {
	mig, found, err := m.GetMigForInstance(ref)
	if err != nil {
		klog.Errorf("[InstanceByRef] GetMigForInstance failed for %v with err: %v", ref, err)
		return nil
	}
	if !found {
		klog.V(4).Infof("[InstanceByRef] Mig for %v not found", ref)
		return nil
	}

	if m.IsMigBlocked(mig.GceRef()) {
		klog.V(4).Infof("[InstanceByRef] Mig %v for %v is blocked, skipping instance lookup", mig.GceRef(), ref)
		return nil
	}

	instances, err := m.migInfoProvider.GetMigInstances(context.TODO(), mig.GceRef())
	if err != nil {
		klog.Errorf("[InstanceByRef] GetMigInstances failed for %v with err: %v", mig.GceRef(), err)
		return nil
	}

	for _, instance := range instances {
		instanceRef, err := gce.GceRefFromProviderId(instance.Id)
		if err != nil {
			klog.Errorf("[InstanceByRef] gce.GceRefFromProviderId failed for %v with err: %v", instance.Id, err)
			return nil
		}

		if instanceRef == ref {
			return &instance
		}
	}

	return nil
}

func (m *gkeManagerImpl) GetListManagedInstancesResults(migRef gce.GceRef) (string, error) {
	return m.migInfoProvider.GetListManagedInstancesResults(context.TODO(), migRef)
}

func (m *gkeManagerImpl) ResumeInstances(migRef gce.GceRef, instances []gce.GceRef) error {
	return m.gceService.ResumeInstances(migRef, instances)
}

func (m *gkeManagerImpl) PollUntilActionStops(ctx context.Context, action gceclient.InstanceAction, migRef gce.GceRef, instances []gce.GceRef) gceclient.ActionPollSeq {
	return m.gceService.PollUntilActionStops(ctx, action, migRef, instances)
}

func (m *gkeManagerImpl) SuspendInstances(migRef gce.GceRef, instances []gce.GceRef, forceSuspend bool) error {
	return m.gceService.SuspendInstances(migRef, instances, forceSuspend)
}

func (m *gkeManagerImpl) FetchManagedInstances(migRef gce.GceRef, filter string) ([]*gceclient.ManagedInstance, error) {
	return m.gceService.FetchManagedInstances(migRef, filter)
}

// CalculateOSPhysicalEphemeralStorageGiB find minimum Physical disk size that accommodate Allocatable
func (m *gkeManagerImpl) CalculatePhysicalEphemeralStorageGiB(mig *GkeMig, allocatableBytes int64) int64 {
	// TODO: Operating system will need to changed if we ever want NAP for windows.
	gkeMigOsInfo := NewGkeMigOsInfo(gce.NewMigOsInfo(gce.OperatingSystemLinux, m.GetOsDistributionForNap(mig), mig.GetSystemArchitecture()), mig.Version(), mig.IsConfidentialNode())
	return m.reserved.CalculatePhysicalEphemeralStorageGiB(gkeMigOsInfo, allocatableBytes)
}

// haveAutoscalingOptionsProvider defines whether GKE has some override for node group autoscaling options
func (m *gkeManagerImpl) haveAutoscalingOptionsProvider() bool {
	if m.autoscalingOptsProvider == nil {
		return false
	}

	val := reflect.ValueOf(m.autoscalingOptsProvider)
	if val.Kind() == reflect.Pointer && val.IsNil() {
		return false
	}

	return true
}

// ScaleDownUnreadyTimeOverride fetches an override for scaledown unneeded time
func (m *gkeManagerImpl) ScaleDownUnreadyTimeOverride(mig *GkeMig) (time.Duration, bool) {
	if mig == nil || !mig.QueuedProvisioning() || m.optsTracker == nil {
		return 0, false
	}
	unreadyTime := m.optsTracker.ExperimentsManager().EvaluateDurationSecondsFlagOrFailsafe(experiments.ProvisioningRequestsScaleDownUnreadyFlag, -1)
	if unreadyTime == -1 {
		return 0, false
	}
	return unreadyTime, true
}

// ScaleDownUnneededTimeOverride fetches an override for scaledown unneeded time
func (m *gkeManagerImpl) ScaleDownUnneededTimeOverride(nodeGroup cloudprovider.NodeGroup) (time.Duration, bool, error) {
	if !m.haveAutoscalingOptionsProvider() {
		return 0, false, nil
	}

	return m.autoscalingOptsProvider.ScaleDownUnneededTime(nodeGroup)
}

// ScaleDownUtilizationThresholdOverride fetches an override for scaledown utilization threshold
func (m *gkeManagerImpl) ScaleDownUtilizationThresholdOverride(nodeGroup cloudprovider.NodeGroup) (float64, bool, error) {
	if !m.haveAutoscalingOptionsProvider() {
		return 0, false, nil
	}

	return m.autoscalingOptsProvider.ScaleDownUtilizationThreshold(nodeGroup)
}

// ScaleDownGpuUtilizationThresholdOverride fetches an override for scaledown gpu utilization threshold
func (m *gkeManagerImpl) ScaleDownGpuUtilizationThresholdOverride(nodeGroup cloudprovider.NodeGroup) (float64, bool, error) {
	if !m.haveAutoscalingOptionsProvider() {
		return 0, false, nil
	}

	return m.autoscalingOptsProvider.ScaleDownGpuUtilizationThreshold(nodeGroup)
}

// IsResizableVmEnabledInAutopilot returns true if resizable VM for the given family is enabled for Autopilot.
func (m *gkeManagerImpl) IsResizableVmEnabledInAutopilot(machineFamily string) bool {
	return m.resizableVmAutoprovisioningProvider.IsResizableVmEnabledInAutopilot(machineFamily)
}

// IsE4StatefulEnabledInAutopilot returns true if E4 is enabled for stateful Autopilot workloads.
func (m *gkeManagerImpl) IsE4StatefulEnabledInAutopilot() bool {
	return m.resizableVmAutoprovisioningProvider.IsE4StatefulEnabledInAutopilot()
}

// IsE4PrioritizationEnabledInAutopilot returns true if E4 prioritization is enabled in Autopilot.
func (m *gkeManagerImpl) IsE4PrioritizationEnabledInAutopilot() bool {
	return m.resizableVmAutoprovisioningProvider.IsE4PrioritizationEnabledInAutopilot()
}

// IsResizableVmWithinPodFamilyEnabled returns true if resizable VMs for the given family can be used within a pod family.
func (m *gkeManagerImpl) IsResizableVmWithinPodFamilyEnabled(machineFamily string) bool {
	return m.resizableVmAutoprovisioningProvider.IsResizableVmWithinPodFamilyEnabled(machineFamily)
}

// IsExtendedFallbacksEnabled returns true if extended fallbacks are enabled.
func (m *gkeManagerImpl) IsExtendedFallbacksEnabled() bool {
	if m.resizableVmAutoprovisioningProvider == nil {
		return false
	}
	return m.resizableVmAutoprovisioningProvider.IsExtendedFallbacksEnabled()
}

// IsArmMachineFallbacksEnabled returns true if machine fallbacks to N4A and C4A are enabled.
func (m *gkeManagerImpl) IsArmMachineFallbacksEnabled() bool {
	if m == nil || m.optsTracker == nil || m.optsTracker.ExperimentsManager() == nil {
		return false
	}
	return m.optsTracker.ExperimentsManager().EvaluateMinimumVersionFlagOrFailsafe(experiments.AutopilotArmMachineFallbacksMinCAVersionFlag, false) &&
		m.optsTracker.ExperimentsManager().EvaluateBoolFlagOrFailsafe(experiments.AutopilotArmMachineFallbacksEnabledFlag, true)
}

// ResizingEnabled checks if resizing is enabled for the given machine family.
func (m *gkeManagerImpl) ResizingEnabled(machineFamily string) bool {
	return m.resizableVmAutoprovisioningProvider.ResizingEnabled(machineFamily)
}

// GetNodesScaleDownAllowedFromCache retrieves the scale-down information for nodes from the cache.
func (m *gkeManagerImpl) GetNodesScaleDownAllowedFromCache(nodeNames []string) map[string]bool {
	return m.cache.getNodesScaleDownAllowed(nodeNames)
}

// UpdateNodesScaleDownAllowedCache updates the scale-down information for nodes in the cache.
func (m *gkeManagerImpl) UpdateNodesScaleDownAllowedCache(nodesScaleDownAllowed map[string]bool) {
	m.cache.updateNodesScaleDownAllowed(nodesScaleDownAllowed)
}

// InvalidateNodesScaleDownAllowed invalidates the cache storing information about whether nodes are allowed to be scaled down.
func (m *gkeManagerImpl) InvalidateNodesScaleDownAllowedCache() {
	m.cache.invalidateNodesScaleDownAllowed()
}

// fragmentedResizeRequestWarning creates an appropriate error object to be handled by error_reporter.go for updating the scale up size of a fragmented flex start scale up,
// The scale up is originally of size delta, and was fragmented into a smaller scale up of size batchSize.
func fragmentedResizeRequestWarning(delta, batchSize int64) *resizerequestclient.ResizeRequestOperationMultiError {
	// Any error that is not of type `NewResizeRequestOperationMultiError` will cause a backoff, so we must use it
	err := resizerequestclient.NewResizeRequestOperationMultiError(1)
	message := fmt.Sprintf(resizerequestclient.FragmentedRRWarningMessageFormat, batchSize, delta)
	err.AppendCreationError(resizerequestclient.ResizeRequestOperationError{Code: resizerequestclient.FragmentedRRWarningCode, Message: message})
	return err
}

// GetInjectedMig returns injected mig for a given mig.
func (m *gkeManagerImpl) GetInjectedMig(mig *GkeMig) *GkeMig {
	m.migIdToInjectedNgMutex.Lock()
	defer m.migIdToInjectedNgMutex.Unlock()
	return m.migIdToInjectedNg[mig.GceRef()]
}

// SetInjectedMig sets injected mig for a given mig.
func (m *gkeManagerImpl) SetInjectedMig(real, injected *GkeMig) {
	m.migIdToInjectedNgMutex.Lock()
	defer m.migIdToInjectedNgMutex.Unlock()
	if m.migIdToInjectedNg == nil {
		m.migIdToInjectedNg = map[gce.GceRef]*GkeMig{}
	}
	m.migIdToInjectedNg[real.GceRef()] = injected
}

// GetDeploymentType returns the MIG's deployment type based on the reservation type
func (m *gkeManagerImpl) GetDeploymentType(gceRef gce.GceRef, spec *gkeclient.NodePoolSpec) DeploymentTypeEnum {
	if m.reservationsPuller == nil {
		klog.V(5).Infof("Reservations puller not set, can't get reservation deployment type for mig %s", gceRef)
		return DeploymentTypeNone
	}
	if spec == nil || spec.ReservationAffinity == nil || spec.ReservationAffinity.ConsumeReservationType == gkeclient.ReservationAffinityNone || len(spec.ReservationAffinity.Values) == 0 {
		return DeploymentTypeNone
	}
	if len(spec.ReservationAffinity.Values) != 1 {
		klog.Error("this should not happen, currently only one reservation per mig is supported")
		return DeploymentTypeUnspecified
	}
	rsvName := reservationName(spec.ReservationAffinity.Values[0])

	reservations := m.reservationsPuller.GetReservations()
	for _, r := range reservations {
		if r.Name == rsvName {
			return DeploymentTypeEnum(r.DeploymentType)
		}
	}
	klog.Warningf("can't get reservation deployment type, reservation %s not found for mig %s", spec.ReservationAffinity.Values[0], gceRef)
	return DeploymentTypeUnspecified
}

// ExistingMigsInNodePool returns a list of node groups (MIGs) that belong to a given node pool. It returns a nil if the node pool is not found.
func (m *gkeManagerImpl) ExistingMigsInNodePool(nodePoolName string) []*GkeMig {
	return m.cache.ExistingMigsInNodePool(nodePoolName)
}

// NodePoolSpecForNode returns the node pool spec for a particular node, regardless whether
// the node pool is autoscaled or not.
func (m *gkeManagerImpl) NodePoolSpecForNode(node *apiv1.Node) (*gkeclient.NodePoolSpec, error) {
	nodePoolName, ok := node.Labels[gkelabels.GkeNodePoolLabel]
	if !ok {
		return nil, fmt.Errorf("node %s does not have %s label", node.Name, gkelabels.GkeNodePoolLabel)
	}
	if spec, ok := m.cache.GetNodePoolSpec(nodePoolName); ok {
		return spec, nil
	}
	return nil, fmt.Errorf("node pool %s not found", nodePoolName)
}

// GetBasenameForMig returns basename for this existing MIG
func (m *gkeManagerImpl) GetBasenameForMig(mig *GkeMig) (string, error) {
	return m.migInfoProvider.GetMigBasename(context.TODO(), mig.gceRef)
}

// MachineConfigProvider returns the MachineConfigProvider.
func (m *gkeManagerImpl) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	return m.machineConfigProvider
}

// ExperimentsManager returns the experiments.Manager.
func (m *gkeManagerImpl) ExperimentsManager() experiments.Manager {
	if m.optsTracker == nil {
		return nil
	}
	return m.optsTracker.ExperimentsManager()
}

func (m *gkeManagerImpl) TrimLocationsForMachineConfig(locations []string, machineType string, acceleratorConfig *gke_api_beta.AcceleratorConfig, minCpuPlatform string, diskType string) []string {
	testFunctions := []func(location string) (ok bool, reason string, err error){
		func(location string) (ok bool, reason string, err error) {
			return m.validateLocationForMachineConfig(location, machineType, acceleratorConfig)
		},
		func(location string) (ok bool, reason string, err error) {
			return m.validateLocationForMinCpuPlatform(location, minCpuPlatform)
		},
		func(location string) (ok bool, reason string, err error) {
			return m.ValidateLocationForDiskType(location, diskType)
		},
	}

	trimmedLocations := []string{}
	for _, location := range locations {
		isValid := true
		for _, testFunc := range testFunctions {
			ok, _, err := testFunc(location)
			if err != nil || !ok {
				isValid = false
				break
			}
		}
		if isValid {
			trimmedLocations = append(trimmedLocations, location)
		}
	}

	return trimmedLocations
}
