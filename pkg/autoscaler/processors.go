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

package autoscaler

import (
	ctx "context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodequota"
	provreqcache "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/cache"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/controller"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	apiv1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/util/sets"
	cbv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/client-go/informers"
	kube_client "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/asyncnodegroups"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/machineselection"
	napprovider "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/napcloudprovider"
	gke_backoff "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/backoff"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/bluegreen"
	cr_v1alpha1 "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/apis/internal.autoscaling.gke.io/v1alpha1"
	cr_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/processors"
	cr_utils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/placement"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalcfg "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/binpacking"
	cbprocessors "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupset"
	oss_nodeinfosprovider "sigs.k8s.io/cluster-autoscaler/pkg/processors/nodeinfosprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/podinjection"
	podinjectionbackoff "sigs.k8s.io/cluster-autoscaler/pkg/processors/podinjection/backoff"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/scaledowncandidates"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/scaledowncandidates/emptycandidates"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/scaledowncandidates/previouscandidates"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability/rules"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	npc_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	npc_nodeinfosproviders "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/nodeinfosproviders"
	npc_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/processors"
	npc_status "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status/history"
	csn_backoff "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/backoff"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller"
	csn_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/daemonsetmutation"
	defrag_plugins "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins"
	defrag_plugins_config "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins/config"
	defrag_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/processor"
	ekvms_backoff "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/backoff"
	ekvms_customthresholds "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/backoff/customthresholds"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/activity"
	ekvms_churntracker "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/churntracker"
	lookaheadbuffer_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/processor"
	lookaheadbuffer_strategy "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	ekvms_recommender "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/nodesizerecommender"
	ekvms_operationtracker "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/preemption"
	ekvms_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/processor"
	ekvms_providers "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/providers"
	ekvms_size "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size/calculator"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size/vmreservation"
	ekvmtypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	edps "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/extendeddurationpods"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gang"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	kubernetes_util "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/kubernetes"
	internalmetrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	metricsbinpacking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/binpacking"
	cbmetrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/capacitybuffer"
	metricsccc "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/filter"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/podstate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/unhelpable"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/networking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodeannotator"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodesnowflake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podsharding"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podtopologyspread"
	internal_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/bulkmig"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/capacitybuffers"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/customresources/tpu"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/flexstart"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/locationpolicy"
	metrics_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/nodeinfosprovider"
	nodequota_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/nodequota"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/scaleblocking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/scaledown"
	scaleup_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/scaleup"
	pr_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/reconciler"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/scaledownpriority"
	sohw_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/sliceofhardware/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/fairness"
	utils_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/visibility"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/visibility/events"
	viz_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/visibility/processors"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

// Compile-time check that the GKE cloud provider satisfies edps.CloudProvider,
// since edps cannot import gke's provider constructor without an import cycle.
var _ = func(c ctx.Context, cfg gke.Config) edps.CloudProvider {
	p, _ := gke.BuildGKE(c, cfg)
	return p
}

// GkeCloudProvider is cloud provider interface extended for GKE use cases.
type GkeCloudProvider interface {
	napprovider.AutoprovisioningCloudProvider
	internal_processors.ProcessorsCloudProvider

	GetClusterInfo() (projectId, location, clusterName string)
	GetGkeMigs() []*gke.GkeMig
	GkeMigForNode(node *apiv1.Node) (*gke.GkeMig, error)
	RegisterInitializationFunc(f gke.InitializationFunc)
	QueuedProvisioningNodeHasScaleDownImmunity(*apiv1.Node, *reconciler.QueuedProvisioningMigSpec, time.Time) bool

	ResizeVm(ctx.Context, *apiv1.Node, ekvms_size.VmSize) error
	GetCurrentResizableVmState(*apiv1.Node) (ekvmtypes.ResizableVmState, error)
	BulkFetchCurrentResizableVmStates() (map[gce.GceRef]ekvmtypes.ResizableVmState, error)
	InstanceByRef(ref gce.GceRef) *gce.GceInstance
	ResumeInstances(migRef gce.GceRef, instances []gce.GceRef) error
	PollUntilActionStops(pollCtx ctx.Context, action gceclient.InstanceAction, migRef gce.GceRef, instances []gce.GceRef) gceclient.ActionPollSeq
	SuspendInstances(migRef gce.GceRef, instances []gce.GceRef, forceSuspend bool) error
	CalculatePhysicalEphemeralStorageGiB(mig *gke.GkeMig, allocatableBytes int64) int64
	ResizingEnabled(machineFamily string) bool
	GetNodesScaleDownAllowedFromCache([]string) map[string]bool
	UpdateNodesScaleDownAllowedCache(map[string]bool)
	InvalidateNodesScaleDownAllowedCache()
	ValidateMachineTypeConfig(machineType string, zone string) error

	FetchManagedInstances(migRef gce.GceRef, filter string) ([]*gceclient.ManagedInstance, error)
	MachineConfigProvider() *machinetypes.MachineConfigProvider
}

func initCapacityRequestProcessors(bgContext ctx.Context, kubeConfig *rest.Config) (*cr_processors.CapacityRequestPodListProcessor, *cr_processors.CapacityRequestScaleUpProcessor, *cr_utils.CapacityRequestState, bool) {
	crClient, err := cr_utils.NewCrClient(kubeConfig)
	if err != nil {
		klog.Warningf("Failed to create Capacity Request client, will not use Capacity Requests. Error was: %v", err)
		return nil, nil, nil, false
	}
	crLister, err := cr_utils.NewAllCrsLister(bgContext, crClient)
	if err != nil {
		klog.Warningf("Failed to create Capacity Request lister, will not use Capacity Requests. Error was: %v", err)
		return nil, nil, nil, false
	}
	// Add Capacity Requests to scheme to be able to emit events for them.
	if err := cr_v1alpha1.AddToScheme(scheme.Scheme); err != nil {
		klog.Warningf("Failed to add Capacity Request to scheme: %v", err)
	}
	crStatus := cr_utils.NewCapacityRequestState(crClient)

	podListProcessor := cr_processors.NewCapacityRequestPodListProcessor(crStatus, crLister)
	crScaleUpProcessor := cr_processors.NewCapacityRequestScaleUpProcessor(crStatus)

	return podListProcessor, crScaleUpProcessor, crStatus, true
}

func initAutoprovisioningProcessors(
	optionsTracker *optstracking.OptionsTracker,
	options internalopts.AutoscalingOptions,
	gkeCloudProvider GkeCloudProvider,
	backoff gke_backoff.CompositeBackoff,
	scaleBlockingProcessor *scaleblocking.Processor,
	reservationsPuller *gceclient.ReservationsPuller,
	npcCrdLister npc_lister.Lister,
	matcher networking.Matcher,
	allowlistedSystemLabelsMatcher *labels.Matcher,
	experimentsManager experiments.Manager,
	listerRegistry kube_util.ListerRegistry,
	resizableMachineTypesProvider internalcfg.Provider[sets.Set[string]],
	reservationBlocksPuller *reservations.BlocksPuller,
	resourcePolicyPuller placement.ResourcePolicyPuller,
	mutationInjector *daemonsetmutation.Injector) (nodegroups.NodeGroupListProcessor, nodegroups.NodeGroupManager) {

	opts := autoprovisioning.AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    gkeCloudProvider,
		Backoff:                          backoff,
		ScaleBlockingProcessor:           scaleBlockingProcessor,
		ReservationBlocksPuller:          reservationBlocksPuller,
		ResourcePolicyPuller:             resourcePolicyPuller,
		ReservationsPuller:               reservationsPuller,
		Lister:                           npcCrdLister,
		Matcher:                          matcher,
		AllowlistedSystemLabelsMatcher:   allowlistedSystemLabelsMatcher,
		ExperimentsManager:               experimentsManager,
		PodLister:                        listerRegistry.AllPodLister(),
		ResizableMachineTypesProvider:    resizableMachineTypesProvider,
		MaxAutoprovisionedNodeGroupCount: options.MaxAutoprovisionedNodeGroupCount,
		MutationInjector:                 mutationInjector,
		LocalSSDSizeProvider:             options.GCEOptions.LocalSSDDiskSizeProvider,
		Flags: autoprovisioning.AutoprovisioningNodeGroupManagerFlags{
			ProvisioningLabelEnabled:   options.ProvisioningLabelEnabled,
			TpuAutoprovisioningEnabled: options.TpuAutoprovisioningEnabled,
			ReservationFlags: autoprovisioning.ReservationFlags{
				SpecificTypeReservationMatchEnabled:     options.SpecificTypeReservationMatchEnabled,
				SpecificTypeReservationsEnabled:         options.SpecificTypeReservationMatchEnabled || options.SpecificTypeReservationWithoutMatchEnabled,
				ReservationsAnyLocationPolicyOverride:   options.ReservationsAnyLocationPolicyOverride,
				ReservationSubBlockDeduplicationEnabled: options.ReservationSubBlockDeduplicationEnabled,
			},
			MultiNetworkingEnabled:           options.MultiNetworkSupportEnabled,
			BootDiskConfigEnabled:            options.BootDiskSelectorEnabled,
			AsyncNodeGroupsDeletionEnabled:   options.AsyncNodeGroupsEnabled,
			EnableUserAnyZoneSelection:       options.EnableUserAnyZoneSelection,
			EnableComputeClassMinCapacity:    options.EnableComputeClassMinCapacity,
			EnableComputeClassConfigHash:     options.EnableComputeClassConfigHash,
			CccNodeAutoprovisioningEnabled:   options.CccNodeAutoprovisioningEnabled,
			DeletedCccNodePoolCleanupEnabled: options.DeletedCccNodePoolCleanupEnabled,
		},
		OptionsTracker: optionsTracker,
	}
	nodeGroupManager := autoprovisioning.NewAutoprovisioningNodeGroupManager(opts)
	return nodeGroupManager, nodeGroupManager
}

func initVisibilityProcessors(options internalopts.AutoscalingOptions, provider GkeCloudProvider, eventLogger visibility.EventLogger, scaleUpLimiterTracker flexadvisor.ScaleUpLimiterTracker) (*viz_processors.AutoscalingStatusVisibilityProcessor, status.ScaleUpStatusProcessor, status.ScaleDownStatusProcessor, error) {
	var logger visibility.EventLogger
	if options.UseAutoscalerVisibility {
		logger = eventLogger
	}

	sharedData := viz_processors.NewSharedData()
	opts := visibility.VisibilityOptions{EmitNoScaleUpEvents: options.EmitNoScaleUpCAVizEvents, EmitNoScaleDownEvents: options.EmitNoScaleDownCAVizEvents,
		IncludePerMigStatuses: options.IncludePerMigStatusesInCAViz, EmitNapInfo: options.EmitNapInfoInCAViz,
		ScaleUpSimulationForSkippedNodeGroupsEnabled: options.ScaleUpSimulationForSkippedNodeGroupsEnabled}

	failedScaleUpEventLogger := events.NewFailedScaleUpEventLogger()
	autoscalingStatusProcessor := viz_processors.NewAutoscalingStatusVisibilityProcessor(logger, sharedData, failedScaleUpEventLogger)
	scaleUpStatusProcessor := viz_processors.NewScaleUpStatusVisibilityProcessor(logger, opts, sharedData, failedScaleUpEventLogger, scaleUpLimiterTracker)
	scaleDownStatusProcessor := viz_processors.NewScaleDownStatusVisibilityProcessor(logger, opts, sharedData)

	return autoscalingStatusProcessor, scaleUpStatusProcessor, scaleDownStatusProcessor, nil
}

func initCapacityBufferMetricsProcessor(experimentsManager experiments.Manager, client *client.CapacityBufferClient, registry *fakepods.Registry, buffersEnabled bool) *capacitybuffers.MetricProcessor {
	if buffersEnabled && experimentsManager.DirectLaunchBoolFlag(experiments.CapacityBuffersMetricProcessor) {
		return capacitybuffers.NewMetricProcessor(client, registry, internalmetrics.Metrics, experimentsManager)
	}
	return nil
}

// buildScaleDownSetProcessors returns the scale-down set processors in the order
// they must run. They are composed by a nodes.CompositeScaleDownSetProcessor,
// which applies them in slice order and only ever moves nodes from removable to
// unremovable (a node dropped by one processor is never reconsidered).
//
// ORDERING INVARIANT: every processor that may drop single nodes of an atomic
// node group must run before nodes.AtomicResizeFilteringProcessor. Processors
// running after it must keep or drop atomic groups as a whole.
//
// Concretely:
//   - BlockingLabelsFilteringProcessor (per-node) runs before the atomic filter,
//     so blocking a single slice-bound node protects the whole cube downstream.
//   - ComputeClassMinCapacityProcessor runs after the atomic filter, so atomic
//     candidates arrive as whole groups. It decides on atomic groups as a whole,
//     which preserves atomicity, and on other ComputeClass nodes one by one.
//
// This invariant is guarded by TestBuildScaleDownSetProcessorsOrdering.
func buildScaleDownSetProcessors(
	provider GkeCloudProvider,
	options *internalopts.AutoscalingOptions,
	minCapacityProcessor *scaledown.ComputeClassMinCapacityProcessor,
) []nodes.ScaleDownSetProcessor {
	scaleDownSetProcessors := []nodes.ScaleDownSetProcessor{
		internal_processors.NewMinSizeProcessor(provider),
	}
	if len(options.ScaleDownBlockingNodeLabels) > 0 {
		// Runs before AtomicResizeFilteringProcessor: removing a blocked node (e.g. one
		// bound to a TPU dynamic-slicing Slice) from an atomic group's candidates makes
		// the atomic processor keep the whole cube (the remaining nodes no longer match
		// the group size and are marked AtomicScaleDownFailed). This protects partial
		// cubes without BlockingLabelsFilteringProcessor having to group nodes itself.
		scaleDownSetProcessors = append(scaleDownSetProcessors, scaledown.NewBlockingLabelsFilteringProcessor(options.ScaleDownBlockingNodeLabels))
	}
	scaleDownSetProcessors = append(scaleDownSetProcessors, nodes.NewAtomicResizeFilteringProcessor())
	if options.EnableComputeClassMinCapacity {
		// Runs after AtomicResizeFilteringProcessor so atomic candidates arrive as
		// whole groups.
		scaleDownSetProcessors = append(scaleDownSetProcessors, minCapacityProcessor)
	}
	return scaleDownSetProcessors
}

// buildScaleDownComparers returns the scale-down candidate comparers in order
// of precedence: a comparer only breaks the ties of the comparers before it.
// When scale-down priority is enabled, its comparer comes first, whether or not
// ComputeClass min capacity is enabled, so it decides which nodes become
// scale-down candidates first.
//
// The comparers don't order the deletions within a loop: the planner passes
// the removable nodes on empty before drained, otherwise in map order
// (unneeded.Nodes iterates a map), and the scale-down budget takes atomic node
// groups first and the other nodes by node group. With MaxScaleDownParallelism
// below the number of removable nodes, a prioritized node may wait for a later
// loop. Keeping the candidate order through unneeded.Nodes is a follow-up in
// the OSS code.
//
// Turn ScaleDownPriority::Enabled off together with
// ComputeClassMinCapacityDefragOnlyFakePods::Enabled: with the min capacity
// fake pods back in the scale-down snapshot, a prioritized slice bound to a TPU
// Slice moves its fake pods onto an idle slice and nothing scales down.
//
// The order is guarded by TestBuildScaleDownComparersOrdering.
func buildScaleDownComparers(priorityParser *scaledownpriority.TaintParser, provider GkeCloudProvider, clusterSnapshot clustersnapshot.ClusterSnapshot, ccLister npc_lister.Lister, deleteOptions options.NodeDeleteOptions, drainabilityRules rules.Rules, previousCandidates *previouscandidates.PreviousCandidates) []scaledowncandidates.CandidatesComparer {
	var comparers []scaledowncandidates.CandidatesComparer
	if priorityParser.Enabled() {
		comparers = append(comparers, scaledownpriority.NewSorting(priorityParser, provider, clusterSnapshot))
	}
	return append(comparers,
		emptycandidates.NewEmptySortingProcessor(emptycandidates.NewNodeInfoGetter(clusterSnapshot), deleteOptions, drainabilityRules),
		previousCandidates,
		npc_processors.NewCrdScaleDownSortingProcessor(ccLister, provider),
	)
}

func (b *Builder) setUpProcessors(
	context ctx.Context,
	manager ctrl.Manager,
	caVersion version.Version,
	optionsTracker *optstracking.OptionsTracker,
	options *internalopts.AutoscalingOptions,
	kubeConfig *rest.Config,
	kubeClient kube_client.Interface,
	httpClient *http.Client,
	provider GkeCloudProvider,
	backoff gke_backoff.CompositeBackoff,
	fetcher kubernetes_util.UpdateInfoFetcher,
	customResourcesProcessor customresources.CustomResourcesProcessor,
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	reservationsPuller *gceclient.ReservationsPuller,
	defragProcessor **defrag_processor.Processor,
	capacitybufferPodsRegistry *fakepods.Registry,
	clusterScaleToZeroProcessor internal_processors.ScaleToZeroProcessor,
	ossProvReqInjector *provreq.ProvisioningRequestPodsInjector,
	ccLister npc_lister.Lister,
	deleteOptions options.NodeDeleteOptions,
	drainabilityRules rules.Rules,
	autoscalingKubeClients *context.AutoscalingKubeClients,
	matcher networking.Matcher,
	informerFactory informers.SharedInformerFactory,
	gkeReserved *gke.GkeReserved,
	systemLabelPatterns []string,
	systemPodsClassifier systempods.Classifier,
	metricsFilter filter.MetricsFilter,
	nodeSizeRecommender ekvms_recommender.NodeSizeRecommender,
	experimentsManager experiments.Manager,
	prClient *provreqclient.ProvisioningRequestClient,
	prCache *provreqcache.QueuedProvisioningCache,
	provreqProcessor pods.PodListProcessor,
	resizableVmAutoprovisioningProvider *ekvms_providers.ResizableVmAutoprovisioningProvider,
	lookaheadBufferStrategyProvider *lookaheadbuffer_strategy.Provider,
	reservationBlocksPuller *reservations.BlocksPuller,
	instanceAvailabilityProvider instanceavailability.Provider,
	flexAdvisorShardProcessor *flexadvisor.ShardProcessor,
	resourcePolicyPuller placement.ResourcePolicyPuller,
	resizableVmCustomThresholdsProvider ekvms_customthresholds.CustomThresholdsProvider,
	churnTrackerConfigProvider ekvms_churntracker.ConfigProvider,
	snowflakeWatcher nodesnowflake.Watcher,
	nodeQuotaWatcher nodequota.Watcher,
	eventLogger visibility.EventLogger,
	updatesCh chan npc_status.UpdateMessage,
	minCapacityObserver npc_processors.MinCapacityObserver,
	minQuotasTrackerFactory *resourcequotas.TrackerFactory,
	minQuotasNodeFilter resourcequotas.NodeFilter,
	scaleUpLimiterTracker flexadvisor.ScaleUpLimiterTracker,
	psObserver *podstate.PodStateObserver) (*processors.AutoscalingProcessors, error) {

	allowlistedSystemLabelsMatcher, err := labels.NewMatcher(systemLabelPatterns)
	if err != nil {
		return nil, fmt.Errorf("failed to create system labels matcher: %v", err)
	}

	limitProvider := calculator.NewResizeLimitProvider(provider)
	limitProvider.RegisterConfigs(internalmetrics.Metrics, *options)
	resizeCalculator := calculator.New(vmreservation.New(gkeReserved, options.DefaultReservedResourcesV2Enabled), provider, options.IsClusterUsingDPV1, limitProvider)
	autoscalingProcessors := processors.DefaultProcessors(options.AutoscalingOptions)

	scaleDownPriorityParser := scaledownpriority.NewTaintParser(options.ScaleDownPriorityTaintKey, autoscalingKubeClients.Recorder)
	if scaleDownPriorityParser.Enabled() {
		klog.Infof("Scale-down priority enabled with taint key %q", options.ScaleDownPriorityTaintKey)
	}

	// Insert the ShortLivedUpgradeNodeInfoProvider right after MixedTemplateNodeInfoProvider, which provides the initial nodeInfos.
	// As such, if needed, the nodeInfos will be replaced right at the beginning and they will go through
	// all the other nodeInfoProvider processors.
	autoscalingProcessors.TemplateNodeInfoProvider =
		oss_nodeinfosprovider.NewCustomAnnotationNodeInfoProvider(
			pr_processors.NewShortLivedUpgradeNodeInfoProvider(
				oss_nodeinfosprovider.NewMixedTemplateNodeInfoProvider(&options.NodeInfoCacheExpireTime, options.ForceDaemonSets)))

	scaleUpProcessorChain := utils_processors.NewScaleUpStatusChainProcessor()

	capacitybufferClient := b.capacityBufferClient
	var cbFakePodStateObserver *cbmetrics.FakePodStateObserver

	cbEnabled := options.CapacitybufferControllerEnabled || options.CapacitybufferPodInjectionEnabled
	if cbEnabled && capacitybufferClient == nil {
		var err error
		capacitybufferClient, err = capacitybuffers.NewCapacityBufferClientIfCRDPresent(kubeClient, manager)
		if err != nil {
			capacitybufferClient = nil
		}
	}
	cbReady := cbEnabled && capacitybufferClient != nil

	if options.CapacitybufferControllerEnabled && cbReady {
		var fakePodsResolver fakepods.Resolver
		if options.CapacityBufferPodDryRunEnabled {
			fakePodsResolver = fakepods.NewDryRunResolver(kubeClient)
		} else {
			fakePodsResolver = fakepods.NewDefaultingResolver()
		}
		if err := capacitybuffers.InitializeAndRunBufferController(context, manager, capacitybufferClient, fakePodsResolver, ccLister, options.AutopilotEnabled, options.CSNEnabled); err != nil {
			return nil, fmt.Errorf("failed to initialize and run Capacity Buffer controller: %w", err)
		}
	}

	if cbReady {
		// Add CapacityBuffer types to the default scheme for event recording.
		if err := cbv1beta1.AddToScheme(scheme.Scheme); err != nil {
			klog.Warningf("Failed to add CapacityBuffer (v1beta1) to scheme: %v", err)
		}
	}

	if options.CapacitybufferPodInjectionEnabled && cbReady {
		cbFakePodStateObserver = cbmetrics.NewFakePodStateObserver(systemPodsClassifier, internalmetrics.Metrics, capacitybufferPodsRegistry, clock.RealClock{}, true)
		if err := scaleUpProcessorChain.AddProcessor(cbFakePodStateObserver); err != nil {
			return nil, err
		}
		if err := scaleUpProcessorChain.AddProcessor(cbprocessors.NewFakePodsScaleUpStatusProcessor(capacitybufferPodsRegistry)); err != nil {
			return nil, err
		}
	}

	// FakePodsScaleUpStatusProcessor processor needs to be the first processor in the chain as it filters out fake pods from
	// Scale Up status so that we don't emit events, visibility logs, ..etc for them.
	var podInjectionBackoffRegistry *podinjectionbackoff.ControllerRegistry
	if options.ProactiveScaleupEnabled {
		podInjectionBackoffRegistry = podinjectionbackoff.NewFakePodControllerRegistry()
		if err := scaleUpProcessorChain.AddProcessor(podinjection.NewFakePodsScaleUpStatusProcessor(podInjectionBackoffRegistry)); err != nil {
			return nil, err
		}
	}

	scaleDownProcessorChain := new(utils.ScaleDownStatusChainProcessor)
	podStatusAggregator := metrics_processors.NewPodStatusAggregator()

	var crPodListProcessor *cr_processors.CapacityRequestPodListProcessor
	eventingScaleUpStatusProcessor := status.NewDefaultScaleUpStatusProcessor()
	optionalInternalEventingScaleUpProcessor := scaleup_processors.NewInternalEventingScaleUpStatusProcessor()
	if options.UseCapacityRequests {
		klog.Infof("Enabling capacity-requests")
		if podListProcessor, scaleUpProcessor, crState, ok := initCapacityRequestProcessors(context, kubeConfig); ok {
			optionalInternalEventingScaleUpProcessor.EnableCapacityReqProcessing(crState)
			if err := scaleUpProcessorChain.AddProcessor(scaleUpProcessor); err != nil {
				return nil, err
			}
			crPodListProcessor = podListProcessor
			eventingScaleUpStatusProcessor = optionalInternalEventingScaleUpProcessor
		}
	}
	var (
		prPodListProcessor *pr_processors.ProvisioningRequestPodListProcessor
		prPodsFilter       *pr_processors.ProvisioningRequestPodsFilter
	)
	if options.ProvisioningRequestEnabled {
		klog.Infof("Enabling provisioning-requests")
		optionalInternalEventingScaleUpProcessor.EnableProvReqProcessing()
		if err := scaleUpProcessorChain.AddProcessor(pr_processors.NewProvisioningRequestScaleUpStatusProcessor()); err != nil {
			return nil, err
		}
		eventingScaleUpStatusProcessor = optionalInternalEventingScaleUpProcessor
		prPodListProcessor = pr_processors.NewProvisioningRequestPodListProcessor(prCache, ossProvReqInjector, experimentsManager)
		prPodsFilter = pr_processors.NewProvisioningRequestPodsFilter(prClient, options.ScanInterval)
	} else {
		// Even when ProvisioningRequests are disabled (e.g. on a non-default CA
		// shard), pods consuming a ProvisioningRequest must still be filtered out
		// so they never trigger regular scale-up.
		prPodsFilter = pr_processors.NewDisabledProvisioningRequestPodsFilter(options.ScanInterval)
	}
	if err := scaleUpProcessorChain.AddProcessor(eventingScaleUpStatusProcessor); err != nil {
		return nil, err
	}

	var (
		edpNodeTaintingProcessor *edps.UpgradeNodeTaintingProcessor
		edpMetrics               *edps.Metrics
	)

	podSharder := podsharding.NewGkePodSharder(provider, options.CSNEnabled, allowlistedSystemLabelsMatcher, options.GCEFlexAdvisorEnabled, experimentsManager)
	var podShardProcessor podsharding.ShardProcessor
	if flexAdvisorShardProcessor != nil {
		podShardProcessor = flexAdvisorShardProcessor
	}
	if options.GCEFlexAdvisorEnabled {
		if err := scaleUpProcessorChain.AddProcessor(flexadvisor.NewScaleUpStatusProcessor(instanceAvailabilityProvider, ccLister, experimentsManager)); err != nil {
			return nil, err
		}
	}
	podShardSelector := podsharding.NewLruPodShardSelector(podShardProcessor)
	podShardFilter := podsharding.NewPredicatePodShardFilter(ccLister, options.CSNEnabled)
	podShardingProcessor := podsharding.NewPodShardingProcessor(podSharder, podShardSelector, podShardFilter)

	snowflakeBlockedMigsSource := nodesnowflake.NewBlockedMigsSource(provider, snowflakeWatcher)
	snowflakeBlockedMigsSource.Run(context)
	blockedMigsSources := []scaleblocking.BlockedMigsSource{
		bluegreen.NewBlockedMigsSource(provider),
		snowflakeBlockedMigsSource,
	}

	// Extended Duration Pods processors are registered unconditionally at
	// startup (not gated by options.AutopilotEnabled or
	// ExtendedDurationPodsOnManagedNodesMinCAVersionFlag) because:
	//   1. They are needed in both pure Autopilot clusters and Standard
	//      clusters with Autopilot-managed node pools
	//      (go/edp-on-gke-managed-nodes).
	//   2. Experiment flags are refreshed dynamically at runtime from a
	//      ConfigMap, while processor registration happens once at startup.
	//   3. If the feature flag is rolled back while managed EDP node pools
	//      still exist, keeping upgrade blocking, tainting, and scale-down
	//      protection active ensures already-running EDP pods drain safely.
	// Each processor checks the EDP marker and IsSupportedNodeGroup /
	// isEdpSupportedNode at runtime, so it is a no-op on non-EDP and
	// unmanaged Standard node pools.
	klog.Infof("Enabling Mig Blocking Source for Extended Duration Pods")
	blockedMigsSources = append(blockedMigsSources, edps.NewBlockedMigsSource(provider))

	blockedMigsSources = append(blockedMigsSources, tpu.NewBlockedMigsSource(provider))

	// FlexStart BlockedMigsSource blocks scale ups only when `FlexStartNonQueuedEnabledFlag` experiment is disabled
	// to safely disable broken/incomplete scale up path for Flex Start Non-Queued (FSNQ) node pools.
	blockedMigsSources = append(blockedMigsSources, flexstart.NewBlockedMigsSource(provider, experimentsManager))

	// BulkMig BlockedMigsSource blocks scale ups for FSNQ Bulk Migs if FlexStartNonQueuedBulkMigs is disabled
	blockedMigsSources = append(blockedMigsSources, bulkmig.NewBlockedMigsSource(provider, experimentsManager))

	scaleBlockingProcessor := scaleblocking.NewProcessor(provider, blockedMigsSources)
	scaleDownNodeProcessors := []nodes.ScaleDownNodeProcessor{
		nodes.NewPreFilteringScaleDownNodeProcessor(),
		// scaleBlockingProcessor expects only autoscaled nodes, so it should be kept after PreFilteringScaleDownNodeProcessor.
		scaleBlockingProcessor,
	}
	if options.ProvisioningRequestEnabled {
		if prScaleDownNodeProcessor, enabled := pr_processors.NewProvisioningRequestScaleDownNodeProcessor(provider, options.NodeGroupDefaults.ScaleDownUnneededTime); enabled {
			scaleDownNodeProcessors = append(scaleDownNodeProcessors, prScaleDownNodeProcessor)
		}
	}
	scaleDownNodeProcessors = append(scaleDownNodeProcessors, internal_processors.NewSurgeUpgradeScaleDownNodeProcessor(fetcher))

	// Nodes hosting gang-scheduled pods are protected from scale-down, and
	// from the defrag plugins that did not opt in to disrupting gangs.
	var defragKubeClient ctrlclient.Client
	if options.PodGroupSupportEnabled && manager != nil {
		// Register the PodGroup informer now, so that it syncs at manager
		// startup along with the others instead of on first use mid-iteration,
		// and so that a cluster not serving the API is reported at startup.
		// The cache is not running yet, so this must not block.
		if _, err := manager.GetCache().GetInformer(context, &schedulingv1beta1.PodGroup{}, cache.BlockUntilSynced(false)); err != nil {
			klog.Errorf("PodGroup support is enabled, but PodGroups cannot be watched; nodes hosting gang pods will not be protected from scale-down or defrag: %v", err)
		} else {
			defragKubeClient = manager.GetClient()
			scaleDownNodeProcessors = append(scaleDownNodeProcessors, gang.NewScaleDownNodeProcessor(defragKubeClient))
		}
	}

	// Registered unconditionally on all clusters for the same reasons as
	// the EDP BlockedMigsSource above (dynamic flag evaluation, pure
	// Autopilot coverage, and rollback safety for existing managed pools).
	klog.Info("Enabling extended duration pods scale down processor")
	scaleDownNodeProcessors = append(scaleDownNodeProcessors, edps.NewScaleDownProcessor())
	edpNodeTaintingProcessor = edps.NewUpgradeNodeTaintingProcessor(options.ExtendedDurationPodsUpgradeNodesTaintPerLoop)
	edpMetrics = edps.NewEdpMetrics()

	sdCandidatesSorting := previouscandidates.NewPreviousCandidates()
	autoscalingProcessors.ScaleDownCandidatesNotifier.Register(sdCandidatesSorting)
	scaleDownComparers := buildScaleDownComparers(scaleDownPriorityParser, provider, clusterSnapshot, ccLister, deleteOptions, drainabilityRules, sdCandidatesSorting)

	var ekvmsProcessor *ekvms_processor.ScaleUpNodeProcessor
	var resizableVmManager ekvms_operationtracker.Manager
	var resizableMachineTypesProvider internalcfg.Provider[sets.Set[string]]
	var lookaheadPodsInjectionProcessor *lookaheadbuffer_processor.LookaheadPodInjectionProcessor

	if options.EkvmsFixerEnabled {
		resizableVmBackoffManager := ekvms_backoff.NewManager(provider, resizableVmCustomThresholdsProvider)
		nodeStateManager := ekvms_operationtracker.NewNodeStateManager(provider, nodeSizeRecommender, resizableVmBackoffManager, resizeCalculator, clock.RealClock{})
		opTracker := ekvms_operationtracker.New(kubeClient, informerFactory, provider, nodeStateManager, internalmetrics.Metrics, resizeCalculator, options.EkvmsConcurrentResizeWorkers, options.EkvmsFixerEnabled, options.EkvmsFixerInterval, optionsTracker)
		resizableVmManager = ekvms_operationtracker.NewManager(provider, opTracker, resizeCalculator, nodeSizeRecommender, internalmetrics.Metrics, nodeStateManager)

		// ResizableVmAutoprovisioningProvider needs to know the NodesCount
		// and ResizableVmAutoprovisioningProvider is defined in buildAutoscaler to be sent to gkeManager
		// So we had to use a callback function to register the NodesCountProvider to ResizableVmAutoprovisioningProvider.
		resizableVmAutoprovisioningProvider.RegisterNodesCountProvider(resizableVmManager)

		// laChurnTracker records per-node lookahead history (updated by the EK scale-up processor)
		// and lookahead churn events (recorded by the churn scale-down status processor).
		laChurnTracker := ekvms_churntracker.NewChurnTracker(churnTrackerConfigProvider, provider.MachineConfigProvider(), systemPodsClassifier, internalmetrics.Metrics, clock.RealClock{})
		laActivityTracker := activity.NewTracker(lookaheadBufferStrategyProvider, provider, systemPodsClassifier, ccLister, taints.NewTaintConfig(options.AutoscalingOptions), clock.RealClock{})
		scaleDownProcessorChain.AddProcessor(ekvms_churntracker.NewChurnScaleDownStatusProcessor(laChurnTracker))
		if err := scaleUpProcessorChain.AddProcessor(activity.NewScaleUpStatusProcessor(laActivityTracker)); err != nil {
			return nil, err
		}

		// Scale Up and Scale Down processors will be added by default but will be executed only if resize is enabled
		npcCrdBackoff := gke_backoff.GetNpcCrdBackoff(backoff)
		ekvmsProcessor = ekvms_processor.NewScaleUpNodeProcessor(provider, resizableVmManager, resizeCalculator, internalmetrics.Metrics, npcCrdBackoff, ccLister, resizableVmCustomThresholdsProvider, laChurnTracker, optionsTracker, laActivityTracker)

		downsizeConfigFlags := map[string]string{
			machinetypes.EK.Name():  options.EkDownsizeConfig,
			machinetypes.E4A.Name(): options.E4aDownsizeConfig,
			machinetypes.E4.Name():  options.E4DownsizeConfig,
		}
		downsizeExperimentFlags := map[string]string{
			machinetypes.EK.Name():  experiments.EkDownsizeConfigFlag,
			machinetypes.E4A.Name(): experiments.E4aDownsizeConfigFlag,
			machinetypes.E4.Name():  experiments.E4DownsizeConfigFlag,
		}
		configProvider := ekvms_processor.NewDownsizeConfigProvider(provider.MachineConfigProvider(), experimentsManager, downsizeConfigFlags, downsizeExperimentFlags)
		scaleDownNodeProcessors = append(scaleDownNodeProcessors, ekvms_processor.NewScaleDownNodeProcessor(provider.MachineConfigProvider(), resizableVmManager, experimentsManager, fetcher, configProvider, resizeCalculator, systemPodsClassifier, internalmetrics.Metrics, clock.RealClock{}))
		scaleDownNodeProcessors = append(scaleDownNodeProcessors, lookaheadbuffer_processor.NewScaleDownNodeProcessor(provider.MachineConfigProvider(), experimentsManager))

		machineTypeFlags := map[string]string{
			machinetypes.EK.Name():  options.EkMachineTypes,
			machinetypes.E4A.Name(): options.E4aMachineTypes,
			machinetypes.E4.Name():  options.E4MachineTypes,
		}
		experimentFlags := map[string]string{
			machinetypes.EK.Name():  experiments.EkMachineTypesFlag,
			machinetypes.E4A.Name(): experiments.E4aMachineTypesFlag,
			machinetypes.E4.Name():  experiments.E4MachineTypesFlag,
		}
		resizableMachineTypesProvider = ekvms_providers.NewAllResizableMachineTypesProvider(provider.MachineConfigProvider(), experimentsManager, machineTypeFlags, experimentFlags)

		laDecayController := activity.NewDecayController(laActivityTracker, provider, internalmetrics.Metrics, clock.RealClock{})
		laPodProvider := lookaheadbuffer.NewPodProvider(provider, clock.RealClock{})
		laWorkloadSeparationsConfigFlags := map[string]int{
			machinetypes.EK.Name():  options.EkLookaheadMaxWorkloadSeparations,
			machinetypes.E4A.Name(): options.E4aLookaheadMaxWorkloadSeparations,
			machinetypes.E4.Name():  options.E4LookaheadMaxWorkloadSeparations,
		}
		laWorkloadSeparationsExperimentFlags := map[string]string{
			machinetypes.EK.Name():  experiments.EkLookaheadMaxWorkloadSeparationsFlag,
			machinetypes.E4A.Name(): experiments.E4aLookaheadMaxWorkloadSeparationsFlag,
			machinetypes.E4.Name():  experiments.E4LookaheadMaxWorkloadSeparationsFlag,
		}
		emptyClusterEligibility := lookaheadbuffer_processor.NewEmptyClusterEligibilityChecker(
			machineselection.Selector{CloudProvider: provider, ExperimentsManager: experimentsManager},
			systemPodsClassifier,
			ccLister,
			options.MultitenancyEnabled,
		)
		lookaheadPodsInjectionProcessor = lookaheadbuffer_processor.NewLookaheadPodInjectionProcessor(lookaheadbuffer_processor.PodInjectionConfig{
			PodProvider:             laPodProvider,
			StrategyProvider:        lookaheadBufferStrategyProvider,
			Limiter:                 lookaheadbuffer_processor.NewWorkloadSeparationLimiter(experimentsManager, laWorkloadSeparationsConfigFlags, laWorkloadSeparationsExperimentFlags, caVersion),
			CloudProvider:           provider,
			SystemPodsClassifier:    systemPodsClassifier,
			CCCLister:               ccLister,
			Calculator:              resizeCalculator,
			Metrics:                 internalmetrics.Metrics,
			ChurnTracker:            laChurnTracker,
			EmptyClusterEligibility: emptyClusterEligibility,
			OptionsTracker:          optionsTracker,
			ActivityTracker:         laActivityTracker,
			DecayController:         laDecayController,
		})

		preemptionReconciler := preemption.NewReconciler(kubeClient, informerFactory, provider, optionsTracker, resizableVmManager)

		go resizableVmBackoffManager.Run(context)
		go resizableVmManager.Run(context)
		go resizableVmAutoprovisioningProvider.Run(context)
		go preemptionReconciler.Run(context)
	}

	if options.ScaleDownDelayTypeLocal {
		sdp := scaledowncandidates.NewScaleDownCandidatesDelayProcessor()
		autoscalingProcessors.ScaleStateNotifier.Register(sdp)
		scaleDownNodeProcessors = append(scaleDownNodeProcessors, sdp)
	}

	if len(scaleDownComparers) > 0 {
		// TODO(b/322309995): Use scaledowncandidates.combinedScaleDownCandidatesProcessor.
		sortingProcessor := scaledowncandidates.NewScaleDownCandidatesSortingProcessor(scaleDownComparers)
		scaleDownNodeProcessors = append(scaleDownNodeProcessors, sortingProcessor)
	}

	autoscalingProcessors.ScaleDownNodeProcessor = scaledown.NewGkeInternalAutoscalingScaleDownNodeProcessor(scaleDownNodeProcessors)

	vizAutoscalingStatusProcessor, vizScaleUpStatusProcessor, vizScaleDownStatusProcessor, err := initVisibilityProcessors(*options, provider, eventLogger, scaleUpLimiterTracker)
	if err != nil {
		return nil, err
	}
	scaleDownProcessorChain.AddProcessor(vizScaleDownStatusProcessor)
	if err := scaleUpProcessorChain.AddProcessor(vizScaleUpStatusProcessor); err != nil {
		return nil, err
	}

	unhelpablePodTracker := unhelpable.NewUnhelpablePodTracker()
	sharedFairnessManager := fairness.NewSharedEnforcerManager(options.MaxLoopsBeforeAdmission, unhelpablePodTracker)

	var csnPodsInjectionProcessor *cbprocessors.CapacityBufferPodListProcessor
	var csnNodeReconciliationProcessor *csn_processors.NodeReconciliationProcessor
	var csnBufferConsumptionProcessor *csn_processors.BufferConsumptionProcessor
	var csnCSNPodsLifecycleProcessor *csn_processors.CSNPodsLifecycleProcessor
	var csnNodeController *nodecontroller.CSNNodeController
	// Only set when the controller is created. A nil *CSNNodeController in the
	// interface is not == nil, so the defrag plugins would call methods on it.
	var csnFailedNodeProvider defrag_plugins_config.CSNFailedNodeProvider
	if options.CSNEnabled && cbReady {
		nodeBasedBackoff := csn_backoff.NewNodeBasedExponentialBackoff(options.CSNInitialNodeBackoffDuration, options.CSNMaxNodeBackoffDuration, options.CSNNodeBackoffResetTimeout, options.CSNNodeBackoffUseJitter)
		csnBackoff := csn_backoff.NewCSNCompositeBackoff(backoff, nodeBasedBackoff)
		csnPodsInjectionProcessor = cbprocessors.NewCapacityBufferPodListProcessor(capacitybufferClient, []string{capacitybuffers.ColdProvisioningStrategy}, capacitybufferPodsRegistry, true)
		csnEventRecorder := nodecontroller.NewEventRecorder(context, kubeClient)
		csnNodeController = nodecontroller.NewCSNNodeController(informerFactory, kubeClient, provider, experimentsManager, csnBackoff, csnEventRecorder)
		csnFailedNodeProvider = csnNodeController
		go csnNodeController.Run(context)
		csnNodeReconciliationProcessor = csn_processors.NewNodeReconciliationProcessor(csnNodeController, provider, experimentsManager)
		csnBufferConsumptionProcessor = csn_processors.NewBufferConsumptionProcessor(csnNodeController, experimentsManager, unhelpablePodTracker)
		csnCSNPodsLifecycleProcessor = csn_processors.NewCSNPodsLifecycleProcessor(csnNodeController, csnPodsInjectionProcessor, cbFakePodStateObserver, capacitybufferPodsRegistry, options.CSNDefaultRefreshFrequency, experimentsManager)
		if err := scaleUpProcessorChain.AddProcessor(csn_processors.NewCSNScaleUpStatusProcessor(capacitybufferPodsRegistry, experimentsManager)); err != nil {
			return nil, err
		}
	}

	// Shared by the scale-down set processors and defrag.
	minCapacityProcessor := scaledown.NewComputeClassMinCapacityProcessor(ccLister, experimentsManager, minQuotasNodeFilter, scaleDownPriorityParser)

	var cccMinCapacityProcessor *npc_processors.MinCapacityPodListProcessor
	if options.EnableComputeClassMinCapacity {
		cccMinCapacityProcessor = npc_processors.NewMinCapacityPodListProcessor(ccLister, sharedFairnessManager.CreateEnforcer(npc_processors.MinCapacityPodListProcessorName), experimentsManager, minQuotasNodeFilter, options.ScaleDownBlockingNodeLabels)
	}

	if options.DefragEnabled {
		defragConfig := defrag_processor.Config{
			CandidateLimit:   options.DefragCandidateLimit,
			MaxDelay:         options.DefragMaxDelay,
			ScaleUpTimeout:   options.DefragScaleUpTimeout,
			ScaleDownTimeout: options.DefragScaleDownTimeout,
			ScaleDownDelay:   options.DefragScaleDownDelay,
			// The only reader of the block reasons is the config drift
			// reporter below, so the flag that enables it also decides whether
			// defrag pays for recording them.
			RecordBlockReasons:    options.ComputeClassConfigDriftReporting,
			EnableScaleDownFilter: options.EnableComputeClassMinCapacity,
		}
		pluginsConfig := defrag_plugins_config.New(defrag_plugins_config.Options{
			MaxCandidateNodeCount: options.DefragCandidateNodeLimit,
			NPCLister:             ccLister,
			Provider:              provider,
			Autopilot:             options.AutopilotEnabled,
			ResizableVmManager:    resizableVmManager,
			CSNFailedNodeProvider: csnFailedNodeProvider,
			ExperimentsManager:    experimentsManager,
		})
		plugins, err := defrag_plugins.BuildPlugins(strings.Split(options.DefragPlugins, ","), pluginsConfig)
		if err != nil {
			return nil, err
		}
		*defragProcessor = defrag_processor.NewProcessor(defrag_processor.Options{
			ScaleDownNodeProcessor:   scaledown.NewDefragScaleDownNodeProcessor(scaleDownNodeProcessors),
			ScaleDownStatusProcessor: scaleDownProcessorChain,
			DeleteOptions:            deleteOptions,
			DrainabilityRules:        drainabilityRules,
			Config:                   defragConfig,
			Plugins:                  plugins,
			ExperimentsManager:       experimentsManager,
			FairnessEnforcer:         sharedFairnessManager.CreateEnforcer(defrag_processor.DefragProcessorName),
			MinQuotasTrackerFactory:  minQuotasTrackerFactory,
			CcLister:                 ccLister,
			ScaleDownNodesFilter:     minCapacityProcessor,
			MinCapacityPodPlacer:     cccMinCapacityProcessor,
			KubeClient:               defragKubeClient,
		})
	}
	var quotaProcessor *nodequota_processor.NodeQuotaProcessor
	if nodeQuotaWatcher != nil {
		quotaProcessor = nodequota_processor.NewNodeQuotaProcessor(nodeQuotaWatcher)
		// HACK: node quota is updated after the loop; set the value explicitly for the first loop
		// note that this is actually most likely going to be 0 (no quota) after master is (re)created
		// as it may take a while for quota file to be updated.
		options.MaxNodesTotal = nodeQuotaWatcher.GetNodeQuota()
		go nodeQuotaWatcher.Run(context)
	}

	var cbPodInjectionProcessor *cbprocessors.CapacityBufferPodListProcessor
	var cbAutoscalingStatusProcessor *cbprocessors.CapacityBufferAutoscalingStatusProcessor
	if options.CapacitybufferPodInjectionEnabled && cbReady {
		cbPodInjectionProcessor = cbprocessors.NewCapacityBufferPodListProcessor(capacitybufferClient, []string{capacitybuffer.ActiveProvisioningStrategy}, capacitybufferPodsRegistry, true)
		if options.CapacityBufferReadyReplicasEnabled {
			readyReplicasController := controller.NewReadyReplicasController(manager.GetClient())
			if err := readyReplicasController.SetupWithManager(manager); err != nil {
				return nil, fmt.Errorf("failed to setup CapacityBuffer ReadyReplicas controller: %w", err)
			}
			cbAutoscalingStatusProcessor = cbprocessors.NewCapacityBufferAutoscalingStatusProcessor(readyReplicasController, capacitybufferPodsRegistry)
		}
	}

	var podInjectionProcessor *podinjection.PodInjectionPodListProcessor
	var enforceFakePodsLimitProcessor *podinjection.EnforceInjectedPodsLimitProcessor
	if options.ProactiveScaleupEnabled {
		podInjectionProcessor = podinjection.NewPodInjectionPodListProcessor(podInjectionBackoffRegistry)
		enforceFakePodsLimitProcessor = podinjection.NewEnforceInjectedPodsLimitProcessor(options.PodInjectionLimit)
	}

	if options.MetricsPerCccEnabled && options.ScaleUpPerCccMetricsEnabled {
		autoscalingProcessors.ScaleStateNotifier.Register(metricsccc.NewNodeGroupChangePerCCCMetricsProducer(ccLister))
	}

	ptsDomainDiscoveries := []podtopologyspread.PTSDomainDiscovery{
		podtopologyspread.NewCCCDomainDiscovery(experimentsManager, ccLister),
		podtopologyspread.NewZonalDomainDiscovery(experimentsManager, provider),
		// Node Based DD should be the last processor as it is supposed to work only for the PTS domains for which we do not have a dedicated processor.
		podtopologyspread.NewNodeBasedDomainDiscovery(experimentsManager, clusterSnapshot, provider),
	}
	podTopologySpreadProcessor := podtopologyspread.NewPodTopologySpreadProcessor(ptsDomainDiscoveries, unhelpablePodTracker)
	capacityBufferMetricsProcessor := initCapacityBufferMetricsProcessor(experimentsManager, capacitybufferClient, capacitybufferPodsRegistry, options.CapacitybufferPodInjectionEnabled && cbReady)

	var flexAdvisorPodListProcessor *flexadvisor.PodListProcessor
	if options.GCEFlexAdvisorEnabled {
		flexAdvisorPodListProcessor = flexadvisor.NewPodListProcessor(instanceAvailabilityProvider, ccLister, experimentsManager)
	}

	var cccPodFilter *npc_processors.CccAnnotationPodFilter
	if len(options.AutoscalerNames) > 0 {
		cccPodFilter = npc_processors.NewCccAnnotationPodFilter(ccLister)
	}

	pvcLister := informerFactory.Core().V1().PersistentVolumeClaims().Lister()
	scLister := informerFactory.Storage().V1().StorageClasses().Lister()
	pvLister := informerFactory.Core().V1().PersistentVolumes().Lister()
	storageNodeAffinityProcessor := internal_processors.NewStorageNodeAffinityPodListProcessor(pvcLister, scLister, pvLister, ccLister, experimentsManager)

	autoscalingProcessors.PodListProcessor =
		internal_processors.NewGkeInternalPodListProcessor(crPodListProcessor, prPodListProcessor, prPodsFilter, ekvmsProcessor, podStatusAggregator, podShardingProcessor, clusterScaleToZeroProcessor, *defragProcessor, podInjectionProcessor, provreqProcessor, enforceFakePodsLimitProcessor, lookaheadPodsInjectionProcessor, psObserver, podTopologySpreadProcessor, flexAdvisorPodListProcessor, cbPodInjectionProcessor, csnNodeReconciliationProcessor, csnBufferConsumptionProcessor, csnCSNPodsLifecycleProcessor, capacityBufferMetricsProcessor, cbFakePodStateObserver, cccMinCapacityProcessor, cccPodFilter, storageNodeAffinityProcessor, sharedFairnessManager, experimentsManager)

	autoscalingProcessors.ScaleStateNotifier.Register(metrics_processors.NewMetricsFilterScaleUpProcessor(metricsFilter))

	autoscalingProcessors.ActionableClusterProcessor = internal_processors.NewGkeEmptyClusterProcessor()

	var crdStatusHistoryProcessor *history.AutoscalingStatusHistoryProcessor
	var crdResourcesReportingProcessor *npc_status.CrdResourceReportingProcessor
	var crdConfigDriftProcessor *npc_status.ConfigDriftReportingProcessor
	if options.EnhancedCrdStatusReporting && updatesCh != nil {
		sharedScaleUpData := history.NewScaleUpData()
		crdHistoryProcessor := history.NewScaleUpStatusHistoryProcessor(ccLister, provider, sharedScaleUpData, updatesCh, minCapacityObserver, experimentsManager)
		crdResourcesReportingProcessor = npc_status.NewCrdResourceReportingProcessor(ccLister, updatesCh, computeclass.NewMatcher(ccLister, provider), experimentsManager)
		if err := scaleUpProcessorChain.AddProcessor(crdHistoryProcessor); err != nil {
			return nil, err
		}
		crdStatusHistoryProcessor = history.NewAutoscalingStatusHistoryProcessor(sharedScaleUpData, updatesCh, minCapacityObserver, experimentsManager)

		crdScaleDownHistoryProcessor := history.NewScaleDownStatusHistoryProcessor(ccLister, provider, updatesCh, experimentsManager)
		scaleDownProcessorChain.AddProcessor(crdScaleDownHistoryProcessor)

		// Defrag is what actually migrates drifted nodes, and the reasons it
		// records are the only explanation of why a node is not being migrated.
		// With it disabled there is no migration to report the progress of.
		if options.ComputeClassConfigDriftReporting && options.DefragEnabled {
			crdConfigDriftProcessor = npc_status.NewConfigDriftReportingProcessor(ccLister, updatesCh, computeclass.NewMatcher(ccLister, provider), *defragProcessor, experimentsManager)
		}

		if options.EnableComputeClassScaleDownStatus {
			crdScaleDownBlockedProcessor := history.NewScaleDownBlockedStatusProcessor(ccLister, provider, updatesCh, experimentsManager, options.ScaleDownBlockingNodeLabels)
			scaleDownProcessorChain.AddProcessor(crdScaleDownBlockedProcessor)
		}
	}

	if options.EnableComputeClassMinCapacity {
		// The chain sorts by ProcessorOrder: this runs after ScaleUpStatusHistoryProcessor
		// and before eventing/visibility processors.
		if err := scaleUpProcessorChain.AddProcessor(npc_processors.NewMinCapacityFilteringScaleUpStatusProcessor()); err != nil {
			return nil, err
		}
	}

	var mutationInjector *daemonsetmutation.Injector
	if options.DaemonSetMutationEnabled {
		dryRunResolver := daemonsetmutation.NewDryRunResolver(kubeClient)
		mutationCache := daemonsetmutation.NewMutationCache()
		mutationController := daemonsetmutation.NewController(context, mutationCache, dryRunResolver, informerFactory)
		mutationInjector = daemonsetmutation.NewInjector(mutationCache, mutationController)
		mutationController.Start()
	}

	autoscalingProcessors.AutoscalingStatusProcessor = internal_processors.NewGkeInternalAutoscalingStatusProcessor(quotaProcessor, vizAutoscalingStatusProcessor, edpNodeTaintingProcessor, edpMetrics, crdResourcesReportingProcessor, crdConfigDriftProcessor, crdStatusHistoryProcessor, cbAutoscalingStatusProcessor)

	apNodeGroupListProcessor, apNodeGroupManager := initAutoprovisioningProcessors(optionsTracker, *options, provider, backoff, scaleBlockingProcessor, reservationsPuller, ccLister, matcher, allowlistedSystemLabelsMatcher, experimentsManager, autoscalingKubeClients.ListerRegistry, resizableMachineTypesProvider, reservationBlocksPuller, resourcePolicyPuller, mutationInjector)
	autoscalingProcessors.NodeGroupListProcessor = apNodeGroupListProcessor

	// autoprovisioning.NewSortedNodeGroupListProcessor sorts node groups descending by allocatable CPU.
	autoscalingProcessors.NodeGroupListProcessor = autoprovisioning.NewSortedNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor)
	autoscalingProcessors.NodeGroupManager = apNodeGroupManager

	// Slice of Hardware processor to filter only the smallest size node groups supporting slice of hardware.
	// This ensures that only the smallest machine-shape which can schedule pods will be scaled up.
	if options.AutopilotEnabled {
		processor := sohw_processors.NewNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor)
		autoscalingProcessors.NodeGroupListProcessor = processor
	}

	// Prepares EK nodegroups for binpacking by injecting balloon pods into node infos.
	if options.EkvmsFixerEnabled {
		processor := ekvms_processor.NewNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor, resizeCalculator, resizableMachineTypesProvider, resizableVmAutoprovisioningProvider, provider.MachineConfigProvider())
		autoscalingProcessors.NodeGroupListProcessor = processor
	}

	if !options.AutopilotEnabled {
		processor := csn_processors.NewNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor, experimentsManager)
		autoscalingProcessors.NodeGroupListProcessor = processor
	}

	pr_processor := pr_processors.NewFilterQueuedNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor)
	autoscalingProcessors.NodeGroupListProcessor = pr_processor

	// This processor filters node groups by shard homogeneity before sorting/bucketing.
	shardProcessor := npc_processors.NewShardAwareNodeGroupListProcessor(autoscalingProcessors.NodeGroupListProcessor, ccLister)
	autoscalingProcessors.NodeGroupListProcessor = shardProcessor

	// This processor sorts node groups, a critical step prior to scale-up. To maintain
	// processing order, it's initialized as the final NodeGroupListProcessor.
	npcProcessor := npc_processors.NewNodeGroupListProcessor(ccLister, autoscalingProcessors.NodeGroupListProcessor, internalmetrics.Metrics, provider)
	autoscalingProcessors.NodeGroupListProcessor = npcProcessor

	binpackingLimiters := []binpacking.BinpackingLimiter{autoscalingProcessors.BinpackingLimiter, npcProcessor}

	autoscalingProcessors.BinpackingLimiter = binpacking.NewCombinedLimiter(binpackingLimiters)
	npcCrdScaleUpStatusProcessor := npc_processors.NewCrdScaleUpStatusProcessor(ccLister, provider, internalmetrics.Metrics)
	if err := scaleUpProcessorChain.AddProcessor(npcCrdScaleUpStatusProcessor); err != nil {
		return nil, err
	}
	npcCrdScaleDownStatusProcessor := npc_processors.NewCrdScaleDownStatusProcessor(ccLister, provider, internalmetrics.Metrics)
	scaleDownProcessorChain.AddProcessor(npcCrdScaleDownStatusProcessor)

	if options.AsyncNodeGroupsEnabled {
		autoscalingProcessors.AsyncNodeGroupStateChecker = asyncnodegroups.NewAsyncNapNodeGroupStateChecker()
	}

	autoscalingProcessors.BinpackingLimiter = metricsbinpacking.NewBinpackingMetricsProcessor(autoscalingProcessors.BinpackingLimiter)
	autoscalingProcessors.NodeGroupManager = apNodeGroupManager
	autoscalingProcessors.ScaleDownSetProcessor = nodes.NewCompositeScaleDownSetProcessor(
		buildScaleDownSetProcessors(provider, options, minCapacityProcessor))

	var nodeGroupSetProcessor nodegroupset.NodeGroupSetProcessor
	nodeGroupSetProcessor = &nodegroupset.BalancingNodeGroupSetProcessor{Comparator: internal_processors.IsGkeNodeInfoSimilar}
	nodeGroupSetProcessor = internal_processors.NewNodePoolAwareNodeGroupSetProcessor(nodeGroupSetProcessor)
	locationPolicyBalancers := make(map[gke.LocationPolicyEnum]locationpolicy.Balancer)
	locationPolicyBalancers[gke.LocationPolicyAny] = locationpolicy.NewLocationPolicyAnyBalancer(provider, experimentsManager)
	if options.GCEFlexAdvisorEnabled {
		nodeGroupSetProcessor = flexadvisor.NewScaleUpBalancer(nodeGroupSetProcessor, instanceAvailabilityProvider, ccLister, experimentsManager, true)
		nodeGroupSetProcessor = locationpolicy.NewProcessor(nodeGroupSetProcessor, provider, locationPolicyBalancers, experimentsManager, true, instanceAvailabilityProvider, ccLister)
		nodeGroupSetProcessor = flexadvisor.NewScaleUpBalancer(nodeGroupSetProcessor, instanceAvailabilityProvider, ccLister, experimentsManager, false)
	} else {
		nodeGroupSetProcessor = locationpolicy.NewProcessor(nodeGroupSetProcessor, provider, locationPolicyBalancers, experimentsManager, false, nil, nil)
	}
	nodeGroupSetProcessor = reservations.NewReservationBalancingProcessor(nodeGroupSetProcessor, reservationsPuller, options.GCEOptions.LocalSSDDiskSizeProvider, provider)
	autoscalingProcessors.NodeGroupSetProcessor = internal_processors.NewTotalMaxSizeProcessor(nodeGroupSetProcessor)

	autoscalingProcessors.TemplateNodeInfoProvider = nodeinfosprovider.NewAugmentingNodeInfoProvider(
		autoscalingProcessors.TemplateNodeInfoProvider, options.NodePoolUpdatesEnabled, mutationInjector,
	)

	if options.EnableComputeClassMinCapacity {
		autoscalingProcessors.TemplateNodeInfoProvider = npc_nodeinfosproviders.NewPriorityIdxNodeInfoProvider(
			autoscalingProcessors.TemplateNodeInfoProvider, computeclass.NewMatcher(ccLister, provider), ccLister, experimentsManager,
		)
	}

	autoscalingProcessors.TemplateNodeInfoProvider = csn_processors.NewNodeInfoProvider(
		autoscalingProcessors.TemplateNodeInfoProvider,
		provider,
		experimentsManager,
	)

	if err := scaleUpProcessorChain.AddProcessor(metrics_processors.NewScaleUpStatusMetricsProcessor(podStatusAggregator, metricsFilter, ccLister)); err != nil {
		return nil, err
	}
	if err := scaleUpProcessorChain.AddProcessor(unhelpablePodTracker); err != nil {
		return nil, err
	}
	if err := scaleUpProcessorChain.AddProcessor(psObserver); err != nil {
		return nil, err
	}
	autoscalingProcessors.ScaleUpStatusProcessor = scaleUpProcessorChain
	autoscalingProcessors.ScaleDownStatusProcessor = scaleDownProcessorChain

	nodeAnnotator := nodeannotator.NewNodeAnnotator(kubeClient, autoscalingKubeClients.AllNodeLister(), nodeannotator.Config{})
	cccNodeAnnotationPlugin := computeclass.NewCCCNodeAnnotatorPlugin(ccLister, provider)
	nodeAnnotator.RegisterPlugin(cccNodeAnnotationPlugin)
	if err := nodeAnnotator.Start(context); err != nil {
		return nil, err
	}

	autoscalingProcessors.CustomResourcesProcessor = customResourcesProcessor
	return autoscalingProcessors, nil
}
