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

package processors

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/podlistprocessor"
	cbprocessors "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/podinjection"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	cr_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/processors"
	csn_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/processors"
	defrag_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/processor"
	lookaheadbuffer_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/processor"
	ekvms_processor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/processor"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	cb_metrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/capacitybuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/podstate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podsharding"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podtopologyspread"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/capacitybuffers"
	metrics_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/metrics"
	pr_pods "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/pods"
	pr_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/processors"
	klog "k8s.io/klog/v2"

	cc_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/safeguard"
	podutil "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/pod"

	apiv1 "k8s.io/api/core/v1"
)

// podProcessor filters or transforms the list of unschedulable pods.
type podProcessor interface {
	Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*apiv1.Pod) ([]*apiv1.Pod, error)
}

type ScaleToZeroProcessor interface {
	// Process filters out unschedulablePods if cluster scale-to-0 is triggered.
	// otherPendingPods are pending pods handled by other CA instances: they're
	// only used to decide whether the cluster is empty and are never returned.
	Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods, otherPendingPods []*apiv1.Pod) ([]*apiv1.Pod, error)
	Drainable(drainContext *drainability.DrainContext, pod *apiv1.Pod, node *framework.NodeInfo) drainability.Status
	Name() string
}

type DefragProcessor interface {
	podProcessor
	DefragPickedCandidate() bool
	CleanUp()
}

// fairnessLoopStarter starts a new loop of the fairness enforcer shared by the
// defrag and ComputeClass min capacity processors.
type fairnessLoopStarter interface {
	StartLoop()
}

// GkeInternalPodListProcessor is a PodListProcessor used in gke internal CA.
type GkeInternalPodListProcessor struct {
	crProcessor                    *cr_processors.CapacityRequestPodListProcessor
	prProcessor                    *pr_processors.ProvisioningRequestPodListProcessor
	prPodsFilter                   *pr_processors.ProvisioningRequestPodsFilter
	defaultPodListerProcessor      pods.PodListProcessor
	ekvmsProcessor                 *ekvms_processor.ScaleUpNodeProcessor
	podStatusAggregator            *metrics_processors.PodStatusAggregator
	podShardingProcessor           *podsharding.PodShardingProcessor
	scaleToZeroProcessor           ScaleToZeroProcessor
	defragProcessor                DefragProcessor
	podInjectionProcessor          *podinjection.PodInjectionPodListProcessor
	ossProvReqPodsInjector         pods.PodListProcessor
	enforceFakePodsLimitProcessor  *podinjection.EnforceInjectedPodsLimitProcessor
	lookaheadPodsInjection         *lookaheadbuffer_processor.LookaheadPodInjectionProcessor
	podStateObserver               *podstate.PodStateObserver
	podTopologySpreadProcessor     *safeguard.SafeguardedPodListProcessor
	flexAdvisorPodListProcessor    *flexadvisor.PodListProcessor
	cbPodInjectionProcessor        *cbprocessors.CapacityBufferPodListProcessor
	csnNodeReconciliationProcessor *csn_processors.NodeReconciliationProcessor
	csnBufferConsumptionProcessor  pods.PodListProcessor
	csnCSNPodsLifecycleProcessor   *csn_processors.CSNPodsLifecycleProcessor
	capacityBufferMetricsProcessor *capacitybuffers.MetricProcessor
	cbFakePodStateObserver         *cb_metrics.FakePodStateObserver
	ccMinCapacityProcessor         *cc_processors.MinCapacityPodListProcessor
	cccPodFilter                   *cc_processors.CccAnnotationPodFilter
	storageNodeAffinityProcessor   *StorageNodeAffinityPodListProcessor
	fairnessLoop                   fairnessLoopStarter

	experimentsManager experiments.Manager
}

// NewGkeInternalPodListProcessor returns a new GkeInternalPodListProcessor.
func NewGkeInternalPodListProcessor(crProcessor *cr_processors.CapacityRequestPodListProcessor,
	prProcessor *pr_processors.ProvisioningRequestPodListProcessor,
	prPodsFilter *pr_processors.ProvisioningRequestPodsFilter,
	ekvmsProcessor *ekvms_processor.ScaleUpNodeProcessor,
	podStatusAggregator *metrics_processors.PodStatusAggregator,
	podShardingProcessor *podsharding.PodShardingProcessor,
	scaleToZeroProcessor ScaleToZeroProcessor,
	defragProcessor *defrag_processor.Processor,
	podInjectionProcessor *podinjection.PodInjectionPodListProcessor,
	ossProvReqPodsInjector pods.PodListProcessor,
	enforceFakePodsLimitProcessor *podinjection.EnforceInjectedPodsLimitProcessor,
	lookaheadPodsInjection *lookaheadbuffer_processor.LookaheadPodInjectionProcessor,
	podStateObserver *podstate.PodStateObserver,
	podTopologySpreadProcessor *podtopologyspread.Processor,
	flexAdvisorPodListProcessor *flexadvisor.PodListProcessor,
	cbPodInjectionProcessor *cbprocessors.CapacityBufferPodListProcessor,
	csnNodeReconciliationProcessor *csn_processors.NodeReconciliationProcessor,
	csnBufferConsumptionProcessor *csn_processors.BufferConsumptionProcessor,
	csnCSNPodsLifecycleProcessor *csn_processors.CSNPodsLifecycleProcessor,
	capacityBufferMetricsProcessor *capacitybuffers.MetricProcessor,
	cbReactionTimeReporter *cb_metrics.FakePodStateObserver,
	ccMinCapacityProcessor *cc_processors.MinCapacityPodListProcessor,
	cccPodFilter *cc_processors.CccAnnotationPodFilter,
	storageNodeAffinityProcessor *StorageNodeAffinityPodListProcessor,
	fairnessLoop fairnessLoopStarter,
	em experiments.Manager,
) *GkeInternalPodListProcessor {
	p := &GkeInternalPodListProcessor{
		crProcessor: crProcessor,
		// FilterOutSchedulable (FOS) safeguard: FOS drops pods that it predicts will fit on existing ready nodes.
		// However, if there is a discrepancy between CA's simulator and kube-scheduler (e.g., due to version differences),
		// CA might incorrectly predict a pod fits while kube-scheduler disagrees. In this case, FOS repeatedly drops
		// the pod, preventing scale-up, and the pod remains stuck pending. The safeguard detects this stuck state
		// and reports metrics (reason="filter_out_schedulable").
		defaultPodListerProcessor:      newSafeguardedDefaultPodListProcessor(pr_pods.DoNotScheduleOnDWS, metrics.FilterOutSchedulable, false),
		prProcessor:                    prProcessor,
		prPodsFilter:                   prPodsFilter,
		ekvmsProcessor:                 ekvmsProcessor,
		podStatusAggregator:            podStatusAggregator,
		podShardingProcessor:           podShardingProcessor,
		scaleToZeroProcessor:           scaleToZeroProcessor,
		podInjectionProcessor:          podInjectionProcessor,
		ossProvReqPodsInjector:         ossProvReqPodsInjector,
		enforceFakePodsLimitProcessor:  enforceFakePodsLimitProcessor,
		lookaheadPodsInjection:         lookaheadPodsInjection,
		flexAdvisorPodListProcessor:    flexAdvisorPodListProcessor,
		cbPodInjectionProcessor:        cbPodInjectionProcessor,
		csnNodeReconciliationProcessor: csnNodeReconciliationProcessor,
		csnCSNPodsLifecycleProcessor:   csnCSNPodsLifecycleProcessor,
		capacityBufferMetricsProcessor: capacityBufferMetricsProcessor,
		podStateObserver:               podStateObserver,
		cbFakePodStateObserver:         cbReactionTimeReporter,
		ccMinCapacityProcessor:         ccMinCapacityProcessor,
		cccPodFilter:                   cccPodFilter,
		storageNodeAffinityProcessor:   storageNodeAffinityProcessor,
		fairnessLoop:                   fairnessLoop,
		experimentsManager:             em,
	}

	if podTopologySpreadProcessor != nil {
		// Pod Topology Spread (PTS) safeguard: PTS mutates pods by assigning a NodeSelector for a target domain.
		// If this assignment does not align with the actual scheduler behavior (pod with such node selector is
		// schedulable while the one with PTS is not), the pod might remain unschedulable. If the pod is dropped by PTS
		// as schedulable but remains stuck pending, the safeguard tracks the false positive and reports metrics (reason="pts_mutation").
		p.podTopologySpreadProcessor = safeguard.NewSafeguardedPodListProcessor(podTopologySpreadProcessor, metrics.TopologySpreadMutation, false)
	}

	if defragProcessor != nil {
		p.defragProcessor = defragProcessor
	}
	if csnBufferConsumptionProcessor != nil {
		p.csnBufferConsumptionProcessor = csnBufferConsumptionProcessor
	}
	return p
}

// newSafeguardedDefaultPodListProcessor returns the default chain of PodListProcessors,
// where FilterOutSchedulablePodListProcessor is wrapped with SafeguardedPodListProcessor.
func newSafeguardedDefaultPodListProcessor(nodeFilter func(*framework.NodeInfo) bool, reason metrics.FilteredFalsePositiveReason, restore bool) *pods.CombinedPodListProcessor {
	return pods.NewCombinedPodListProcessor([]pods.PodListProcessor{
		podlistprocessor.NewClearTPURequestsPodListProcessor(),
		podlistprocessor.NewFilterOutExpendablePodListProcessor(),
		podlistprocessor.NewCurrentlyDrainedNodesPodListProcessor(),
		safeguard.NewSafeguardedPodListProcessor(
			podlistprocessor.NewFilterOutSchedulablePodListProcessor(nodeFilter),
			reason,
			restore,
		),
		podlistprocessor.NewFilterOutDaemonSetPodListProcessor(),
	})
}

// Process calls all gke internal PodListProcessors.
//
// PodStateObserver tracks every pending pod. Each stage that can remove pods
// from unschedulablePods must either go through processAndObserve or explain
// in a "// podstate:" comment why the pods it removes aren't reported, as
// checked by TestProcessStagesHandledByPodStateObserver.
func (p *GkeInternalPodListProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext,
	unschedulablePods []*apiv1.Pod) ([]*apiv1.Pod, error) {

	flexAdvisorSchedulingMode := flexadvisor.GetFlexAdvisorSchedulingMode(p.experimentsManager)

	// Start the fairness loop before any processor calls Admit: the min
	// capacity processor runs before defrag.
	if p.fairnessLoop != nil {
		p.fairnessLoop.StartLoop()
	}

	if p.cbFakePodStateObserver != nil {
		p.cbFakePodStateObserver.Reset()
	}

	klog.Infof("Unschedulable pods count before processing: %v", len(unschedulablePods))

	// Filter unowned real unschedulable pods upfront before status aggregation,
	// storage affinity, Flex Advisor, and CapacityRequest processing. Pods
	// owned by other CA instances are not processed further, but they're still
	// taken into account in cluster-wide decisions (cluster scale-to-0).
	var otherPendingPods []*apiv1.Pod
	if p.cccPodFilter != nil {
		// podstate: removes only pods owned by other CA instances, which
		// PodStateObserver ignores.
		unschedulablePods, otherPendingPods = p.cccPodFilter.PartitionPodsByAutoscaler(unschedulablePods)
		klog.Infof("Unschedulable pods count after CCC autoscaler ownership filtering: %v", len(unschedulablePods))
	}

	var err error

	p.podStatusAggregator.SetUnschedulable(unschedulablePods)

	if p.storageNodeAffinityProcessor != nil {
		if cp, ok := autoscalingCtx.CloudProvider.(ProcessorsCloudProvider); ok && cp.IsMachineSerenityLabelsEnabled() && cp.IsE4StatefulEnabledInAutopilot() {
			// podstate: only adds storage node selectors to copies of pods;
			// removes no pods.
			unschedulablePods, err = p.storageNodeAffinityProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
			if err != nil {
				return []*apiv1.Pod{}, err
			}
		}
	}

	if p.csnNodeReconciliationProcessor != nil {
		// Updates context before processing.
		err = p.csnNodeReconciliationProcessor.Preprocess(autoscalingCtx)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
	}

	if p.ekvmsProcessor != nil {
		// Updates context before processing.
		err = p.ekvmsProcessor.Preprocess(autoscalingCtx)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
	}

	if p.flexAdvisorPodListProcessor != nil && flexAdvisorSchedulingMode == flexadvisor.SchedulingModeClassic {
		_, err = p.flexAdvisorPodListProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Errorf("Error while processing Flex Advisor pod list processor. err: %v", err)
		}
	}

	if p.crProcessor != nil {
		// podstate: removes only the running pods that capacity requests
		// replace (PodsToReplace). A pending pod removed by a name collision
		// should still time out.
		unschedulablePods, err = p.crProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after capacity request processor: %v", len(unschedulablePods))
	}

	if p.cbPodInjectionProcessor != nil {
		// podstate: only appends synthetic capacity buffer pods.
		unschedulablePods, err = p.cbPodInjectionProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Warningf("Failed to inject capacity buffers pods: %v", err)
		}
		klog.Infof("Unschedulable pods count after capacity buffers pods injection processor: %v", len(unschedulablePods))

		if p.cbFakePodStateObserver != nil {
			p.cbFakePodStateObserver.ObserveInjectedPods(unschedulablePods)
		}
	}

	if p.podInjectionProcessor != nil {
		// podstate: only appends synthetic proactive scale-up pods.
		unschedulablePods, err = p.podInjectionProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Warningf("Failed to inject pods: %v", err)
		}
		klog.Infof("Unschedulable pods count after fake pod injection processor: %v", len(unschedulablePods))
		// podInjectionProcessor is a vendored OSS processor that reads
		// scheduling-gated pods directly from AllPodLister(); filter again to
		// strip fake pods cloned from unowned pods. Like unowned real pods,
		// they're still taken into account in cluster scale-to-0:
		// scheduling-gated pods are never unschedulable, so these fake pods are
		// the only trace of them.
		if p.cccPodFilter != nil {
			var unownedPods []*apiv1.Pod
			// podstate: removes only synthetic pods cloned from pods owned by
			// other CA instances, which PodStateObserver ignores.
			unschedulablePods, unownedPods = p.cccPodFilter.PartitionPodsByAutoscaler(unschedulablePods)
			otherPendingPods = append(otherPendingPods, unownedPods...)
			klog.Infof("Unschedulable pods count after post-injection CCC autoscaler filtering: %v", len(unschedulablePods))
		}
	}

	if p.lookaheadPodsInjection != nil {
		// podstate: only appends synthetic lookahead pods.
		unschedulablePods, err = p.lookaheadPodsInjection.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Warningf("Failed to inject lookahead pods: %v", err)
		}
		klog.Infof("Unschedulable pods count after lookahead pods injection processor: %v", len(unschedulablePods))
	}

	if p.prPodsFilter != nil {
		// podstate: removes only pods consuming a ProvisioningRequest, which
		// PodStateObserver ignores.
		unschedulablePods = p.prPodsFilter.Filter(autoscalingCtx, unschedulablePods)
		klog.Infof("Unschedulable pods count after ProvisioningRequestPodsFilter: %v", len(unschedulablePods))
	}

	// TODO(b/519117759): Clean-up this experiment after launch.
	runScaleToZeroLate := p.experimentsManager.DirectLaunchBoolFlag(experiments.ScaleToZeroLateRunFlag)
	if p.scaleToZeroProcessor != nil && !runScaleToZeroLate {
		// podstate: observed in processScaleToZero with NoActionNeeded.
		unschedulablePods, err = p.processScaleToZero(autoscalingCtx, unschedulablePods, otherPendingPods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after cluster scale-to-0 processor: %v", len(unschedulablePods))
	}

	// PTS preprocess builds its internal backoff based on unschedulable and unhelpable pods in the same controller.
	// We do that here, before pods could be removed from the list or replaced by other processors (e.g. defrag processor)
	// which could result in premature backoff lifting.
	if p.podTopologySpreadProcessor != nil {
		p.podTopologySpreadProcessor.Preprocess(unschedulablePods)
	}

	unschedulablePodsBeforeFiltering := unschedulablePods
	// podstate: observed below, accounting for pods that graceful degradation
	// drops unevaluated.
	unschedulablePods, err = p.defaultPodListerProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
	if err != nil {
		return []*apiv1.Pod{}, err
	}
	// With graceful degradation, FilterOutSchedulable drops pods it ran out of
	// time to evaluate, and they can't be told apart from schedulable pods. It
	// sets GracefulDegradationLoopCount > 0 in exactly the loops where it does so.
	// Pods it did find to fit are placed in the cluster snapshot.
	removedPods := podutil.GetMissingPods(unschedulablePodsBeforeFiltering, unschedulablePods)
	if autoscalingCtx.GracefulDegradationLoopCount > 0 {
		removedPods = podsInSnapshot(autoscalingCtx.ClusterSnapshot, removedPods)
	}
	p.observePods(removedPods, metrics.NoActionNeeded)
	klog.Infof("Unschedulable pods count after filtering out schedulable: %v", len(unschedulablePods))

	if p.flexAdvisorPodListProcessor != nil && flexAdvisorSchedulingMode == flexadvisor.SchedulingModeLate {
		_, err = p.flexAdvisorPodListProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Errorf("Error while processing Flex Advisor pod list processor. err: %v", err)
		}
	}

	if p.ccMinCapacityProcessor != nil {
		// podstate: only appends synthetic minimum capacity pods.
		unschedulablePods, err = p.ccMinCapacityProcessor.Process(autoscalingCtx, unschedulablePods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after compute class min capacity processor: %v", len(unschedulablePods))
	}

	if p.ekvmsProcessor != nil {
		// We need to schedule LA pods before defrag for 2 reasons:
		// 1. Due to "ek-consilidation" plugin which will undo the work of lookahead buffer if it is not aware of schedulde LA pods.
		// 2. If there is always unschedulable pods in defrag step, defrag will run only once per 5 minutes which will decrease its throughput.
		// This is likely not needed in post-v1 of lookahead buffer (as ek-consilidation might get removed and adding LA pods might occur after defrag).
		// podstate: removes only synthetic lookahead pods.
		unschedulablePods, err = p.ekvmsProcessor.ScheduleLookaheadPods(autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Warningf("Failed to schedule lookahead pods: %v", err)
		}
		klog.Infof("Unschedulable pods count after scheduling lookahead pods: %v", len(unschedulablePods))
	}

	if p.ossProvReqPodsInjector != nil {
		// podstate: only appends synthetic OSS ProvisioningRequest pods.
		unschedulablePods, err = p.ossProvReqPodsInjector.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Warningf("Failed to inject pods for provisioned OSS ProvReqs : %v", err)
		}
		klog.Infof("Unschedulable pods count after OSS ProvReq fake pod injection processor: %v", len(unschedulablePods))
	}

	if p.enforceFakePodsLimitProcessor != nil {
		// podstate: removes only excess injected fake pods.
		unschedulablePods, _ = p.enforceFakePodsLimitProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		klog.Infof("Unschedulable pods count after enforce fake pod limit processor: %v", len(unschedulablePods))
	}

	if p.prProcessor != nil {
		// podstate: only appends synthetic ProvisioningRequest pods.
		unschedulablePods, err = p.prProcessor.InjectProvisioningRequestPods(autoscalingCtx, unschedulablePods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after ProvisioningRequest.InjectProvisioningRequestPods: %v", len(unschedulablePods))
	}

	defragPickedCandidate := false
	// We capture defragPickedCandidate locally rather than querying defrag state inside downstream processors.
	// This ensures proper execution order: if a downstream processor relying on this state were moved before defragProcessor, querying the processor directly would return the value in the previous loop which is incorrect. Handling it explicitly here makes the dependency clear and enforces the correct pipeline order.
	if p.defragProcessor != nil {
		defragPods, err := p.defragProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Errorf("Defrag processor failed: %v", err)
		} else {
			defragPickedCandidate = p.defragProcessor.DefragPickedCandidate()
			// podstate: not reported, as defrag defers real pods to a later
			// loop when it picks a candidate.
			unschedulablePods = defragPods
		}
		klog.Infof("Unschedulable pods count after defrag processor: %v", len(unschedulablePods))
	}

	if p.podTopologySpreadProcessor != nil {
		unschedulablePods, err = p.processAndObserve(ctx, p.podTopologySpreadProcessor, autoscalingCtx, unschedulablePods, metrics.NoActionNeeded)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after pod topology spread processor: %v", len(unschedulablePods))
	}

	if p.ekvmsProcessor != nil {
		unschedulablePodsBeforeEkvmsProcessor := unschedulablePods
		unschedulablePods, err = p.processAndObserve(context.TODO(), p.ekvmsProcessor, autoscalingCtx, unschedulablePods, metrics.EkUpsize)
		unschedulablePodsAfterEkvmsProcessor := unschedulablePods
		p.ekvmsProcessor.TrackUnschedulablePods(unschedulablePodsBeforeFiltering, unschedulablePodsBeforeEkvmsProcessor, unschedulablePodsAfterEkvmsProcessor)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after EK VMs processor: %v", len(unschedulablePods))
	}

	if p.csnBufferConsumptionProcessor != nil {
		if defragPickedCandidate {
			// If defrag picked a candidate, we don't want to consider any of the unschedulable pods in CSN as we don't want to resume a node that might be a worse candidate.
			// We still run the processor (but without any unschedulable pods) to trigger consumption of chilling CSN nodes where Kubernetes Scheduler scheduled pods on.
			_, err = p.csnBufferConsumptionProcessor.Process(context.TODO(), autoscalingCtx, nil)
		} else {
			unschedulablePods, err = p.processAndObserve(context.TODO(), p.csnBufferConsumptionProcessor, autoscalingCtx, unschedulablePods, metrics.NoActionNeeded)
		}
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after CSN buffer consumption processor: %v", len(unschedulablePods))
	}

	if p.csnCSNPodsLifecycleProcessor != nil {
		// podstate: only appends synthetic CSN pods.
		unschedulablePods, err = p.csnCSNPodsLifecycleProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after CSN pods lifecycle processor: %v", len(unschedulablePods))
	}

	if p.capacityBufferMetricsProcessor != nil {
		err := p.capacityBufferMetricsProcessor.ProcessMetrics(autoscalingCtx, unschedulablePods)
		if err != nil {
			klog.Errorf("Failed to process capacity buffer metrics: %v", err)
		}
	}

	if p.scaleToZeroProcessor != nil && runScaleToZeroLate {
		// Cluster scale-to-zero only looks at pods: without the min capacity
		// fake pods it would remove the nodes running the system pods, although
		// the min capacity keeps the cluster from reaching zero nodes.
		removeMinCapacityPods := func() {}
		if p.ccMinCapacityProcessor != nil {
			var placeErr error
			removeMinCapacityPods, placeErr = p.ccMinCapacityProcessor.PlaceInSnapshot(autoscalingCtx)
			if placeErr != nil {
				klog.Errorf("Failed to place min capacity pods for cluster scale-to-0: %v", placeErr)
			}
		}
		// podstate: observed in processScaleToZero with NoActionNeeded.
		unschedulablePods, err = p.processScaleToZero(autoscalingCtx, unschedulablePods, otherPendingPods)
		removeMinCapacityPods()
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after cluster scale-to-0 processor: %v", len(unschedulablePods))
	}

	// In shard based mode we need to reset gauge here as (most of) paths calling our handlers are returning early on len(unschedulablePods) == 0
	skipShardRegistration := p.podShardingProcessor == nil || len(unschedulablePods) == 0
	if p.flexAdvisorPodListProcessor != nil && flexAdvisorSchedulingMode == flexadvisor.SchedulingModeShardBased && skipShardRegistration {
		p.flexAdvisorPodListProcessor.ResetRejectedScopes()
	}

	if p.podShardingProcessor != nil {
		// podstate: not reported, as it defers pods outside the current shard
		// to later loops.
		unschedulablePods, err = p.podShardingProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods)
		if err != nil {
			return []*apiv1.Pod{}, err
		}
		klog.Infof("Unschedulable pods count after pod sharding: %v", len(unschedulablePods))
	}

	return unschedulablePods, nil
}

// processScaleToZero runs scaleToZeroProcessor and observes the pods it
// filtered out, like processAndObserve. otherPendingPods are only taken into
// account in the scale-to-0 decision: they're never returned, so they're
// neither observed nor passed to further processors.
func (p *GkeInternalPodListProcessor) processScaleToZero(autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods, otherPendingPods []*apiv1.Pod) ([]*apiv1.Pod, error) {
	remainingPods, err := p.scaleToZeroProcessor.Process(context.TODO(), autoscalingCtx, unschedulablePods, otherPendingPods)
	if err != nil {
		return []*apiv1.Pod{}, err
	}
	p.observePods(podutil.GetMissingPods(unschedulablePods, remainingPods), metrics.NoActionNeeded)
	return remainingPods, nil
}

func (p *GkeInternalPodListProcessor) processAndObserve(ctx context.Context, processor podProcessor, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*apiv1.Pod, reactionType metrics.ReactionType) ([]*apiv1.Pod, error) {

	withoutSchedulable, err := processor.Process(ctx, autoscalingCtx, unschedulablePods)
	if err != nil {
		return []*apiv1.Pod{}, err
	}
	p.observePods(podutil.GetMissingPods(unschedulablePods, withoutSchedulable), reactionType)
	return withoutSchedulable, nil
}

// observePods reports the given pods as having received the given reaction.
func (p *GkeInternalPodListProcessor) observePods(pods []*apiv1.Pod, reactionType metrics.ReactionType) {
	if p.podStateObserver != nil {
		p.podStateObserver.ObserveReaction(pods, reactionType)
	}
	if p.cbFakePodStateObserver != nil {
		p.cbFakePodStateObserver.ObserveSchedulablePods(pods)
	}
}

// podsInSnapshot returns the pods scheduled on any node in the snapshot,
// including upcoming nodes.
func podsInSnapshot(snapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod) []*apiv1.Pod {
	if len(pods) == 0 {
		return nil
	}
	nodeInfos, err := snapshot.ListNodeInfos()
	if err != nil {
		klog.Warningf("Failed to list NodeInfos from ClusterSnapshot: %v", err)
		return nil
	}
	inSnapshot := make(map[types.UID]bool)
	for _, nodeInfo := range nodeInfos {
		for _, podInfo := range nodeInfo.Pods() {
			inSnapshot[podInfo.UID] = true
		}
	}
	var placed []*apiv1.Pod
	for _, pod := range pods {
		if inSnapshot[pod.UID] {
			placed = append(placed, pod)
		}
	}
	return placed
}

// CleanUp cleans up all internal PodListProcessor.
func (p *GkeInternalPodListProcessor) CleanUp() {
	if p.cbFakePodStateObserver != nil {
		p.cbFakePodStateObserver.CleanUp()
	}
	if p.flexAdvisorPodListProcessor != nil {
		p.flexAdvisorPodListProcessor.CleanUp()
	}
	if p.crProcessor != nil {
		p.crProcessor.CleanUp()
	}
	if p.cbPodInjectionProcessor != nil {
		p.cbPodInjectionProcessor.CleanUp()
	}
	if p.podInjectionProcessor != nil {
		p.podInjectionProcessor.CleanUp()
	}
	if p.prProcessor != nil {
		p.prProcessor.CleanUp()
	}
	p.defaultPodListerProcessor.CleanUp()
	if p.podStateObserver != nil {
		p.podStateObserver.CleanUp()
	}
	if p.ccMinCapacityProcessor != nil {
		p.ccMinCapacityProcessor.CleanUp()
	}
	if p.ossProvReqPodsInjector != nil {
		p.ossProvReqPodsInjector.CleanUp()
	}
	if p.enforceFakePodsLimitProcessor != nil {
		p.enforceFakePodsLimitProcessor.CleanUp()
	}
	if p.defragProcessor != nil {
		p.defragProcessor.CleanUp()
	}
	if p.podTopologySpreadProcessor != nil {
		p.podTopologySpreadProcessor.CleanUp()
	}
	if p.ekvmsProcessor != nil {
		p.ekvmsProcessor.CleanUp()
	}
	if p.csnBufferConsumptionProcessor != nil {
		p.csnBufferConsumptionProcessor.CleanUp()
	}
	if p.capacityBufferMetricsProcessor != nil {
		p.capacityBufferMetricsProcessor.CleanUp()
	}
	if p.podShardingProcessor != nil {
		p.podShardingProcessor.CleanUp()
	}
}
