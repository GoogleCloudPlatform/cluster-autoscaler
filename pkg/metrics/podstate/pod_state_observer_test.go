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

package podstate

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	provreqv1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	npc_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/ccc"
	podutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/pod"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	podv1 "k8s.io/kubernetes/pkg/api/v1/pod"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	cb "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	fakepods "sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	podstatetypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/podstate/types"
)

type testReactionMetric struct {
	duration       time.Duration
	systemPod      bool
	hasPVC         bool
	hasCSI         bool
	reactionType   metrics.ReactionType
	allocationType string
}

type testLoopsWaitedMetric struct {
	loopsWaited  int
	reactionType metrics.ReactionType
}

type testReactionTimeMetrics struct {
	calls     []testReactionMetric
	loopCalls []testLoopsWaitedMetric
}

func (m *testReactionTimeMetrics) ObserveFirstReactionTime(duration time.Duration, systemPod bool, hasPVC bool, hasCSI bool, reactionType metrics.ReactionType, allocationType string) {
	m.calls = append(m.calls, testReactionMetric{
		duration:       duration,
		systemPod:      systemPod,
		hasPVC:         hasPVC,
		hasCSI:         hasCSI,
		reactionType:   reactionType,
		allocationType: allocationType,
	})
}

func (m *testReactionTimeMetrics) ObservePodLoopsWaited(loopsWaited int, reactionType metrics.ReactionType) {
	m.loopCalls = append(m.loopCalls, testLoopsWaitedMetric{
		loopsWaited:  loopsWaited,
		reactionType: reactionType,
	})
}

type eventType int

const (
	newPodEvent             eventType = iota
	scaleUpEvent            eventType = iota
	updatePodEvent          eventType = iota
	deletePodEvent          eventType = iota
	unhelpablePodEvent      eventType = iota
	timeoutEvent            eventType = iota
	cleanUpEvent            eventType = iota
	classifiedAsSchedulable eventType = iota
	refreshEvent            eventType = iota
	ekUpsizeEvent           eventType = iota
	// tombstoneDeleteEvent delivers a cache.DeletedFinalStateUnknown, which the
	// fake clientset never emits on its own.
	tombstoneDeleteEvent eventType = iota
)

type event struct {
	t       time.Time
	et      eventType
	pod     *v1.Pod
	scaleUp *status.ScaleUpStatus
}

func TestPodStateObserver(t *testing.T) {
	// Temporarily override the metric registration function to prevent duplicate registration in tests.
	oldRegisterFunc := RegisterPendingPodsCollectorFunc
	RegisterPendingPodsCollectorFunc = func(collectFunc PendingPodsCalculationFunc) {}
	t.Cleanup(func() {
		RegisterPendingPodsCollectorFunc = oldRegisterFunc
	})
	var st = time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	// Note: pu - pod unschedulable, ps - pod scheduled, p - neither scheduled, nor unschedulable
	var p = test.BuildTestPod("p1", 100, 1)
	var p2 = test.BuildTestPod("p2", 200, 2)
	var pu = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st))
	var pu5sec = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(5*time.Second)))
	var pu2 = test.BuildTestPod("p2", 200, 2, markPodUnschedulableWithTime(st))
	var pu5sec2 = test.BuildTestPod("p2", 200, 2, markPodUnschedulableWithTime(st.Add(5*time.Second)))
	var pu3 = test.BuildTestPod("p3", 200, 2, markPodUnschedulableWithTime(st), func(p *v1.Pod) { p.Namespace = metav1.NamespaceSystem })
	var ps = test.BuildScheduledTestPod("p1", 100, 1, "some node")
	var ps2 = test.BuildScheduledTestPod("p2", 200, 2, "some node")
	var ps3 = test.BuildTestPod("p3", 200, 2, func(p *v1.Pod) {
		p.Namespace = metav1.NamespaceSystem
		p.Spec.NodeName = "some node"
	})
	var puBeforeCaStart = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(-time.Second*20)))
	var pvu1 = test.BuildTestPod("pv1", 200, 2, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildPVCVolume())
	})
	var pvu2 = test.BuildTestPod("pv2", 200, 2, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildCSIVolume())
	})
	var pvu3 = test.BuildTestPod("pv3", 200, 2, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildPVCVolume())
		p.Spec.Volumes = append(p.Spec.Volumes, BuildCSIVolume())
	})
	var pvs1 = test.BuildTestPod("pv1", 200, 2, func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildPVCVolume())
		p.Spec.NodeName = "some node"
	})
	var pvs2 = test.BuildTestPod("pv2", 200, 2, func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildCSIVolume())
		p.Spec.NodeName = "some node"
	})
	var pvs3 = test.BuildTestPod("pv3", 200, 2, func(p *v1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, BuildPVCVolume())
		p.Spec.Volumes = append(p.Spec.Volumes, BuildCSIVolume())
		p.Spec.NodeName = "some node"
	})
	var capacityBuffersFakePod = buildPodWithAnnotations("capacityBuffersFakePod", map[string]string{cb.CapacityBufferFakePodAnnotationKey: cb.CapacityBufferFakePodAnnotationValue})
	var proactiveScaleupFakePod = buildPodWithAnnotations("proactiveScaleupFakePod", map[string]string{fakepods.FakePodAnnotationKey: fakepods.FakePodAnnotationValue})
	var pds = test.BuildTestPod("pds", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.OwnerReferences = []metav1.OwnerReference{
			{
				Kind:       "DaemonSet",
				Name:       "ds",
				Controller: ptr.To(true),
			},
		}
	})
	var lowPriorityPod = test.BuildTestPod("lowPriorityPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Priority = ptr.To(-int32(11))
	})
	var unownedPod = test.BuildTestPod("unownedPod", 100, 1, markPodUnschedulableWithTime(st), withComputeClass("unowned-ccc"))
	var schedUnownedPod = test.BuildTestPod("unownedPod", 100, 1, withComputeClass("unowned-ccc"), func(p *v1.Pod) {
		p.Spec.NodeName = "some node"
	})
	var unSchedDraPod = test.BuildTestPod("draPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.ResourceClaims = []v1.PodResourceClaim{
			{
				Name:              "dra-claim",
				ResourceClaimName: ptr.To("dra-claim"),
			},
		}
	})
	var schedDraPod = test.BuildTestPod("draPod", 100, 1, func(p *v1.Pod) {
		p.Spec.ResourceClaims = []v1.PodResourceClaim{
			{
				Name:              "dra-claim",
				ResourceClaimName: ptr.To("dra-claim"),
			},
		}
		p.Spec.NodeName = "node"
	})
	var unSchedExtendedResourcesPod = test.BuildTestPod("extendedResourcesPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
	})
	var schedExtendedResourcesPod = test.BuildTestPod("extendedResourcesPod", 100, 1, func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
		p.Spec.NodeName = "node"
	})
	var unSchedExtendedResourcesDraPod = test.BuildTestPod("extendedResourcesDraPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
		p.Status.ExtendedResourceClaimStatus = &v1.PodExtendedResourceClaimStatus{
			ResourceClaimName: "dra-claim",
			RequestMappings: []v1.ContainerExtendedResourceRequest{
				{
					ContainerName: "container1",
					ResourceName:  "resource.com/gpu",
					RequestName:   "req-0",
				},
			},
		}
	})
	var schedExtendedResourcesDraPod = test.BuildTestPod("extendedResourcesDraPod", 100, 1, func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
		p.Status.ExtendedResourceClaimStatus = &v1.PodExtendedResourceClaimStatus{
			ResourceClaimName: "dra-claim",
			RequestMappings: []v1.ContainerExtendedResourceRequest{
				{
					ContainerName: "container1",
					ResourceName:  "resource.com/gpu",
					RequestName:   "req-0",
				},
			},
		}
		p.Spec.NodeName = "node"
	})
	var unSchedMixedAllocationModePod = test.BuildTestPod("mixedAllocationModePod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
		p.Spec.ResourceClaims = append(p.Spec.ResourceClaims, v1.PodResourceClaim{
			Name:              "dra-claim",
			ResourceClaimName: ptr.To("dra-claim"),
		})
	})
	var schedMixedAllocationModePod = test.BuildTestPod("mixedAllocationModePod", 100, 1, func(p *v1.Pod) {
		p.Spec.Containers[0].Resources.Requests["resource.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
		p.Spec.ResourceClaims = append(p.Spec.ResourceClaims, v1.PodResourceClaim{
			Name:              "dra-claim",
			ResourceClaimName: ptr.To("dra-claim"),
		})
		p.Spec.NodeName = "node"
	})
	var provReqConsumerPod = test.BuildTestPod("provReqConsumerPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Annotations = map[string]string{provreqv1.ProvisioningRequestPodAnnotationKey: "provreq"}
	})
	var customSchedulerPod = test.BuildTestPod("customSchedulerPod", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.Spec.SchedulerName = "custom-scheduler"
	})
	var puTerminating = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), func(p *v1.Pod) {
		p.DeletionTimestamp = &metav1.Time{Time: st.Add(20 * time.Second)}
		p.Finalizers = []string{"example.com/finalizer"}
	})
	// A pod gated at st, as created by e.g. Kueue, and its states after the gate is removed.
	// kube-scheduler keeps LastTransitionTime at st, as the condition status stays False.
	var pGated = test.BuildTestPod("gated", 100, 1, withSchedulingGate("kueue"), withPodScheduledCondition(v1.PodReasonSchedulingGated, st))
	var pUngated = test.BuildTestPod("gated", 100, 1, withPodScheduledCondition(v1.PodReasonSchedulingGated, st))
	var pUngatedUnschedulable = test.BuildTestPod("gated", 100, 1, withPodScheduledCondition(v1.PodReasonUnschedulable, st))
	// The same pod before kube-scheduler has set any PodScheduled condition.
	var pGatedNoCondition = test.BuildTestPod("gated", 100, 1, withSchedulingGate("kueue"))
	const gatedFor = 90 * time.Minute
	// A pod for which kube-scheduler nominated a node after preempting pods
	// there. The pod stays Unschedulable, so LastTransitionTime stays at st.
	var puNominated = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), withNominatedNode("node-1"))
	var puNominatedOtherNode = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), withNominatedNode("node-2"))
	// A pod nominated without ever being Unschedulable, as kube-scheduler does
	// with NominatedNodeNameForExpectation while PreBind runs.
	var pNominatedNotUnschedulable = test.BuildTestPod("p1", 100, 1, withNominatedNode("node-1"))
	const nominatedFor = 90 * time.Minute
	// Pods with a scale-up delay, marked unschedulable 5s after they are
	// created at st.
	var puScaleUpDelay3m = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(5*time.Second)), withPodScaleUpDelay("3m"))
	var puScaleUpDelayInvalid = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(5*time.Second)), withPodScaleUpDelay("invalid"))
	var puScaleUpDelay10mUpdated = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(5*time.Second)), withPodScaleUpDelay("10m"), func(p *v1.Pod) {
		p.CreationTimestamp = metav1.NewTime(st)
	})
	var pu5secUpdated = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st.Add(5*time.Second)), func(p *v1.Pod) {
		p.CreationTimestamp = metav1.NewTime(st)
	})
	// puScaleUpDelay3m after it is scheduled.
	var psScaleUpDelay3m = test.BuildTestPod("p1", 100, 1, withPodScaleUpDelay("3m"), func(p *v1.Pod) {
		p.CreationTimestamp = metav1.NewTime(st)
		p.Spec.NodeName = "some node"
	})
	// A pod with a 10m scale-up delay, gated when created at st, and the same
	// pod after its gate is removed.
	var pGatedScaleUpDelay10m = test.BuildTestPod("gated", 100, 1, withSchedulingGate("kueue"), withPodScheduledCondition(v1.PodReasonSchedulingGated, st), withPodScaleUpDelay("10m"))
	var pUngatedScaleUpDelay10m = test.BuildTestPod("gated", 100, 1, withPodScheduledCondition(v1.PodReasonUnschedulable, st), withPodScaleUpDelay("10m"), func(p *v1.Pod) {
		p.CreationTimestamp = metav1.NewTime(st)
	})

	const periodicCheckFrequency = time.Minute * 90
	testCases := []struct {
		desc                      string
		allowedSchedulers         map[string]bool
		newPodScaleUpDelay        time.Duration
		events                    []event
		observedReactionType      metrics.ReactionType
		observedSystemPod         bool
		observedPVC               bool
		observedCSI               bool
		observedReactionTimes     []time.Duration
		observedLoopsWaited       []int
		observedAllocationType    string
		expectedFinalReactionType map[types.UID]metrics.ReactionType
	}{
		{
			desc: "Ignores DaemonSet pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pds, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pds}}},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc: "Ignores expendable pod",
			events: []event{
				{t: st, et: newPodEvent, pod: lowPriorityPod, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{lowPriorityPod}}},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc: "Ignores pod consuming a ProvisioningRequest",
			events: []event{
				{t: st, et: newPodEvent, pod: provReqConsumerPod},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{provReqConsumerPod}}},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc: "Ignores unowned pod",
			events: []event{
				{t: st, et: newPodEvent, pod: unownedPod, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{unownedPod}}},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: schedUnownedPod, scaleUp: nil},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc:              "Ignores pod targeting a disallowed scheduler",
			allowedSchedulers: map[string]bool{"default-scheduler": true},
			events: []event{
				{t: st, et: newPodEvent, pod: customSchedulerPod},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{customSchedulerPod}}},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc:              "Reports scale up for pod targeting an allowed scheduler",
			allowedSchedulers: map[string]bool{"custom-scheduler": true},
			events: []event{
				{t: st, et: newPodEvent, pod: customSchedulerPod},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{customSchedulerPod}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reports deleted when unscheduled pod starts terminating",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: puTerminating},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType:   metrics.Deleted,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			// E.g. CA restarts while the pod is waiting on finalizers.
			desc: "Ignores unscheduled pod that is already terminating when added",
			events: []event{
				{t: st, et: newPodEvent, pod: puTerminating},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc: "Reports deleted on tombstone delete",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(time.Second * 20), et: tombstoneDeleteEvent, pod: pu},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType:   metrics.Deleted,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Ignores pod while it is gated (SchedulingGated)",
			events: []event{
				{t: st, et: newPodEvent, pod: pGated},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pGated}}},
				{t: st.Add(gatedFor), et: timeoutEvent},
				{t: st.Add(gatedFor), et: deletePodEvent, pod: pGated},
			},
			observedReactionType: metrics.NoReaction,
		},
		{
			desc: "Gated (SchedulingGated) -> gates removed and Unschedulable in one update: measures reaction time from the update, not from stale LastTransitionTime",
			events: []event{
				{t: st, et: newPodEvent, pod: pGated},
				{t: st.Add(gatedFor), et: updatePodEvent, pod: pUngatedUnschedulable},
				{t: st.Add(gatedFor + 10*time.Second), et: timeoutEvent},
				{t: st.Add(gatedFor + 15*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pUngatedUnschedulable}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Gated (SchedulingGated) -> gates removed (SchedulingGated) -> Unschedulable: measures reaction time from the Unschedulable update, not from stale LastTransitionTime",
			events: []event{
				{t: st, et: newPodEvent, pod: pGated},
				{t: st.Add(gatedFor), et: updatePodEvent, pod: pUngated},
				{t: st.Add(gatedFor + 5*time.Second), et: updatePodEvent, pod: pUngatedUnschedulable},
				{t: st.Add(gatedFor + 20*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pUngatedUnschedulable}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			// E.g. the informer coalesced the SchedulingGated update with the ungating.
			desc: "Gated (no PodScheduled condition yet) -> gates removed and Unschedulable in one update: measures reaction time from the update, not from stale LastTransitionTime",
			events: []event{
				{t: st, et: newPodEvent, pod: pGatedNoCondition},
				{t: st.Add(gatedFor), et: updatePodEvent, pod: pUngatedUnschedulable},
				{t: st.Add(gatedFor + 15*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pUngatedUnschedulable}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			// E.g. CA restarts while the pod waits for the pods it preempted to
			// terminate.
			desc: "Reports NoActionNeeded for pod that is already nominated when added",
			events: []event{
				{t: st, et: newPodEvent, pod: puNominated},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			// kube-scheduler sets the Unschedulable condition and the nominated
			// node in the same status update, right after it preempts pods.
			desc: "Reports NoActionNeeded for pod nominated on its first scheduling attempt",
			events: []event{
				{t: st, et: newPodEvent, pod: p},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: puNominated},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 5},
		},
		{
			desc: "Reports NoActionNeeded for pod nominated after an earlier failed scheduling attempt",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: puNominated},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 5},
		},
		{
			desc: "Reports Scheduled for pod nominated without being Unschedulable",
			events: []event{
				{t: st, et: newPodEvent, pod: p},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: pNominatedNotUnschedulable},
				{t: st.Add(time.Second * 10), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			desc: "Reports Scheduled for pod that is already nominated without being Unschedulable when added",
			events: []event{
				{t: st, et: newPodEvent, pod: pNominatedNotUnschedulable},
				{t: st.Add(time.Second * 10), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			// E.g. PreBind fails after NominatedNodeNameForExpectation, and the
			// pod keeps its nominated node.
			desc: "Reports NoActionNeeded for nominated pod once it is marked Unschedulable",
			events: []event{
				{t: st, et: newPodEvent, pod: pNominatedNotUnschedulable},
				{t: st.Add(10 * time.Second), et: updatePodEvent, pod: puNominated},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{10 * time.Second},
		},
		{
			// E.g. PreBind fails after NominatedNodeNameForExpectation, and
			// kube-scheduler preempts pods on another node, in a coalesced update.
			desc: "Reports NoActionNeeded for nominated pod marked Unschedulable and nominated to another node",
			events: []event{
				{t: st, et: newPodEvent, pod: pNominatedNotUnschedulable},
				{t: st.Add(10 * time.Second), et: updatePodEvent, pod: puNominatedOtherNode},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{10 * time.Second},
		},
		{
			desc: "Does not double-report when nomination moves to another node",
			events: []event{
				{t: st, et: newPodEvent, pod: puNominated},
				{t: st.Add(time.Minute), et: updatePodEvent, pod: puNominatedOtherNode},
				{t: st.Add(nominatedFor), et: timeoutEvent},
				{t: st.Add(nominatedFor), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			desc: "Nominated -> nomination cleared -> ScaleUp: updates final state without reporting a second reaction",
			events: []event{
				{t: st, et: newPodEvent, pod: puNominated},
				{t: st.Add(10 * time.Second), et: updatePodEvent, pod: pu},
				{t: st.Add(15 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:      metrics.NoActionNeeded,
			observedAllocationType:    podutils.AllocationModeNone.String(),
			observedReactionTimes:     []time.Duration{0},
			expectedFinalReactionType: map[types.UID]metrics.ReactionType{pu.UID: metrics.ScaleUp},
		},
		{
			desc: "ScaleUp -> nominated -> nomination cleared: does not report a second reaction",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(15 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(20 * time.Second), et: updatePodEvent, pod: puNominated},
				{t: st.Add(30 * time.Second), et: updatePodEvent, pod: pu},
				{t: st.Add(30*time.Second + nominatedFor), et: timeoutEvent},
				{t: st.Add(30*time.Second + nominatedFor + 5*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(30*time.Second + nominatedFor + 10*time.Second), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{15 * time.Second},
		},
		{
			desc: "Measures scale-up from when the pod-scale-up-delay ends",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(3*time.Minute + 15*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelay3m}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{15 * time.Second},
		},
		{
			desc: "Reports 0s for pod scheduled before its pod-scale-up-delay ends",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: psScaleUpDelay3m},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			// E.g. the informer coalesced the annotation change with the
			// scheduling.
			desc: "Refreshes scaleUpEligibleAt when pod-scale-up-delay annotation is removed in the update that schedules the pod",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{2*time.Minute - 5*time.Second},
		},
		{
			desc:               "Uses --new-pod-scale-up-delay when the pod-scale-up-delay annotation is shorter",
			newPodScaleUpDelay: 5 * time.Minute,
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(5*time.Minute + 10*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelay3m}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{10 * time.Second},
		},
		{
			desc:               "Uses --new-pod-scale-up-delay when the pod-scale-up-delay annotation is invalid",
			newPodScaleUpDelay: 2 * time.Minute,
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelayInvalid},
				{t: st.Add(2*time.Minute + 10*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelayInvalid}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{10 * time.Second},
		},
		{
			desc: "Reports timeout MaxReactionTime after the pod-scale-up-delay ends",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(metrics.MaxReactionTime + time.Minute), et: timeoutEvent},
				{t: st.Add(metrics.MaxReactionTime + 3*time.Minute), et: timeoutEvent},
			},
			observedReactionType:   metrics.Timeout,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{metrics.MaxReactionTime},
		},
		{
			desc: "Measures scale-up for an ungated pod from when its pod-scale-up-delay ends",
			events: []event{
				{t: st, et: newPodEvent, pod: pGatedScaleUpDelay10m},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: pUngatedScaleUpDelay10m},
				{t: st.Add(10*time.Minute + 15*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pUngatedScaleUpDelay10m}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{15 * time.Second},
		},
		{
			desc: "Refreshes scaleUpEligibleAt when pod-scale-up-delay annotation is added on update",
			events: []event{
				{t: st, et: newPodEvent, pod: pu5sec},
				{t: st.Add(time.Minute), et: updatePodEvent, pod: puScaleUpDelay10mUpdated},
				{t: st.Add(10*time.Minute + 20*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelay10mUpdated}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{20 * time.Second},
		},
		{
			desc: "Refreshes scaleUpEligibleAt when pod-scale-up-delay annotation is removed on update",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(time.Minute), et: updatePodEvent, pod: pu5secUpdated},
				{t: st.Add(time.Minute + 20*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu5secUpdated}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Minute + 15*time.Second},
		},
		{
			desc: "Reports scale up",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reports scale up for system pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu3, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{ps3}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedSystemPod:      true,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "If pod was created before CA restart, it uses CA start time",
			events: []event{
				{t: st.Add(-time.Second * 20), et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reports scale up for many pods",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st, et: newPodEvent, pod: p2, scaleUp: nil},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: pu5sec2, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu, pu5sec2}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15, time.Second * 10},
		},
		{
			desc: "Reports scale up for pods and excludes fake pods",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st, et: newPodEvent, pod: proactiveScaleupFakePod, scaleUp: nil},
				{t: st, et: newPodEvent, pod: capacityBuffersFakePod, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu, proactiveScaleupFakePod, capacityBuffersFakePod}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reports only first scale up when there are many",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(time.Second * 20), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 10},
		},
		{
			desc: "Reports scheduled pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with PVC Volume",
			events: []event{
				{t: st, et: newPodEvent, pod: pvu1, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: pvs1, scaleUp: nil},
			},
			observedPVC:            true,
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with CSI Volume",
			events: []event{
				{t: st, et: newPodEvent, pod: pvu2, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: pvs2, scaleUp: nil},
			},
			observedCSI:            true,
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with PVC and CSI Volumes",
			events: []event{
				{t: st, et: newPodEvent, pod: pvu3, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: pvs3, scaleUp: nil},
			},
			observedPVC:            true,
			observedCSI:            true,
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled many pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 5), et: newPodEvent, pod: pu5sec2, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
				{t: st.Add(time.Second * 30), et: updatePodEvent, pod: ps2, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20, time.Second * 25},
		},
		{
			desc: "Does not report scheduled after scale up",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 10},
		},
		{
			desc: "Reports unhelpable pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 25), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: pu, RejectedNodeGroups: nil, SkippedNodeGroups: nil}}}},
			},
			observedReactionType:   metrics.Unhelpable,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 25},
		},
		{
			desc: "Reports only first reaction",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: pu, RejectedNodeGroups: nil, SkippedNodeGroups: nil}}}},
				{t: st.Add(time.Second * 20), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.Unhelpable,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 10},
		},
		{
			desc: "Reports deleted pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: deletePodEvent, pod: pu, scaleUp: nil},
			},
			observedReactionType:   metrics.Deleted,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Not report deleted scheduled pod",
			events: []event{
				{t: st, et: newPodEvent, pod: ps, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: deletePodEvent, pod: ps, scaleUp: nil},
			},
		},
		{
			desc: "Reports timeout pod",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(periodicCheckFrequency), et: timeoutEvent, pod: nil, scaleUp: nil},
			},
			observedReactionType:   metrics.Timeout,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{metrics.MaxReactionTime},
		},
		{
			desc: "Reports timeout pods during clean up",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Minute), et: newPodEvent, pod: pu2, scaleUp: nil},
				{t: st.Add(metrics.MaxReactionTime + time.Minute), et: cleanUpEvent, pod: nil, scaleUp: nil},
			},
			observedReactionType:   metrics.Timeout,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{metrics.MaxReactionTime, metrics.MaxReactionTime},
		},
		{
			desc: "Reports no action needed",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: classifiedAsSchedulable, pod: pu, scaleUp: nil},
			},
			observedReactionType:   metrics.NoActionNeeded,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reaction type is updated for reported pods",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(time.Second * 30), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: pu}}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
			expectedFinalReactionType: map[types.UID]metrics.ReactionType{
				pu.UID: metrics.Unhelpable,
			},
		},
		{
			desc: "Reaction time is 0 if pod was never marked as unschedulable",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{p}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{0},
		},
		{
			desc: "Reaction times are reported only starting from when pod is marked as unschedulable",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: pu5sec, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Do not set the unschedulableSince time if it was already set before",
			events: []event{
				{t: st, et: newPodEvent, pod: pu, scaleUp: nil},
				{t: st.Add(time.Second * 5), et: updatePodEvent, pod: pu5sec, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 10},
		},
		{
			desc: "If pod was created before CA restart, it uses CA start time",
			events: []event{
				{t: st, et: newPodEvent, pod: puBeforeCaStart, scaleUp: nil},
				{t: st.Add(time.Second * 15), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second * 15},
		},
		{
			desc: "Reports scheduled pod with extended resources",
			events: []event{
				{t: st, et: newPodEvent, pod: unSchedExtendedResourcesPod, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: schedExtendedResourcesPod, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeExtendedResources.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with DRA",
			events: []event{
				{t: st, et: newPodEvent, pod: unSchedDraPod, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: schedDraPod, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeDra.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with extended resources and DRA",
			events: []event{
				{t: st, et: newPodEvent, pod: unSchedExtendedResourcesDraPod, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: schedExtendedResourcesDraPod, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeExtendedResourcesDra.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Reports scheduled pod with mixed allocation mode",
			events: []event{
				{t: st, et: newPodEvent, pod: unSchedMixedAllocationModePod, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: schedMixedAllocationModePod, scaleUp: nil},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeMixed.String(),
			observedReactionTimes:  []time.Duration{time.Second * 20},
		},
		{
			desc: "Counts loops waited before ScaleUp",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				{t: st.Add(20 * time.Second), et: refreshEvent},
				{t: st.Add(30 * time.Second), et: refreshEvent},
				{t: st.Add(32 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{32 * time.Second},
			observedLoopsWaited:    []int{3},
		},
		{
			desc: "CA reaction before any loop records 0 loops waited",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(time.Second), et: ekUpsizeEvent, pod: pu},
			},
			observedReactionType:   metrics.EkUpsize,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second},
			observedLoopsWaited:    []int{0},
		},
		{
			desc: "Scheduled before any loop records 0 loops waited",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(2 * time.Second), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.Scheduled,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{2 * time.Second},
			observedLoopsWaited:    []int{0},
		},
		{
			desc: "Deleted after 2 loops records 2 loops waited",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				{t: st.Add(20 * time.Second), et: refreshEvent},
				{t: st.Add(25 * time.Second), et: deletePodEvent, pod: pu},
			},
			observedReactionType:   metrics.Deleted,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{25 * time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc: "Timeout after 4 loops records 4 loops waited",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(10 * time.Minute), et: refreshEvent},
				{t: st.Add(20 * time.Minute), et: refreshEvent},
				{t: st.Add(30 * time.Minute), et: refreshEvent},
				{t: st.Add(40 * time.Minute), et: refreshEvent},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
			observedReactionType:   metrics.Timeout,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{metrics.MaxReactionTime},
			observedLoopsWaited:    []int{4},
		},
		{
			desc: "Loops before PodScheduled=False and Unschedulable do not count",
			events: []event{
				{t: st, et: newPodEvent, pod: p},
				{t: st.Add(2 * time.Second), et: refreshEvent},
				{t: st.Add(4 * time.Second), et: refreshEvent},
				{t: st.Add(5 * time.Second), et: updatePodEvent, pod: pu5sec},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				{t: st.Add(20 * time.Second), et: refreshEvent},
				{t: st.Add(25 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu5sec}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{20 * time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc: "Loops while SchedulingGated or before Unschedulable after ungating do not count",
			events: []event{
				{t: st, et: newPodEvent, pod: pGated},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				{t: st.Add(20 * time.Second), et: updatePodEvent, pod: pUngated},
				{t: st.Add(30 * time.Second), et: refreshEvent},
				{t: st.Add(40 * time.Second), et: updatePodEvent, pod: pUngatedUnschedulable},
				{t: st.Add(50 * time.Second), et: refreshEvent},
				{t: st.Add(60 * time.Second), et: refreshEvent},
				{t: st.Add(65 * time.Second), et: unhelpablePodEvent, pod: pUngatedUnschedulable},
			},
			observedReactionType:   metrics.Unhelpable,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{25 * time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc: "Loops up to and including pod-scale-up-delay boundary do not count",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				// podAge == 3m: still withheld by filterOutYoungPods.
				{t: st.Add(3 * time.Minute), et: refreshEvent},
				// 1st and 2nd eligible loops.
				{t: st.Add(3*time.Minute + 10*time.Second), et: refreshEvent},
				{t: st.Add(3*time.Minute + 20*time.Second), et: refreshEvent},
				{t: st.Add(3*time.Minute + 25*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelay3m}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{25 * time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc:               "Respects --new-pod-scale-up-delay when longer than annotation for loops waited",
			newPodScaleUpDelay: 4 * time.Minute,
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				{t: st.Add(3*time.Minute + 10*time.Second), et: refreshEvent},
				// podAge == 4m: still withheld.
				{t: st.Add(4 * time.Minute), et: refreshEvent},
				// 1st eligible loop.
				{t: st.Add(4*time.Minute + 10*time.Second), et: refreshEvent},
				{t: st.Add(4*time.Minute + 15*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelay3m}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{15 * time.Second},
			observedLoopsWaited:    []int{1},
		},
		{
			desc:               "Ignores invalid pod-scale-up-delay annotation and falls back to --new-pod-scale-up-delay for loops waited",
			newPodScaleUpDelay: 4 * time.Minute,
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelayInvalid},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				// Still withheld by 4m --new-pod-scale-up-delay.
				{t: st.Add(4 * time.Minute), et: refreshEvent},
				// 1st and 2nd eligible loops.
				{t: st.Add(4*time.Minute + 10*time.Second), et: refreshEvent},
				{t: st.Add(4*time.Minute + 20*time.Second), et: refreshEvent},
				{t: st.Add(4*time.Minute + 25*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{puScaleUpDelayInvalid}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{25 * time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc: "Dynamic pod-scale-up-delay annotation update refreshes loop eligibility",
			events: []event{
				{t: st, et: newPodEvent, pod: puScaleUpDelay3m},
				// Extend delay to 10m; loop at 4m is ignored.
				{t: st.Add(time.Minute), et: updatePodEvent, pod: puScaleUpDelay10mUpdated},
				{t: st.Add(4 * time.Minute), et: refreshEvent},
				// Removing the annotation makes the pod eligible for subsequent loops.
				{t: st.Add(5 * time.Minute), et: updatePodEvent, pod: pu5secUpdated},
				{t: st.Add(5*time.Minute + 10*time.Second), et: refreshEvent},
				{t: st.Add(5*time.Minute + 20*time.Second), et: refreshEvent},
				{t: st.Add(5*time.Minute + 25*time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu5secUpdated}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{5*time.Minute + 20*time.Second},
			observedLoopsWaited:    []int{2},
		},
		{
			desc: "Subsequent reactions do not emit a second loops waited sample",
			events: []event{
				{t: st, et: newPodEvent, pod: pu},
				{t: st.Add(10 * time.Second), et: refreshEvent},
				{t: st.Add(12 * time.Second), et: unhelpablePodEvent, pod: pu},
				{t: st.Add(20 * time.Second), et: refreshEvent},
				{t: st.Add(22 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu}}},
				{t: st.Add(30 * time.Second), et: updatePodEvent, pod: ps},
			},
			observedReactionType:   metrics.Unhelpable,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{12 * time.Second},
			observedLoopsWaited:    []int{1},
		},
		{
			desc: "Loops before unschedulableSince do not count even when past scale-up delay",
			events: []event{
				{t: st, et: newPodEvent, pod: pu5sec},
				{t: st.Add(3 * time.Second), et: refreshEvent},
				{t: st.Add(5 * time.Second), et: refreshEvent},
				{t: st.Add(6 * time.Second), et: scaleUpEvent, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{pu5sec}}},
			},
			observedReactionType:   metrics.ScaleUp,
			observedAllocationType: podutils.AllocationModeNone.String(),
			observedReactionTimes:  []time.Duration{time.Second},
			observedLoopsWaited:    []int{1},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				informerClientSet := fake.NewSimpleClientset()
				informerFactory := informers.NewSharedInformerFactory(informerClientSet, 0)
				testMetrics := &testReactionTimeMetrics{}
				fakeClock := clock.NewFakeClock(st)
				podsClassifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
				psObserver, err := newPodStateObserver(informerFactory, testMetrics, podsClassifier, &mockNpcCrdLister{unownedCccs: map[string]bool{"unowned-ccc": true}}, periodicCheckFrequency, fakeClock, Options{
					ExpendablePodsPriorityCutoff: -10,
					PodOwnershipFiltering:        true,
					AllowedSchedulers:            tc.allowedSchedulers,
					NewPodScaleUpDelay:           tc.newPodScaleUpDelay,
				})
				stopCh := make(chan struct{})
				defer close(stopCh)
				informerFactory.Start(stopCh)
				_ = informerFactory.WaitForCacheSync(stopCh)
				for _, e := range tc.events {
					fakeClock.SetTime(e.t)
					switch e.et {
					case newPodEvent:
						e.pod.CreationTimestamp.Time = fakeClock.Now()
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Create(context.TODO(), e.pod, metav1.CreateOptions{})
					case updatePodEvent:
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Update(context.TODO(), e.pod, metav1.UpdateOptions{})
					case deletePodEvent:
						err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Delete(context.TODO(), e.pod.Name, metav1.DeleteOptions{})
					case scaleUpEvent:
						psObserver.Process(context.TODO(), &ca_context.AutoscalingContext{}, e.scaleUp)
					case timeoutEvent:
						psObserver.reportTimeoutPods()
					case cleanUpEvent:
						psObserver.CleanUp()
					case classifiedAsSchedulable:
						psObserver.ObserveReaction([]*v1.Pod{e.pod}, metrics.NoActionNeeded)
					case unhelpablePodEvent:
						psObserver.ObserveReaction([]*v1.Pod{e.pod}, metrics.Unhelpable)
					case refreshEvent:
						psObserver.Refresh(t.Context())
					case ekUpsizeEvent:
						psObserver.ObserveReaction([]*v1.Pod{e.pod}, metrics.EkUpsize)
					case tombstoneDeleteEvent:
						psObserver.onDelete(cache.DeletedFinalStateUnknown{Key: e.pod.Namespace + "/" + e.pod.Name, Obj: e.pod})
					}
					assert.NoError(t, err)
					synctest.Wait()
				}
				if tc.observedReactionType == metrics.NoReaction {
					assert.Empty(t, testMetrics.calls)
					assert.Empty(t, testMetrics.loopCalls)
				} else {
					expectedCalls := make([]testReactionMetric, 0, len(tc.observedReactionTimes))
					for _, observedReactionTime := range tc.observedReactionTimes {
						expectedCalls = append(expectedCalls, testReactionMetric{
							duration:       observedReactionTime,
							systemPod:      tc.observedSystemPod,
							hasPVC:         tc.observedPVC,
							hasCSI:         tc.observedCSI,
							reactionType:   tc.observedReactionType,
							allocationType: tc.observedAllocationType,
						})
					}
					assert.ElementsMatch(t, expectedCalls, testMetrics.calls)
					expectedLoopsWaited := tc.observedLoopsWaited
					if expectedLoopsWaited == nil {
						expectedLoopsWaited = make([]int, len(expectedCalls))
					}
					expectedLoopCalls := make([]testLoopsWaitedMetric, 0, len(expectedLoopsWaited))
					for _, loopsWaited := range expectedLoopsWaited {
						expectedLoopCalls = append(expectedLoopCalls, testLoopsWaitedMetric{
							loopsWaited:  loopsWaited,
							reactionType: tc.observedReactionType,
						})
					}
					assert.ElementsMatch(t, expectedLoopCalls, testMetrics.loopCalls)
				}
				if len(tc.expectedFinalReactionType) > 0 {
					for uid, expectedReactionType := range tc.expectedFinalReactionType {
						finalState, found := psObserver.reportedPodStates[uid]
						if !found {
							finalState, found = psObserver.unreportedPodStates[uid]
						}
						assert.True(t, found, "Pod state not found for UID %s", uid)
						assert.Equal(t, expectedReactionType, finalState.reactionType)
					}
				}
			})
		})
	}
}

func TestCalculatePendingPods(t *testing.T) {
	testCases := []struct {
		name                string
		unreportedPodStates map[types.UID]*podStateData
		reportedPodStates   map[types.UID]*podStateData
		want                []podstatetypes.PendingPodsMetric
	}{
		{
			name:                "no pending pods",
			unreportedPodStates: map[types.UID]*podStateData{},
			reportedPodStates:   map[types.UID]*podStateData{},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "one unprocessed non-system pod",
			unreportedPodStates: map[types.UID]*podStateData{
				"p1": {reactionType: metrics.NoReaction, systemPod: false},
			},
			reportedPodStates: map[types.UID]*podStateData{},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "complex scenario",
			unreportedPodStates: map[types.UID]*podStateData{
				"p1":  {reactionType: metrics.NoReaction, systemPod: false},
				"p1s": {reactionType: metrics.NoReaction, systemPod: true},
			},
			reportedPodStates: map[types.UID]*podStateData{
				"p2":  {reactionType: metrics.ScaleUp, systemPod: false},
				"p3":  {reactionType: metrics.ScaleUp, systemPod: false},
				"p4":  {reactionType: metrics.Unhelpable, systemPod: false},
				"p5":  {reactionType: metrics.NoActionNeeded, systemPod: false},
				"p6":  {reactionType: metrics.Timeout, systemPod: false},
				"p7":  {reactionType: metrics.Scheduled, systemPod: false}, // Should be ignored.
				"p2s": {reactionType: metrics.EkUpsize, systemPod: true},
				"p3s": {reactionType: metrics.Unhelpable, systemPod: true},
				"p4s": {reactionType: metrics.Unhelpable, systemPod: true},
				"p5s": {reactionType: metrics.NoActionNeeded, systemPod: true},
				"p6s": {reactionType: metrics.Deleted, systemPod: true}, // Should be ignored.
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 1},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 2},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 2},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 1},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 1},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 2},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 1},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 1},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			observer := &PodStateObserver{
				npcCrdLister:        &mockNpcCrdLister{},
				unreportedPodStates: tc.unreportedPodStates,
				reportedPodStates:   tc.reportedPodStates,
			}
			result := observer.calculatePendingPods()
			assert.ElementsMatch(t, tc.want, result)
		})
	}
}

func TestCalculatePendingPodsLifecycle(t *testing.T) {
	// Temporarily override the metric registration function to prevent duplicate registration in tests.
	oldRegisterFunc := RegisterPendingPodsCollectorFunc
	RegisterPendingPodsCollectorFunc = func(collectFunc PendingPodsCalculationFunc) {}
	t.Cleanup(func() {
		RegisterPendingPodsCollectorFunc = oldRegisterFunc
	})
	var st = time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	var p = test.BuildTestPod("p1", 100, 1)
	var p2 = test.BuildTestPod("p2", 200, 2)
	var p3 = test.BuildTestPod("p3", 200, 2, func(p *v1.Pod) { p.Namespace = metav1.NamespaceSystem })
	var ps = test.BuildScheduledTestPod("p1", 100, 1, "some node")
	var pNominated = test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), withNominatedNode("node-1"))
	testCases := []struct {
		name   string
		events []event
		want   []podstatetypes.PendingPodsMetric
	}{
		{
			name:   "no pending pods",
			events: []event{},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "one unprocessed non-system pod",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "pod gets scheduled",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "pod gets deleted",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: deletePodEvent, pod: p, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "pod times out",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(metrics.MaxReactionTime + time.Second), et: timeoutEvent, pod: nil, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "pod counts as no_action_taken once a node is nominated for it",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{p}}},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: pNominated, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 1},
			},
		},
		{
			name: "pod counts as no_action_taken when already nominated on add",
			events: []event{
				{t: st, et: newPodEvent, pod: pNominated, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 1},
			},
		},
		{
			name: "reported pod updates to unable_to_provision after nomination is cleared",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{p}}},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: pNominated, scaleUp: nil},
				{t: st.Add(time.Second * 30), et: updatePodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 40), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: p}}}},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 1},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
		{
			name: "complex scenario",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 1), et: newPodEvent, pod: p2, scaleUp: nil},
				{t: st.Add(time.Second * 2), et: newPodEvent, pod: p3, scaleUp: nil}, // system pod
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{p}}},
				{t: st.Add(time.Second * 11), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: p2}}}},
				{t: st.Add(time.Second * 12), et: classifiedAsSchedulable, pod: p3, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsMetric{
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0},
				{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 1},
				{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0},
				{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 1},
				{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0},
				{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0},
				{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 1},
				{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				informerClientSet := fake.NewSimpleClientset()
				informerFactory := informers.NewSharedInformerFactory(informerClientSet, 0)
				testMetrics := &testReactionTimeMetrics{}
				fakeClock := clock.NewFakeClock(st)
				podsClassifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
				observer, err := newPodStateObserver(informerFactory, testMetrics, podsClassifier, &mockNpcCrdLister{}, time.Minute, fakeClock, Options{
					ExpendablePodsPriorityCutoff: -10,
				})
				assert.NoError(t, err)
				stopCh := make(chan struct{})
				defer close(stopCh)
				informerFactory.Start(stopCh)
				_ = informerFactory.WaitForCacheSync(stopCh)
				for _, e := range tc.events {
					fakeClock.SetTime(e.t)
					switch e.et {
					case newPodEvent:
						e.pod.CreationTimestamp.Time = fakeClock.Now()
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Create(context.TODO(), e.pod, metav1.CreateOptions{})
					case updatePodEvent:
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Update(context.TODO(), e.pod, metav1.UpdateOptions{})
					case deletePodEvent:
						err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Delete(context.TODO(), e.pod.Name, metav1.DeleteOptions{})
					case scaleUpEvent:
						observer.Process(context.TODO(), &ca_context.AutoscalingContext{}, e.scaleUp)
					case timeoutEvent:
						observer.reportTimeoutPods()
					case classifiedAsSchedulable:
						observer.ObserveReaction([]*v1.Pod{e.pod}, metrics.NoActionNeeded)
					}
					assert.NoError(t, err)
					synctest.Wait()
				}
				result := observer.calculatePendingPods()
				assert.ElementsMatch(t, tc.want, result)
			})
		})
	}
}

func TestCalculatePendingPodsPerCcc(t *testing.T) {
	testCases := []struct {
		name                string
		unreportedPodStates map[types.UID]*podStateData
		reportedPodStates   map[types.UID]*podStateData
		crds                []crd.CRD
		want                []podstatetypes.PendingPodsPerCccMetric
	}{
		{
			name:                "no pending pods",
			unreportedPodStates: map[types.UID]*podStateData{},
			reportedPodStates:   map[types.UID]*podStateData{},
			want:                []podstatetypes.PendingPodsPerCccMetric{},
		},
		{
			name:                "no pending pods, but CCCs exist",
			unreportedPodStates: map[types.UID]*podStateData{},
			reportedPodStates:   map[types.UID]*podStateData{},
			crds:                []crd.CRD{mockCrd{name: "test-ccc"}},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "one unprocessed non-system pod",
			unreportedPodStates: map[types.UID]*podStateData{
				"p1": {reactionType: metrics.NoReaction, systemPod: false, cccName: "test-ccc"},
			},
			reportedPodStates: map[types.UID]*podStateData{},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "complex scenario",
			unreportedPodStates: map[types.UID]*podStateData{
				"p1":  {reactionType: metrics.NoReaction, systemPod: false, cccName: "test-ccc"},
				"p1s": {reactionType: metrics.NoReaction, systemPod: true, cccName: "test-ccc-2"},
			},
			reportedPodStates: map[types.UID]*podStateData{
				"p2":  {reactionType: metrics.ScaleUp, systemPod: false, cccName: "test-ccc"},
				"p3":  {reactionType: metrics.ScaleUp, systemPod: false, cccName: "test-ccc"},
				"p4":  {reactionType: metrics.Unhelpable, systemPod: false, cccName: "test-ccc-2"},
				"p5":  {reactionType: metrics.NoActionNeeded, systemPod: false, cccName: "test-ccc-2"},
				"p6":  {reactionType: metrics.Timeout, systemPod: false, cccName: "test-ccc"},
				"p7":  {reactionType: metrics.Scheduled, systemPod: false, cccName: "test-ccc"}, // Should be ignored.
				"p2s": {reactionType: metrics.EkUpsize, systemPod: true, cccName: "test-ccc-2"},
				"p3s": {reactionType: metrics.Unhelpable, systemPod: true, cccName: "test-ccc-2"},
				"p4s": {reactionType: metrics.Unhelpable, systemPod: true, cccName: "test-ccc"},
				"p5s": {reactionType: metrics.NoActionNeeded, systemPod: true, cccName: "test-ccc"},
				"p6s": {reactionType: metrics.Deleted, systemPod: true, cccName: "test-ccc-2"}, // Should be ignored.
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 2}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 2}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 1}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 1}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 1}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 1}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 1}},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			observer := &PodStateObserver{
				npcCrdLister:        &mockNpcCrdLister{crds: tc.crds},
				unreportedPodStates: tc.unreportedPodStates,
				reportedPodStates:   tc.reportedPodStates,
			}
			result := observer.calculatePendingPodsPerCcc()
			assert.ElementsMatch(t, tc.want, result)
		})
	}
}

func TestCalculatePendingPodsPerCccLifecycle(t *testing.T) {
	// Temporarily override the metric registration function to prevent duplicate registration in tests.
	oldRegisterFunc := RegisterPendingPodsPerCccCollectorFunc
	RegisterPendingPodsPerCccCollectorFunc = func(collectFunc ccc.PendingPodsPerCccCalculationFunc) {}
	t.Cleanup(func() {
		RegisterPendingPodsPerCccCollectorFunc = oldRegisterFunc
	})
	var st = time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	var p = test.BuildTestPod("p1", 100, 1, withComputeClass("test-ccc"))
	var p2 = test.BuildTestPod("p2", 200, 2, withComputeClass("test-ccc-2"))
	var p3 = test.BuildTestPod("p3", 200, 2, withComputeClass("test-ccc"), func(p *v1.Pod) { p.Namespace = metav1.NamespaceSystem })
	var ps = test.BuildScheduledTestPod("p1", 100, 1, "some node")
	var pn = test.BuildTestPod("pn", 100, 1)
	var punowned = test.BuildTestPod("punowned", 100, 1, withComputeClass("unowned-ccc"))
	testCases := []struct {
		name        string
		events      []event
		crds        []crd.CRD
		want        []podstatetypes.PendingPodsPerCccMetric
		fallbackCcc string
	}{
		{
			name:   "no pending pods",
			events: []event{},
			want:   []podstatetypes.PendingPodsPerCccMetric{},
		},
		{
			name: "ignores unowned pod",
			events: []event{
				{t: st, et: newPodEvent, pod: punowned, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{},
		},
		{
			name: "one unprocessed non-system pod",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "one unprocessed non-system pod without CCC (without default)",
			events: []event{
				{t: st, et: newPodEvent, pod: pn, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
			fallbackCcc: "",
		},
		{
			name: "one unprocessed non-system pod without CCC (with default)",
			events: []event{
				{t: st, et: newPodEvent, pod: pn, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "default", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
			fallbackCcc: "default",
		},
		{
			name: "pod gets scheduled",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: updatePodEvent, pod: ps, scaleUp: nil},
			},
			crds: []crd.CRD{mockCrd{name: "test-ccc"}},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "pod gets deleted",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(time.Second * 20), et: deletePodEvent, pod: p, scaleUp: nil},
			},
			crds: []crd.CRD{mockCrd{name: "test-ccc"}},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "pod times out",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st.Add(metrics.MaxReactionTime + time.Second), et: timeoutEvent, pod: nil, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
		{
			name: "complex scenario",
			events: []event{
				{t: st, et: newPodEvent, pod: p, scaleUp: nil},
				{t: st, et: newPodEvent, pod: pn, scaleUp: nil},
				{t: st.Add(time.Second * 1), et: newPodEvent, pod: p2, scaleUp: nil},
				{t: st.Add(time.Second * 2), et: newPodEvent, pod: p3, scaleUp: nil}, // system pod
				{t: st.Add(time.Second * 10), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{p}}},
				{t: st.Add(time.Second * 11), et: scaleUpEvent, pod: nil, scaleUp: &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: p2}}}},
				{t: st.Add(time.Second * 12), et: classifiedAsSchedulable, pod: p3, scaleUp: nil},
			},
			want: []podstatetypes.PendingPodsPerCccMetric{
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 1}},
				{CccName: "test-ccc", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 1}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "test-ccc-2", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: false, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: false, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: false, Count: 1}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: true, Count: 0}},
				{CccName: "", PendingPodsMetric: podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: false, Count: 0}},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				informerClientSet := fake.NewSimpleClientset()
				informerFactory := informers.NewSharedInformerFactory(informerClientSet, 0)
				testMetrics := &testReactionTimeMetrics{}
				fakeClock := clock.NewFakeClock(st)
				podsClassifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
				observer, err := newPodStateObserver(informerFactory, testMetrics, podsClassifier, &mockNpcCrdLister{fallbackCcc: tc.fallbackCcc, crds: tc.crds, unownedCccs: map[string]bool{"unowned-ccc": true}}, time.Minute, fakeClock, Options{
					ExpendablePodsPriorityCutoff: -10,
					PodOwnershipFiltering:        true,
				})
				assert.NoError(t, err)
				stopCh := make(chan struct{})
				defer close(stopCh)
				informerFactory.Start(stopCh)
				_ = informerFactory.WaitForCacheSync(stopCh)
				for _, e := range tc.events {
					fakeClock.SetTime(e.t)
					switch e.et {
					case newPodEvent:
						e.pod.CreationTimestamp.Time = fakeClock.Now()
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Create(context.TODO(), e.pod, metav1.CreateOptions{})
					case updatePodEvent:
						_, err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Update(context.TODO(), e.pod, metav1.UpdateOptions{})
					case deletePodEvent:
						err = informerClientSet.CoreV1().Pods(e.pod.Namespace).Delete(context.TODO(), e.pod.Name, metav1.DeleteOptions{})
					case scaleUpEvent:
						observer.Process(context.TODO(), &ca_context.AutoscalingContext{}, e.scaleUp)
					case timeoutEvent:
						observer.reportTimeoutPods()
					case classifiedAsSchedulable:
						observer.ObserveReaction([]*v1.Pod{e.pod}, metrics.NoActionNeeded)
					}
					assert.NoError(t, err)
					synctest.Wait()
				}
				result := observer.calculatePendingPodsPerCcc()
				assert.ElementsMatch(t, tc.want, result)
			})
		})
	}
}

func BuildPVCVolume() v1.Volume {
	vol := v1.Volume{}
	vol.Name = "TestVolume"
	vol.PersistentVolumeClaim = &v1.PersistentVolumeClaimVolumeSource{
		ClaimName: "TestPVC",
	}
	return vol
}
func BuildCSIVolume() v1.Volume {
	vol := v1.Volume{}
	vol.Name = "TestVolume"
	vol.CSI = &v1.CSIVolumeSource{
		Driver: "TestDriver",
	}
	return vol
}

func markPodUnschedulableWithTime(ts time.Time) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		test.MarkUnschedulable()(pod)
		_, condition := podv1.GetPodCondition(&pod.Status, v1.PodScheduled)
		condition.LastTransitionTime.Time = ts
	}
}

// withPodScheduledCondition sets a False PodScheduled condition with the given
// reason, as kube-scheduler does for gated and unschedulable pods.
func withPodScheduledCondition(reason string, lastTransitionTime time.Time) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		pod.Status.Conditions = []v1.PodCondition{{
			Type:               v1.PodScheduled,
			Status:             v1.ConditionFalse,
			Reason:             reason,
			LastTransitionTime: metav1.Time{Time: lastTransitionTime},
		}}
	}
}

func withSchedulingGate(name string) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, v1.PodSchedulingGate{Name: name})
	}
}

// withNominatedNode sets the node nominated for the pod, as kube-scheduler does
// after preempting pods there.
func withNominatedNode(name string) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		pod.Status.NominatedNodeName = name
	}
}

// withPodScaleUpDelay sets the pod-scale-up-delay annotation.
func withPodScaleUpDelay(delay string) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[annotations.PodScaleUpDelayAnnotationKey] = delay
	}
}

func buildPodWithAnnotations(podName string, annotations map[string]string) *v1.Pod {
	pod := test.BuildTestPod(podName, 100, 1)
	pod.Annotations = annotations
	return pod
}

func withNodeSelector(k, v string) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		if pod.Spec.NodeSelector == nil {
			pod.Spec.NodeSelector = make(map[string]string)
		}
		pod.Spec.NodeSelector[k] = v
	}
}

func withComputeClass(computeClass string) func(*v1.Pod) {
	return withNodeSelector("cloud.google.com/compute-class", computeClass)
}

type mockNpcCrdLister struct {
	npc_lister.Lister
	fallbackCcc string
	crds        []crd.CRD
	unownedCccs map[string]bool
}

func (m *mockNpcCrdLister) IsNodeOwned(node *v1.Node) bool {
	return true
}

func (m *mockNpcCrdLister) IsPodOwned(pod *v1.Pod) bool {
	return !m.unownedCccs[pod.Spec.NodeSelector[gkelabels.ComputeClassLabel]]
}

func (m *mockNpcCrdLister) PodCrd(pod *v1.Pod) (crd.CRD, string, error) {
	if name, ok := pod.Spec.NodeSelector[gkelabels.ComputeClassLabel]; ok {
		return nil, name, nil
	}
	return nil, m.fallbackCcc, nil
}

func (m *mockNpcCrdLister) ListCrds() ([]crd.CRD, error) {
	return m.crds, nil
}

func (m *mockNpcCrdLister) Default() (string, string, bool) {
	if m.fallbackCcc != "" {
		return m.fallbackCcc, "cloud.google.com/compute-class", true
	}
	return "", "", false
}

type mockCrd struct {
	crd.CRD
	name string
}

func (m mockCrd) Name() string {
	return m.name
}

// annotatedCrd is a ComputeClass CRD with ownership annotations.
type annotatedCrd struct {
	crd.CRD
	name        string
	annotations map[string]string
}

func (c annotatedCrd) Name() string                   { return c.name }
func (c annotatedCrd) Label() string                  { return gkelabels.ComputeClassLabel }
func (c annotatedCrd) Annotations() map[string]string { return c.annotations }

func TestPodStateObserverStopsReportingPodsOwnedByAnotherInstance(t *testing.T) {
	st := time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC)
	solverCc := annotatedCrd{name: "solver-cc", annotations: map[string]string{options.AutoscalerNameAnnotation: options.SolverAutoscalerName}}
	unschedulablePod := test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), withComputeClass(solverCc.name))
	nominatedPod := test.BuildTestPod("p1", 100, 1, markPodUnschedulableWithTime(st), withComputeClass(solverCc.name), func(p *v1.Pod) { p.Status.NominatedNodeName = "some node" })
	scheduledPod := test.BuildTestPod("p1", 100, 1, withComputeClass(solverCc.name), func(p *v1.Pod) { p.Spec.NodeName = "some node" })
	ownedPod := test.BuildTestPod("p2", 100, 1, markPodUnschedulableWithTime(st.Add(2*time.Second)))
	scaleUp := &status.ScaleUpStatus{PodsTriggeredScaleUp: []*v1.Pod{unschedulablePod}}
	unhelpable := &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: unschedulablePod}}}
	unhelpableBoth := &status.ScaleUpStatus{PodsRemainUnschedulable: []status.NoScaleUpInfo{{Pod: unschedulablePod}, {Pod: ownedPod}}}
	standardNames := []string{options.UnannotatedAutoscalerName, options.StandardAutoscalerName}
	reaction := func(d time.Duration, reactionType metrics.ReactionType) testReactionMetric {
		return testReactionMetric{duration: d, reactionType: reactionType, allocationType: podutils.AllocationModeNone.String()}
	}

	type step struct {
		t              time.Time
		et             eventType
		pod            *v1.Pod
		scaleUp        *status.ScaleUpStatus
		createSolverCc bool
	}

	testCases := []struct {
		desc            string
		autoscalerNames []string // nil in a single CA
		steps           []step
		wantCalls       []testReactionMetric
		wantTrackedUIDs []types.UID
		wantPendingPods int
	}{
		{
			desc:            "owned pod is reported as usual",
			autoscalerNames: standardNames,
			steps: []step{
				// Pod owned because solver CCC is missing
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(20 * time.Second), et: updatePodEvent, pod: scheduledPod},
			},
			wantCalls: []testReactionMetric{reaction(20*time.Second, metrics.Scheduled)},
		},
		{
			desc:            "pod scheduled after solver ComputeClass is created is not reported",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: scheduledPod},
			},
		},
		{
			desc:            "pod deleted after solver ComputeClass is created is not reported",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(2 * time.Minute), et: deletePodEvent, pod: unschedulablePod},
			},
		},
		{
			desc:            "pod nominated after solver ComputeClass is created is not reported",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(15 * time.Second), et: updatePodEvent, pod: nominatedPod},
			},
		},
		{
			desc:            "pod scale-up reaction after solver ComputeClass is created is not reported",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(15 * time.Second), et: scaleUpEvent, scaleUp: scaleUp},
			},
		},
		{
			desc:            "pod unhelpable reaction after solver ComputeClass is created is not reported",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(15 * time.Second), et: scaleUpEvent, scaleUp: unhelpable},
			},
		},
		{
			desc:            "reported pod receiving reaction after solver ComputeClass is created is forgotten",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(10 * time.Second), et: scaleUpEvent, scaleUp: scaleUp},
				{t: st.Add(20 * time.Second), createSolverCc: true},
				{t: st.Add(25 * time.Second), et: scaleUpEvent, scaleUp: unhelpable},
			},
			wantCalls: []testReactionMetric{reaction(10*time.Second, metrics.ScaleUp)},
		},
		{
			desc:            "pod is not reported as timed out after solver ComputeClass is created",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(metrics.MaxReactionTime), et: timeoutEvent},
			},
		},
		{
			desc:            "unreported pod still owned at the periodic check is kept",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(30 * time.Second), et: timeoutEvent},
			},
			wantTrackedUIDs: []types.UID{unschedulablePod.UID},
			wantPendingPods: 1,
		},
		{
			desc:            "reported pod still owned at the periodic check counts as pending",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(10 * time.Second), et: scaleUpEvent, scaleUp: scaleUp},
				{t: st.Add(40 * time.Second), et: timeoutEvent},
			},
			wantCalls:       []testReactionMetric{reaction(10*time.Second, metrics.ScaleUp)},
			wantTrackedUIDs: []types.UID{unschedulablePod.UID},
			wantPendingPods: 1,
		},
		{
			desc:            "reported pod stops counting as pending after solver ComputeClass is created",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(10 * time.Second), et: scaleUpEvent, scaleUp: scaleUp},
				{t: st.Add(20 * time.Second), createSolverCc: true},
				{t: st.Add(40 * time.Second), et: timeoutEvent},
			},
			wantCalls: []testReactionMetric{reaction(10*time.Second, metrics.ScaleUp)},
		},
		{
			desc:            "reported pod is not reported again when scheduled after solver ComputeClass is created",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(10 * time.Second), et: scaleUpEvent, scaleUp: scaleUp},
				{t: st.Add(20 * time.Second), createSolverCc: true},
				{t: st.Add(40 * time.Second), et: timeoutEvent},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: scheduledPod},
			},
			wantCalls: []testReactionMetric{reaction(10*time.Second, metrics.ScaleUp)},
		},
		{
			desc:            "ObserveReaction drops unowned pod while reporting and keeping owned pod",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(2 * time.Second), et: newPodEvent, pod: ownedPod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(15 * time.Second), et: scaleUpEvent, scaleUp: unhelpableBoth},
			},
			wantCalls:       []testReactionMetric{reaction(13*time.Second, metrics.Unhelpable)},
			wantTrackedUIDs: []types.UID{ownedPod.UID},
			wantPendingPods: 1,
		},
		{
			desc:            "periodic check drops unreported unowned pod while keeping owned pod",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(2 * time.Second), et: newPodEvent, pod: ownedPod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(30 * time.Second), et: timeoutEvent},
			},
			wantTrackedUIDs: []types.UID{ownedPod.UID},
			wantPendingPods: 1,
		},
		{
			desc:            "periodic check drops reported unowned pod while keeping owned pod",
			autoscalerNames: standardNames,
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(2 * time.Second), et: newPodEvent, pod: ownedPod},
				{t: st.Add(10 * time.Second), et: scaleUpEvent, scaleUp: unhelpableBoth},
				{t: st.Add(20 * time.Second), createSolverCc: true},
				{t: st.Add(40 * time.Second), et: timeoutEvent},
			},
			wantCalls: []testReactionMetric{
				reaction(10*time.Second, metrics.Unhelpable),
				reaction(8*time.Second, metrics.Unhelpable),
			},
			wantTrackedUIDs: []types.UID{ownedPod.UID},
			wantPendingPods: 1,
		},
		{
			desc: "single CA reports the pod even after solver ComputeClass is created",
			steps: []step{
				{t: st, et: newPodEvent, pod: unschedulablePod},
				{t: st.Add(5 * time.Second), createSolverCc: true},
				{t: st.Add(30 * time.Second), et: timeoutEvent},
				{t: st.Add(2 * time.Minute), et: updatePodEvent, pod: scheduledPod},
			},
			wantCalls: []testReactionMetric{reaction(2*time.Minute, metrics.Scheduled)},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := fake.NewSimpleClientset()
				informerFactory := informers.NewSharedInformerFactory(client, 0)
				fakeClock := clock.NewFakeClock(st)
				testMetrics := &testReactionTimeMetrics{}
				// Start with no ComputeClasses, so standard owns the pod until
				// createSolverCc adds solverCc (e.g. Helm applying CRs after pods).
				base := npc_lister.NewMockCrdListerWithLabel(nil, gkelabels.ComputeClassLabel)
				ccLister := npc_lister.NewFilteredCccLister(base, tc.autoscalerNames)
				podsClassifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
				observer, err := newPodStateObserver(informerFactory, testMetrics, podsClassifier, ccLister, time.Minute, fakeClock, Options{
					ExpendablePodsPriorityCutoff: -10,
					PodOwnershipFiltering:        len(tc.autoscalerNames) > 0,
				})
				assert.NoError(t, err)

				stopCh := make(chan struct{})
				defer close(stopCh)
				informerFactory.Start(stopCh)
				informerFactory.WaitForCacheSync(stopCh)

				for _, s := range tc.steps {
					fakeClock.SetTime(s.t)
					switch {
					case s.createSolverCc:
						base.SetCrds([]crd.CRD{solverCc})
					case s.et == newPodEvent:
						pod := s.pod.DeepCopy()
						pod.CreationTimestamp.Time = fakeClock.Now()
						_, err = client.CoreV1().Pods(pod.Namespace).Create(t.Context(), pod, metav1.CreateOptions{})
						assert.NoError(t, err)
						synctest.Wait()
					case s.et == updatePodEvent:
						_, err = client.CoreV1().Pods(s.pod.Namespace).Update(t.Context(), s.pod.DeepCopy(), metav1.UpdateOptions{})
						assert.NoError(t, err)
						synctest.Wait()
					case s.et == deletePodEvent:
						err = client.CoreV1().Pods(s.pod.Namespace).Delete(t.Context(), s.pod.Name, metav1.DeleteOptions{})
						assert.NoError(t, err)
						synctest.Wait()
					case s.et == scaleUpEvent:
						observer.Process(t.Context(), &ca_context.AutoscalingContext{}, s.scaleUp)
					case s.et == timeoutEvent:
						observer.reportTimeoutPods()
					default:
						t.Fatalf("Unsupported event type %v", s.et)
					}
				}

				assert.ElementsMatch(t, tc.wantCalls, testMetrics.calls)
				observer.mux.Lock()
				var trackedUIDs []types.UID
				for uid := range observer.unreportedPodStates {
					trackedUIDs = append(trackedUIDs, uid)
				}
				for uid := range observer.reportedPodStates {
					trackedUIDs = append(trackedUIDs, uid)
				}
				observer.mux.Unlock()
				assert.ElementsMatch(t, tc.wantTrackedUIDs, trackedUIDs)
				pending := 0
				for _, m := range observer.calculatePendingPods() {
					pending += m.Count
				}
				assert.Equal(t, tc.wantPendingPods, pending)
			})
		})
	}
}

func TestNewPodStateObserverAlreadyStartedInformer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pendingPod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pending-pod",
				Namespace: "default",
				UID:       "pending-pod-uid",
			},
			Status: v1.PodStatus{
				Phase: v1.PodPending,
			},
		}
		client := fake.NewSimpleClientset(pendingPod)
		informerFactory := informers.NewSharedInformerFactory(client, 0)
		// Force pod informer registration before starting the factory so it is
		// already running and synced when newPodStateObserver attaches its handler.
		_ = informerFactory.Core().V1().Pods().Informer()

		stopCh := make(chan struct{})
		defer close(stopCh)
		informerFactory.Start(stopCh)
		informerFactory.WaitForCacheSync(stopCh)

		fakeClock := clock.NewFakeClock(time.Now())
		podsClassifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
		ccLister := npc_lister.NewMockCrdListerWithLabel(nil, gkelabels.ComputeClassLabel)
		observer, err := newPodStateObserver(informerFactory, &testReactionTimeMetrics{}, podsClassifier, ccLister, time.Minute, fakeClock, Options{})
		assert.NoError(t, err)
		synctest.Wait()

		observer.mux.Lock()
		_, tracked := observer.unreportedPodStates[pendingPod.UID]
		observer.mux.Unlock()
		assert.True(t, tracked)
	})
}
