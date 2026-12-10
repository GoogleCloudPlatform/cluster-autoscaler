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

package activity

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	ekvms_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	fakeclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupset"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	taintutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestScaleUpStatusProcessor(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	classifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})

	userPod := test.BuildTestPod("user-pod", 1000, 1000)
	sysPod := test.BuildTestPod("sys-pod", 100, 100, func(p *apiv1.Pod) {
		p.Namespace = metav1.NamespaceSystem
	})
	dsPod := test.BuildTestPod("ds-pod", 100, 100, func(p *apiv1.Pod) {
		p.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet", Controller: ptr.To(true)}}
	})
	fakePod := test.BuildTestPod("fake-pod", 100, 100, func(p *apiv1.Pod) {
		p.Annotations = map[string]string{fake.FakePodAnnotationKey: fake.FakePodAnnotationValue}
	})
	defragPod := test.BuildTestPod("defrag-pod", 100, 100, func(p *apiv1.Pod) {
		p.Annotations = map[string]string{defrag.ActiveMigrationPodAnnotation: "true"}
	})
	laPod := lookaheadbuffer.BuildTestLookaheadPod("", 6000, 20000, ekFamily)

	ekTemplate := ekvms_test.EkNode32("ek-template", 1000, 1000)
	e4aSepTemplate := withWorkloadSeparation(ekvms_test.E4aNode32("e4a-template", 1000, 1000))
	n2Template := nonResizableTestNode("n2-template")

	ekGroup := &fakeNodeGroup{id: "ek-group", template: framework.NewTestNodeInfo(ekTemplate)}
	e4aSepGroup := &fakeNodeGroup{id: "e4a-sep-group", template: framework.NewTestNodeInfo(e4aSepTemplate)}
	n2Group := &fakeNodeGroup{id: "n2-group", template: framework.NewTestNodeInfo(n2Template)}
	errGroup := &fakeNodeGroup{id: "err-group", err: errors.New("template error")}
	nilTemplateGroup := &fakeNodeGroup{id: "nil-template-group", template: nil}
	nilNodeGroup := &fakeNodeGroup{id: "nil-node-group", template: framework.NewNodeInfo(nil, nil)}

	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	e4aSepKey := workloadKey{machineFamily: e4aFamily, workloadID: testWorkloadID}

	for _, tc := range []struct {
		desc             string
		scaleUpStatus    *status.ScaleUpStatus
		wantLatestEvents map[workloadKey]WorkloadState
	}{
		{
			desc:             "nil scaleUpStatus",
			scaleUpStatus:    nil,
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "non-successful scale-up is ignored",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpNoOptionsAvailable,
				PodsTriggeredScaleUp: []*apiv1.Pod{userPod},
				ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: ekGroup}},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "empty ScaleUpInfos is ignored",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{userPod},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "scale-up triggered only by non-user pods (LA, system, DS, fake, defrag) is ignored",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{laPod, sysPod, dsPod, fakePod, defragPod},
				ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: ekGroup}},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "successful EK default scale-up with real user pod records activity",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{laPod, userPod},
				ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: ekGroup}},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc: "successful E4A separated workload scale-up with real user pod records activity",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{userPod},
				ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: e4aSepGroup}},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				e4aSepKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc: "non-resizable N2 scale-up with real user pod is ignored",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{userPod},
				ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: n2Group}},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "skips nil group, TemplateNodeInfo error, and nil template or node without dropping valid groups",
			scaleUpStatus: &status.ScaleUpStatus{
				Result:               status.ScaleUpSuccessful,
				PodsTriggeredScaleUp: []*apiv1.Pod{userPod},
				ScaleUpInfos: []nodegroupset.ScaleUpInfo{
					{Group: nil},
					{Group: errGroup},
					{Group: nilTemplateGroup},
					{Group: nilNodeGroup},
					{Group: ekGroup},
				},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			tracker := NewTracker(
				&fakeStrategyProvider{
					strategies: map[string]strategy.LookaheadPodStrategy{
						ekFamily:  enabledActivityStrategy(),
						e4aFamily: enabledActivityStrategy(),
					},
				},
				testMCPGetter,
				classifier,
				nil,
				taintutils.TaintConfig{},
				fakeclock.NewFakePassiveClock(now),
			)
			tracker.RecordRequestedCPU(nil)
			proc := NewScaleUpStatusProcessor(tracker)
			proc.Process(t.Context(), nil, tc.scaleUpStatus)

			if diff := cmp.Diff(tc.wantLatestEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("proc.Process() (%s) latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestScaleUpStatusProcessorNilTracker(t *testing.T) {
	proc := NewScaleUpStatusProcessor(nil)
	proc.Process(t.Context(), nil, &status.ScaleUpStatus{
		Result:               status.ScaleUpSuccessful,
		PodsTriggeredScaleUp: []*apiv1.Pod{test.BuildTestPod("user-pod", 1000, 1000)},
		ScaleUpInfos:         []nodegroupset.ScaleUpInfo{{Group: &fakeNodeGroup{id: "g"}}},
	})
}

type fakeNodeGroup struct {
	cloudprovider.NodeGroup
	id       string
	template *framework.NodeInfo
	err      error
}

func (f *fakeNodeGroup) Id() string {
	return f.id
}

func (f *fakeNodeGroup) TemplateNodeInfo(_ context.Context) (*framework.NodeInfo, error) {
	return f.template, f.err
}
