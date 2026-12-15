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
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/mock"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/client-go/informers"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/component-base/metrics/testutil"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	npc_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	cc_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	cb_metrics "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/capacitybuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/filter"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/podstate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podsharding"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podtopologyspread"
	metrics_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/safeguard"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/callbacks"
	cbprocessors "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/podinjection"
	podinjectionbackoff "sigs.k8s.io/cluster-autoscaler/pkg/processors/podinjection/backoff"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type mockScaleToZeroProcessor struct {
	called                   bool
	receivedPods             []*v1.Pod
	receivedOtherPendingPods []*v1.Pod
}

func (m *mockScaleToZeroProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods, otherPendingPods []*v1.Pod) ([]*v1.Pod, error) {
	m.called = true
	m.receivedPods = unschedulablePods
	m.receivedOtherPendingPods = otherPendingPods
	return unschedulablePods, nil
}

func (m *mockScaleToZeroProcessor) Drainable(drainContext *drainability.DrainContext, pod *v1.Pod, node *framework.NodeInfo) drainability.Status {
	return drainability.NewUndefinedStatus()
}

func (m *mockScaleToZeroProcessor) Name() string {
	return "mockScaleToZeroProcessor"
}

type mockDefaultPodListProcessor struct {
	called                  bool
	scaleToZeroCalledBefore bool
	scaleToZero             *mockScaleToZeroProcessor
	receivedPods            []*v1.Pod
}

func (m *mockDefaultPodListProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	m.called = true
	m.receivedPods = unschedulablePods
	if m.scaleToZero != nil {
		m.scaleToZeroCalledBefore = m.scaleToZero.called
	}
	return unschedulablePods, nil
}

type mockCccLister struct {
	npc_lister.Lister
	ownership map[string]bool
}

func (m *mockCccLister) IsNodeOwned(node *v1.Node) bool {
	return true
}

func (m *mockCccLister) IsPodOwned(pod *v1.Pod) bool {
	if ccc := pod.Spec.NodeSelector[gkelabels.ComputeClassLabel]; ccc != "" {
		return m.ownership[ccc]
	}
	return m.ownership[pod.Name]
}

func (m *mockDefaultPodListProcessor) CleanUp() {}

func TestScaleToZeroLateRun(t *testing.T) {
	testCases := []struct {
		name                   string
		scaleToZeroLateRunFlag bool
		expectScaleToZeroEarly bool
	}{
		{
			name:                   "ScaleToZero late run disabled",
			scaleToZeroLateRunFlag: false,
			expectScaleToZeroEarly: true,
		},
		{
			name:                   "ScaleToZero late run enabled",
			scaleToZeroLateRunFlag: true,
			expectScaleToZeroEarly: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			boolFlags := map[string]bool{
				experiments.ScaleToZeroLateRunFlag: tc.scaleToZeroLateRunFlag,
			}
			em := experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, map[string]string{})

			scaleToZero := &mockScaleToZeroProcessor{}
			defaultPodListProcessor := &mockDefaultPodListProcessor{scaleToZero: scaleToZero}

			processor := &GkeInternalPodListProcessor{
				scaleToZeroProcessor:      scaleToZero,
				defaultPodListerProcessor: defaultPodListProcessor,
				experimentsManager:        em,
				podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
			}

			if _, err := processor.Process(context.TODO(), &ca_context.AutoscalingContext{}, []*v1.Pod{}); err != nil {
				t.Fatalf("processor.Process() unexpected error: %v", err)
			}

			if !scaleToZero.called {
				t.Errorf("Expected scaleToZeroProcessor to be called")
			}
			if !defaultPodListProcessor.called {
				t.Errorf("Expected defaultPodListProcessor to be called")
			}

			if defaultPodListProcessor.scaleToZeroCalledBefore != tc.expectScaleToZeroEarly {
				t.Errorf("Expected scaleToZeroProcessor called before defaultPodListProcessor: %v, got: %v", tc.expectScaleToZeroEarly, defaultPodListProcessor.scaleToZeroCalledBefore)
			}
		})
	}
}

type mockDefragProcessor struct {
	called          bool
	cleanedUp       bool
	pickedCandidate bool
	podsToReturn    []*v1.Pod
	err             error
}

func (m *mockDefragProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	m.called = true
	if !m.pickedCandidate {
		return unschedulablePods, m.err
	}
	if m.podsToReturn != nil {
		return m.podsToReturn, m.err
	}
	return unschedulablePods, m.err
}

func (m *mockDefragProcessor) DefragPickedCandidate() bool {
	return m.pickedCandidate
}

func (m *mockDefragProcessor) CleanUp() {
	m.cleanedUp = true
}

type mockCSNBufferConsumptionProcessor struct {
	called       bool
	cleanedUp    bool
	receivedPods []*v1.Pod
	podsToReturn []*v1.Pod
	err          error
}

func (m *mockCSNBufferConsumptionProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	m.called = true
	m.receivedPods = unschedulablePods
	if m.podsToReturn != nil {
		return m.podsToReturn, m.err
	}
	return unschedulablePods, m.err
}

func (m *mockCSNBufferConsumptionProcessor) CleanUp() {
	m.cleanedUp = true
}

func TestNewGkeInternalPodListProcessorNil(t *testing.T) {
	processor := NewGkeInternalPodListProcessor(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if processor.defragProcessor != nil {
		t.Errorf("Expected defragProcessor to be strictly nil")
	}
	if processor.csnBufferConsumptionProcessor != nil {
		t.Errorf("Expected csnBufferConsumptionProcessor to be strictly nil")
	}
}

func TestDefragAndCSNBufferConsumptionInPodListProcessor(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 1)
	p2 := test.BuildTestPod("p2", 200, 2)

	initialPods := []*v1.Pod{p1}

	testCases := []struct {
		name                         string
		defragPickedCandidate        bool
		defragErr                    error
		defragReturnPods             []*v1.Pod
		csnErr                       error
		expectCSNReceivedPods        []*v1.Pod
		expectErr                    bool
		expectUnschedulablePodsCount int
	}{
		{
			name:                         "Defrag candidate not picked, CSN receives unschedulable pods",
			defragPickedCandidate:        false,
			defragReturnPods:             []*v1.Pod{p1, p2},
			expectCSNReceivedPods:        []*v1.Pod{p1},
			expectUnschedulablePodsCount: 1,
		},
		{
			name:                         "Defrag picked candidate, CSN receives nil pods",
			defragPickedCandidate:        true,
			defragReturnPods:             []*v1.Pod{p1, p2},
			expectCSNReceivedPods:        nil,
			expectUnschedulablePodsCount: 2,
		},
		{
			name:                         "Defrag fails with error, defragPickedCandidate treated as false",
			defragPickedCandidate:        true, // Set on mock to ensure DefragPickedCandidate() isn't queried on error
			defragErr:                    errors.New("defrag failed"),
			defragReturnPods:             []*v1.Pod{p1, p2},
			expectCSNReceivedPods:        []*v1.Pod{p1},
			expectUnschedulablePodsCount: 1,
		},
		{
			name:                  "CSN processor fails with error",
			defragPickedCandidate: false,
			defragReturnPods:      []*v1.Pod{p1},
			csnErr:                errors.New("csn failed"),
			expectCSNReceivedPods: []*v1.Pod{p1},
			expectErr:             true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defragMock := &mockDefragProcessor{
				pickedCandidate: tc.defragPickedCandidate,
				err:             tc.defragErr,
				podsToReturn:    tc.defragReturnPods,
			}
			csnMock := &mockCSNBufferConsumptionProcessor{
				err: tc.csnErr,
			}
			defaultPodListProcessor := &mockDefaultPodListProcessor{}

			processor := &GkeInternalPodListProcessor{
				defaultPodListerProcessor:     defaultPodListProcessor,
				defragProcessor:               defragMock,
				csnBufferConsumptionProcessor: csnMock,
				podStatusAggregator:           metrics_processors.NewPodStatusAggregator(),
				experimentsManager:            experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{}, map[string]string{}),
			}

			res, err := processor.Process(context.TODO(), &ca_context.AutoscalingContext{}, initialPods)
			if (err != nil) != tc.expectErr {
				t.Fatalf("Expected error: %v, got: %v", tc.expectErr, err)
			}
			if tc.expectErr {
				return
			}

			if !defragMock.called {
				t.Errorf("Expected defragProcessor to be called")
			}
			if !csnMock.called {
				t.Errorf("Expected csnBufferConsumptionProcessor to be called")
			}
			if diff := cmp.Diff(tc.expectCSNReceivedPods, csnMock.receivedPods); diff != "" {
				t.Errorf("csnBufferConsumptionProcessor received unexpected pods diff (-want +got):\n%s", diff)
			}
			if len(res) != tc.expectUnschedulablePodsCount {
				t.Errorf("Expected %d unschedulable pods returned, got %d", tc.expectUnschedulablePodsCount, len(res))
			}
		})
	}
}

func TestGkeInternalPodListProcessorCleanUp(t *testing.T) {
	defragMock := &mockDefragProcessor{}
	csnMock := &mockCSNBufferConsumptionProcessor{}
	defaultPodListProcessor := &mockDefaultPodListProcessor{}

	processor := &GkeInternalPodListProcessor{
		defaultPodListerProcessor:     defaultPodListProcessor,
		defragProcessor:               defragMock,
		csnBufferConsumptionProcessor: csnMock,
	}

	processor.CleanUp()

	if !defragMock.cleanedUp {
		t.Errorf("Expected defragProcessor.CleanUp to be called")
	}
	if !csnMock.cleanedUp {
		t.Errorf("Expected csnBufferConsumptionProcessor.CleanUp to be called")
	}
}

// fakeFairnessLoop counts the fairness loops started.
type fakeFairnessLoop struct {
	started int
}

func (f *fakeFairnessLoop) StartLoop() {
	f.started++
}

// loopRecordingDefragProcessor records how many fairness loops were started
// when defrag ran.
type loopRecordingDefragProcessor struct {
	mockDefragProcessor
	loop           *fakeFairnessLoop
	loopsAtProcess int
}

func (p *loopRecordingDefragProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	p.loopsAtProcess = p.loop.started
	return p.mockDefragProcessor.Process(ctx, autoscalingCtx, unschedulablePods)
}

func TestGkeInternalPodListProcessorStartsFairnessLoopBeforeDefrag(t *testing.T) {
	loop := &fakeFairnessLoop{}
	defrag := &loopRecordingDefragProcessor{loop: loop}
	processor := &GkeInternalPodListProcessor{
		defaultPodListerProcessor: &mockDefaultPodListProcessor{},
		defragProcessor:           defrag,
		fairnessLoop:              loop,
		podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
		experimentsManager:        experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{}, map[string]string{}),
	}

	if _, err := processor.Process(t.Context(), &ca_context.AutoscalingContext{}, nil); err != nil {
		t.Fatalf("Process() failed: %v", err)
	}

	if defrag.loopsAtProcess != 1 {
		t.Errorf("Process() started %d fairness loops before running defrag, want 1", defrag.loopsAtProcess)
	}
}

type observedReaction struct {
	systemPod    bool
	reactionType metrics.ReactionType
}

type mockReactionTimeMetrics struct {
	reactions []observedReaction
}

func (m *mockReactionTimeMetrics) ObserveFirstReactionTime(_ time.Duration, systemPod bool, _ bool, _ bool, reactionType metrics.ReactionType, _ string) {
	m.reactions = append(m.reactions, observedReaction{
		systemPod:    systemPod,
		reactionType: reactionType,
	})
}

func (m *mockReactionTimeMetrics) ObservePodLoopsWaited(_ int, _ metrics.ReactionType) {}

// newTestPodStateObserver returns a PodStateObserver that already tracks the
// given pending pods, and the fake that records the reactions it reports.
// It must be called inside a synctest bubble.
func newTestPodStateObserver(t *testing.T, pendingPods ...*v1.Pod) (*podstate.PodStateObserver, *mockReactionTimeMetrics) {
	t.Helper()
	kubeClient := kubefake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(kubeClient, 0)
	reactionMetrics := &mockReactionTimeMetrics{}
	observer, err := podstate.NewPodStateObserver(
		informerFactory,
		reactionMetrics,
		systempods.NewClassifier([]string{metav1.NamespaceSystem}),
		npc_lister.NewMockCrdLister(nil),
		podstate.Options{
			ExpendablePodsPriorityCutoff: -10,
		},
	)
	if err != nil {
		t.Fatalf("NewPodStateObserver() unexpected error: %v", err)
	}

	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	informerFactory.Start(stopCh)
	informerFactory.WaitForCacheSync(stopCh)

	for _, pod := range pendingPods {
		if _, err := kubeClient.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Create(%s/%s) unexpected error: %v", pod.Namespace, pod.Name, err)
		}
	}
	synctest.Wait()
	return observer, reactionMetrics
}

func TestScaleToZeroObservesPodState(t *testing.T) {
	systemPod := buildTestPod(metav1.NamespaceSystem, "kube-dns", func(p *v1.Pod) {
		p.UID = types.UID("kube-dns-uid")
	})
	userPod := buildTestPod(namespaceDefault, "user-pod", func(p *v1.Pod) {
		p.UID = types.UID("user-pod-uid")
	})

	testCases := []struct {
		name                   string
		scaleToZeroLateRunFlag bool
		unschedulablePods      []*v1.Pod
		wantRemainingPods      []*v1.Pod
		wantReactions          []observedReaction
	}{
		{
			name:                   "system pod filtered on 0-node cluster observes NoActionNeeded (early run)",
			scaleToZeroLateRunFlag: false,
			unschedulablePods:      []*v1.Pod{systemPod},
			wantRemainingPods:      []*v1.Pod{},
			wantReactions: []observedReaction{
				{
					systemPod:    true,
					reactionType: metrics.NoActionNeeded,
				},
			},
		},
		{
			name:                   "system pod filtered on 0-node cluster observes NoActionNeeded (late run)",
			scaleToZeroLateRunFlag: true,
			unschedulablePods:      []*v1.Pod{systemPod},
			wantRemainingPods:      []*v1.Pod{},
			wantReactions: []observedReaction{
				{
					systemPod:    true,
					reactionType: metrics.NoActionNeeded,
				},
			},
		},
		{
			name:                   "user pod pending on 0-node cluster prevents filtering and does not observe NoActionNeeded",
			scaleToZeroLateRunFlag: false,
			unschedulablePods:      []*v1.Pod{systemPod, userPod},
			wantRemainingPods:      []*v1.Pod{systemPod, userPod},
			wantReactions:          nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			synctest.Test(t, func(t *testing.T) {
				observer, reactionMetrics := newTestPodStateObserver(t, tc.unschedulablePods...)

				classifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
				scaleToZero := NewScaleToZeroPodListProcessor(filter.NewMetricsFilter(), 5*time.Minute, classifier)
				em := experiments.NewMockManagerWithOptions(
					version.Version{},
					map[string]bool{experiments.ScaleToZeroLateRunFlag: tc.scaleToZeroLateRunFlag},
					map[string]string{},
				)

				processor := &GkeInternalPodListProcessor{
					scaleToZeroProcessor:      scaleToZero,
					defaultPodListerProcessor: &mockDefaultPodListProcessor{},
					podStateObserver:          observer,
					podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
					experimentsManager:        em,
				}

				autoscalingCtx := &ca_context.AutoscalingContext{
					ClusterSnapshot: snapshot,
				}

				gotPods, err := processor.Process(context.Background(), autoscalingCtx, tc.unschedulablePods)
				if err != nil {
					t.Fatalf("processor.Process() unexpected error: %v", err)
				}

				if diff := cmp.Diff(tc.wantRemainingPods, gotPods, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("processor.Process() remaining pods diff (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantReactions, reactionMetrics.reactions, cmp.AllowUnexported(observedReaction{})); diff != "" {
					t.Errorf("observed reactions diff (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// mockFilterOutSchedulable mimics FilterOutSchedulable: it places the pods that
// fit in the cluster snapshot, drops both them and the pods it skipped from the
// list, and sets GracefulDegradationLoopCount to the given value.
type mockFilterOutSchedulable struct {
	fits          map[*v1.Pod]string // pod -> node it fits on
	skipped       []*v1.Pod
	degradedLoops int
}

func (m *mockFilterOutSchedulable) Process(_ context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	for pod, nodeName := range m.fits {
		if err := autoscalingCtx.ClusterSnapshot.ForceAddPod(pod, nodeName); err != nil {
			return nil, err
		}
	}
	autoscalingCtx.GracefulDegradationLoopCount = m.degradedLoops
	return slices.DeleteFunc(slices.Clone(unschedulablePods), func(pod *v1.Pod) bool {
		_, fits := m.fits[pod]
		return fits || slices.Contains(m.skipped, pod)
	}), nil
}

func (m *mockFilterOutSchedulable) CleanUp() {}

func TestGracefulDegradationObservesPodState(t *testing.T) {
	newPod := func(name string) *v1.Pod {
		return buildTestPod(namespaceDefault, name, func(p *v1.Pod) {
			p.UID = types.UID(name + "-uid")
		})
	}
	fitsOnNode, fitsOnUpcomingNode, skipped := newPod("fits-on-node"), newPod("fits-on-upcoming-node"), newPod("skipped")
	noActionNeeded := observedReaction{systemPod: false, reactionType: metrics.NoActionNeeded}

	// loop is what FilterOutSchedulable does in one CA loop, and the reactions
	// observed in that loop.
	type loop struct {
		fits          map[*v1.Pod]string
		skipped       []*v1.Pod
		degradedLoops int
		wantReactions []observedReaction
	}
	testCases := []struct {
		name  string
		loops []loop
	}{
		{
			name: "not degraded: pods that fit observe NoActionNeeded",
			loops: []loop{{
				fits:          map[*v1.Pod]string{fitsOnNode: "node", fitsOnUpcomingNode: "upcoming-node"},
				wantReactions: []observedReaction{noActionNeeded, noActionNeeded},
			}},
		},
		{
			name: "degraded: pods that fit observe NoActionNeeded, skipped pod is not observed",
			loops: []loop{{
				fits:          map[*v1.Pod]string{fitsOnNode: "node", fitsOnUpcomingNode: "upcoming-node"},
				skipped:       []*v1.Pod{skipped},
				degradedLoops: 1,
				wantReactions: []observedReaction{noActionNeeded, noActionNeeded},
			}},
		},
		{
			name: "degradation ends: pod skipped while degraded observes NoActionNeeded once it fits",
			loops: []loop{
				{skipped: []*v1.Pod{skipped}, degradedLoops: 1},
				{fits: map[*v1.Pod]string{skipped: "node"}, wantReactions: []observedReaction{noActionNeeded}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			upcomingNode := test.BuildTestNode("upcoming-node", 1000, 1000)
			upcomingNode.Annotations = map[string]string{annotations.NodeUpcomingAnnotation: "true"}
			for _, node := range []*v1.Node{test.BuildTestNode("node", 1000, 1000), upcomingNode} {
				if err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)); err != nil {
					t.Fatalf("AddNodeInfo(%s) unexpected error: %v", node.Name, err)
				}
			}
			synctest.Test(t, func(t *testing.T) {
				unschedulablePods := []*v1.Pod{fitsOnNode, fitsOnUpcomingNode, skipped}
				observer, reactionMetrics := newTestPodStateObserver(t, unschedulablePods...)
				for i, l := range tc.loops {
					reactionMetrics.reactions = nil
					processor := &GkeInternalPodListProcessor{
						defaultPodListerProcessor: &mockFilterOutSchedulable{fits: l.fits, skipped: l.skipped, degradedLoops: l.degradedLoops},
						podStateObserver:          observer,
						podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
						experimentsManager:        experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{}, map[string]string{}),
					}
					autoscalingCtx := &ca_context.AutoscalingContext{
						ClusterSnapshot: snapshot,
					}

					if _, err := processor.Process(context.Background(), autoscalingCtx, unschedulablePods); err != nil {
						t.Fatalf("loop %d: processor.Process() unexpected error: %v", i+1, err)
					}

					if diff := cmp.Diff(l.wantReactions, reactionMetrics.reactions, cmp.AllowUnexported(observedReaction{})); diff != "" {
						t.Errorf("loop %d: observed reactions diff (-want +got):\n%s", i+1, diff)
					}
				}
			})
		})
	}
}

// mockBufferPodsInjector reports the pods it gets to the capacity buffer
// observer as injected, as the capacity buffer pod injection processor does.
type mockBufferPodsInjector struct {
	observer *cb_metrics.FakePodStateObserver
}

func (m *mockBufferPodsInjector) Process(_ context.Context, _ *ca_context.AutoscalingContext, unschedulablePods []*v1.Pod) ([]*v1.Pod, error) {
	m.observer.ObserveInjectedPods(unschedulablePods)
	return unschedulablePods, nil
}

func (m *mockBufferPodsInjector) CleanUp() {}

type mockBufferReactionTimeObserver struct {
	reactions []metrics.ReactionType
}

func (m *mockBufferReactionTimeObserver) ObserveCapacityBufferFakePodReactionTime(_ time.Duration, _, _, _ bool, reactionType metrics.ReactionType, _, _ string) {
	m.reactions = append(m.reactions, reactionType)
}

func TestCSNBufferConsumptionObservesPodState(t *testing.T) {
	pod := buildTestPod(namespaceDefault, "pod", func(p *v1.Pod) {
		p.UID = "pod-uid"
	})
	bufferPod := buildTestPod(namespaceDefault, "buffer-pod", func(p *v1.Pod) {
		p.UID = "buffer-pod-uid"
		p.Annotations = map[string]string{cbprocessors.CapacityBufferFakePodAnnotationKey: cbprocessors.CapacityBufferFakePodAnnotationValue}
	})
	buffer := &v1beta1.CapacityBuffer{ObjectMeta: metav1.ObjectMeta{Name: "buffer", UID: "buffer-uid"}}

	testCases := []struct {
		name                  string
		consumedPod           *v1.Pod
		defragPickedCandidate bool
		wantReactions         []observedReaction
		wantBufferReactions   []metrics.ReactionType
	}{
		{
			name:          "pod scheduled on a standby node observes NoActionNeeded",
			consumedPod:   pod,
			wantReactions: []observedReaction{{systemPod: false, reactionType: metrics.NoActionNeeded}},
		},
		{
			name:                "capacity buffer whose pods are scheduled on a standby node observes NoActionNeeded",
			consumedPod:         bufferPod,
			wantBufferReactions: []metrics.ReactionType{metrics.NoActionNeeded},
		},
		{
			name:                  "defrag picked a candidate: pods are not considered for standby nodes, nothing observed",
			consumedPod:           pod,
			defragPickedCandidate: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				unschedulablePods := []*v1.Pod{pod, bufferPod}
				observer, reactionMetrics := newTestPodStateObserver(t, pod)
				bufferMetrics := &mockBufferReactionTimeObserver{}
				registry := fakepods.NewRegistry(map[types.UID]*v1beta1.CapacityBuffer{bufferPod.UID: buffer})
				cbObserver := cb_metrics.NewFakePodStateObserver(systempods.NewClassifier([]string{metav1.NamespaceSystem}), bufferMetrics, registry, clock.RealClock{}, false)

				processor := &GkeInternalPodListProcessor{
					defaultPodListerProcessor:     &mockBufferPodsInjector{observer: cbObserver},
					defragProcessor:               &mockDefragProcessor{pickedCandidate: tc.defragPickedCandidate},
					csnBufferConsumptionProcessor: &mockCSNBufferConsumptionProcessor{podsToReturn: withoutPod(unschedulablePods, tc.consumedPod)},
					podStateObserver:              observer,
					cbFakePodStateObserver:        cbObserver,
					podStatusAggregator:           metrics_processors.NewPodStatusAggregator(),
					experimentsManager:            experiments.NewMockManager(),
				}

				if _, err := processor.Process(context.Background(), &ca_context.AutoscalingContext{}, unschedulablePods); err != nil {
					t.Fatalf("processor.Process() unexpected error: %v", err)
				}

				if diff := cmp.Diff(tc.wantReactions, reactionMetrics.reactions, cmp.AllowUnexported(observedReaction{})); diff != "" {
					t.Errorf("observed reactions diff (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantBufferReactions, bufferMetrics.reactions); diff != "" {
					t.Errorf("observed capacity buffer reactions diff (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// withoutPod returns a copy of pods without the given pod.
func withoutPod(pods []*v1.Pod, pod *v1.Pod) []*v1.Pod {
	return slices.DeleteFunc(slices.Clone(pods), func(p *v1.Pod) bool { return p == pod })
}

type mockZonalCloudProvider struct {
	zones []string
}

func (m mockZonalCloudProvider) GetAutoprovisioningLocations() []string {
	return m.zones
}

func TestPodTopologySpreadObservesPodState(t *testing.T) {
	ptsConstraint := v1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       v1.LabelTopologyZone,
		WhenUnsatisfiable: v1.DoNotSchedule,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}
	newPTSPod := func(name string, cpuMillis int64, extraAnnotations map[string]string) *v1.Pod {
		return buildTestPod(namespaceDefault, name, func(p *v1.Pod) {
			p.UID = types.UID(name + "-uid")
			p.Labels = map[string]string{"app": "web"}
			p.Annotations = extraAnnotations
			p.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = *resource.NewMilliQuantity(cpuMillis, resource.DecimalSI)
			p.Spec.TopologySpreadConstraints = []v1.TopologySpreadConstraint{ptsConstraint}
		})
	}

	schedulablePod := newPTSPod("pts-schedulable", 100, nil)
	tooLargePod := newPTSPod("pts-too-large", 5000, nil)
	bufferPod := newPTSPod("pts-buffer-pod", 100, map[string]string{
		cbprocessors.CapacityBufferFakePodAnnotationKey: cbprocessors.CapacityBufferFakePodAnnotationValue,
	})
	buffer := &v1beta1.CapacityBuffer{ObjectMeta: metav1.ObjectMeta{Name: "buffer", UID: "buffer-uid"}}

	testCases := []struct {
		name                string
		unschedulablePods   []*v1.Pod
		upcomingNode        bool
		wantRemainingNames  []string
		wantReactions       []observedReaction
		wantBufferReactions []metrics.ReactionType
	}{
		{
			name:              "PTS pod scheduled on ready node observes NoActionNeeded",
			unschedulablePods: []*v1.Pod{schedulablePod},
			wantReactions:     []observedReaction{{systemPod: false, reactionType: metrics.NoActionNeeded}},
		},
		{
			name:              "PTS pod scheduled on upcoming node observes NoActionNeeded",
			unschedulablePods: []*v1.Pod{schedulablePod},
			upcomingNode:      true,
			wantReactions:     []observedReaction{{systemPod: false, reactionType: metrics.NoActionNeeded}},
		},
		{
			name:                "capacity buffer PTS pod scheduled on node observes NoActionNeeded",
			unschedulablePods:   []*v1.Pod{bufferPod},
			wantBufferReactions: []metrics.ReactionType{metrics.NoActionNeeded},
		},
		{
			name:               "PTS pod that does not fit remains unschedulable and is not observed",
			unschedulablePods:  []*v1.Pod{tooLargePod},
			wantRemainingNames: []string{tooLargePod.Name},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			node := test.BuildTestNode("node-zone-a", 1000, 1000)
			node.Labels = map[string]string{v1.LabelTopologyZone: "us-central1-a"}
			if tc.upcomingNode {
				node.Annotations = map[string]string{annotations.NodeUpcomingAnnotation: "true"}
			}
			if err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)); err != nil {
				t.Fatalf("AddNodeInfo() unexpected error: %v", err)
			}

			synctest.Test(t, func(t *testing.T) {
				observer, reactionMetrics := newTestPodStateObserver(t, schedulablePod, tooLargePod)
				bufferMetrics := &mockBufferReactionTimeObserver{}
				registry := fakepods.NewRegistry(map[types.UID]*v1beta1.CapacityBuffer{bufferPod.UID: buffer})
				cbObserver := cb_metrics.NewFakePodStateObserver(systempods.NewClassifier([]string{metav1.NamespaceSystem}), bufferMetrics, registry, clock.RealClock{}, false)

				em := experiments.NewMockManager(experiments.PodTopologySpreadZonalMinCAVersionFlag)
				pts := podtopologyspread.NewPodTopologySpreadProcessor(
					[]podtopologyspread.PTSDomainDiscovery{
						podtopologyspread.NewZonalDomainDiscovery(em, mockZonalCloudProvider{zones: []string{"us-central1-a", "us-central1-b"}}),
					},
					nil,
				)

				processor := &GkeInternalPodListProcessor{
					defaultPodListerProcessor:  &mockBufferPodsInjector{observer: cbObserver},
					podTopologySpreadProcessor: safeguard.NewSafeguardedPodListProcessor(pts, metrics.TopologySpreadMutation, false),
					podStateObserver:           observer,
					cbFakePodStateObserver:     cbObserver,
					podStatusAggregator:        metrics_processors.NewPodStatusAggregator(),
					experimentsManager:         em,
				}

				input := slices.Clone(tc.unschedulablePods)
				gotPods, err := processor.Process(t.Context(), &ca_context.AutoscalingContext{ClusterSnapshot: snapshot}, input)
				if err != nil {
					t.Fatalf("processor.Process() unexpected error: %v", err)
				}
				if diff := cmp.Diff(tc.unschedulablePods, input); diff != "" {
					t.Errorf("processor.Process() mutated caller slice (-want +got):\n%s", diff)
				}

				var gotNames []string
				for _, p := range gotPods {
					gotNames = append(gotNames, p.Name)
				}
				if diff := cmp.Diff(tc.wantRemainingNames, gotNames, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("processor.Process() remaining pod names diff (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantReactions, reactionMetrics.reactions, cmp.AllowUnexported(observedReaction{})); diff != "" {
					t.Errorf("observed reactions diff (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantBufferReactions, bufferMetrics.reactions); diff != "" {
					t.Errorf("observed capacity buffer reactions diff (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestProcessStagesHandledByPodStateObserver checks that every stage in
// GkeInternalPodListProcessor.Process that reassigns unschedulablePods either
// reports the removed pods through processAndObserve or explains in a
// "// podstate:" comment why it doesn't. A stage that drops a pending pod
// without reporting it makes PodStateObserver report a false 60m timeout, while
// reporting pods that a stage defers to a later loop hides real latency.
func TestProcessStagesHandledByPodStateObserver(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "pod_list_processor.go", nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("parser.ParseFile() unexpected error: %v", err)
	}

	processFunc := findMethod(file, "GkeInternalPodListProcessor", "Process")
	if processFunc == nil || len(processFunc.Recv.List[0].Names) != 1 {
		t.Fatal("GkeInternalPodListProcessor.Process not found in pod_list_processor.go")
	}
	recvName := processFunc.Recv.List[0].Names[0].Name

	commentEndLines := podStateCommentEndLines(fset, file)

	var observedStages, commentedStages int
	ast.Inspect(processFunc.Body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.FuncLit:
			// Skip closures so their return statements aren't checked as
			// returns from Process.
			return false
		case *ast.ReturnStmt:
			// Reject returns that bypass the unschedulablePods stage check.
			if !isAllowedProcessReturn(node) {
				t.Errorf("pod_list_processor.go:%d: Process must return unschedulablePods, or an empty or nil slice with an error, so every stage goes through the PodStateObserver check", fset.Position(node.Pos()).Line)
			}
		case *ast.AssignStmt:
			// Every stage reassigning unschedulablePods must go through
			// processAndObserve or carry a "// podstate:" comment.
			if !assignsTo(node, "unschedulablePods") {
				return true
			}
			switch {
			case isCallTo(node, recvName, "processAndObserve"):
				observedStages++
			case hasPodStateComment(fset, node, commentEndLines):
				commentedStages++
			default:
				t.Errorf(`pod_list_processor.go:%d: %s can remove pods without reporting them to PodStateObserver; use processAndObserve, or explain in a "// podstate:" comment why the removed pods aren't reported`, fset.Position(node.Pos()).Line, gotypes.ExprString(node.Rhs[0]))
			}
		}
		return true
	})
	if observedStages == 0 || commentedStages == 0 {
		t.Fatalf(`found %d stages using processAndObserve and %d with a "// podstate:" comment in Process; this test no longer matches pod_list_processor.go`, observedStages, commentedStages)
	}
}

// findMethod returns the declaration of (*recvType).method in file, or nil if
// not found.
func findMethod(file *ast.File, recvType, method string) *ast.FuncDecl {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != method || fn.Recv == nil || len(fn.Recv.List) != 1 {
			continue
		}
		star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		ident, ok := star.X.(*ast.Ident)
		if ok && ident.Name == recvType {
			return fn
		}
	}
	return nil
}

// podStateCommentEndLines returns the end lines of all comment groups in file
// that contain a "// podstate:" line.
func podStateCommentEndLines(fset *token.FileSet, file *ast.File) map[int]bool {
	endLines := make(map[int]bool)
	for _, group := range file.Comments {
		for _, c := range group.List {
			if strings.HasPrefix(c.Text, "// podstate:") {
				endLines[fset.Position(group.End()).Line] = true
				break
			}
		}
	}
	return endLines
}

// isAllowedProcessReturn reports whether ret returns unschedulablePods, or an
// empty or nil slice alongside a non-nil error. Forwarding a call directly
// (e.g. `return f(...)`, where len(ret.Results) == 1) is rejected so no stage
// can bypass the assignment check.
func isAllowedProcessReturn(ret *ast.ReturnStmt) bool {
	if len(ret.Results) != 2 {
		return false
	}
	if ident, ok := ret.Results[0].(*ast.Ident); ok && ident.Name == "unschedulablePods" {
		return true
	}
	if errIdent, ok := ret.Results[1].(*ast.Ident); ok && errIdent.Name == "nil" {
		return false
	}
	switch pods := ret.Results[0].(type) {
	case *ast.Ident:
		return pods.Name == "nil"
	case *ast.CompositeLit:
		return len(pods.Elts) == 0
	default:
		return false
	}
}

// hasPodStateComment reports whether a "// podstate:" comment group ends on the
// line immediately above node or trails node on its last line.
func hasPodStateComment(fset *token.FileSet, node ast.Node, commentEndLines map[int]bool) bool {
	start := fset.Position(node.Pos()).Line
	end := fset.Position(node.End()).Line
	return commentEndLines[start-1] || commentEndLines[end]
}

// assignsTo reports whether assign sets the variable name.
func assignsTo(assign *ast.AssignStmt, name string) bool {
	for _, lhs := range assign.Lhs {
		if ident, ok := lhs.(*ast.Ident); ok && ident.Name == name {
			return true
		}
	}
	return false
}

// isCallTo reports whether assign's value is the call recv.method(...).
func isCallTo(assign *ast.AssignStmt, recv, method string) bool {
	if len(assign.Rhs) != 1 {
		return false
	}
	call, ok := assign.Rhs[0].(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != method {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == recv
}

func TestCccPodFilterInPodListProcessor(t *testing.T) {
	pOwned1 := test.BuildTestPod("owned-1", 100, 1)
	pOwned2 := test.BuildTestPod("owned-2", 100, 1)
	pUnowned := test.BuildTestPod("unowned-1", 100, 1)
	initialPods := []*v1.Pod{pOwned1, pUnowned, pOwned2}

	testCases := []struct {
		name         string
		cccPodFilter *cc_processors.CccAnnotationPodFilter
		expectPods   []*v1.Pod
	}{
		{
			name:         "cccPodFilter is nil: all pods pass through",
			cccPodFilter: nil,
			expectPods:   []*v1.Pod{pOwned1, pUnowned, pOwned2},
		},
		{
			name: "cccPodFilter filters out unowned pods before downstream processors",
			cccPodFilter: cc_processors.NewCccAnnotationPodFilter(&mockCccLister{
				ownership: map[string]bool{"owned-1": true, "owned-2": true, "unowned-1": false},
			}),
			expectPods: []*v1.Pod{pOwned1, pOwned2},
		},
		{
			name: "cccPodFilter filters out all pods when none are owned",
			cccPodFilter: cc_processors.NewCccAnnotationPodFilter(&mockCccLister{
				ownership: map[string]bool{},
			}),
			expectPods: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defaultPodListProcessor := &mockDefaultPodListProcessor{}
			processor := &GkeInternalPodListProcessor{
				defaultPodListerProcessor: defaultPodListProcessor,
				cccPodFilter:              tc.cccPodFilter,
				podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
				experimentsManager:        experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{}, map[string]string{}),
			}

			res, err := processor.Process(context.TODO(), &ca_context.AutoscalingContext{}, initialPods)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.expectPods, defaultPodListProcessor.receivedPods); diff != "" {
				t.Errorf("defaultPodListProcessor received unexpected pods diff (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.expectPods, res); diff != "" {
				t.Errorf("Process returned unexpected pods diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCccPodFilterAfterPodInjectionProcessor(t *testing.T) {
	// podInjectionProcessor injects fake pods for the missing replicas of a
	// ReplicaSet, cloned from its pending pods. It also clones scheduling-gated
	// pods, which it lists from AllPodLister: they're never unschedulable, so
	// their clones skip the ownership filtering of unschedulable pods.
	pendingPod := test.BuildTestPod("pending-pod", 100, 1,
		withComputeClass("pending-ccc"),
		test.WithControllerOwnerRef("pending-rs", "ReplicaSet", "pending-rs"),
	)
	gatedPod := test.WithSchedulingGatedStatus(test.BuildTestPod("gated-pod", 100, 1,
		withComputeClass("gated-ccc"),
		test.WithControllerOwnerRef("gated-rs", "ReplicaSet", "gated-rs"),
	))
	// Each ReplicaSet has 2 replicas and 1 pod, so podInjectionProcessor
	// injects 1 clone of each pod.
	pendingPodClone := injectedPodClone(pendingPod, "pending-rs")
	gatedPodClone := injectedPodClone(gatedPod, "gated-rs")
	listerRegistry := newPodInjectionListerRegistry(t, []*v1.Pod{gatedPod},
		replicaSetWithReplicas("pending-rs", 2),
		replicaSetWithReplicas("gated-rs", 2),
	)

	testCases := []struct {
		name                 string
		ownership            map[string]bool
		wantPods             []*v1.Pod
		wantOtherPendingPods []*v1.Pod
	}{
		{
			name:                 "owns the ComputeClass of the pending pod",
			ownership:            map[string]bool{"pending-ccc": true},
			wantPods:             []*v1.Pod{pendingPod, pendingPodClone},
			wantOtherPendingPods: []*v1.Pod{gatedPodClone},
		},
		{
			name:                 "owns the ComputeClass of the scheduling-gated pod",
			ownership:            map[string]bool{"gated-ccc": true},
			wantPods:             []*v1.Pod{gatedPodClone},
			wantOtherPendingPods: []*v1.Pod{pendingPod},
		},
		{
			name:                 "owns neither ComputeClass",
			ownership:            map[string]bool{},
			wantPods:             nil,
			wantOtherPendingPods: []*v1.Pod{pendingPod, gatedPodClone},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defaultPodListProcessor := &mockDefaultPodListProcessor{}
			scaleToZero := &mockScaleToZeroProcessor{}
			processor := &GkeInternalPodListProcessor{
				defaultPodListerProcessor: defaultPodListProcessor,
				scaleToZeroProcessor:      scaleToZero,
				podInjectionProcessor:     podinjection.NewPodInjectionPodListProcessor(podinjectionbackoff.NewFakePodControllerRegistry()),
				cccPodFilter:              cc_processors.NewCccAnnotationPodFilter(&mockCccLister{ownership: tc.ownership}),
				podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
				experimentsManager:        experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{}, map[string]string{}),
			}
			autoscalingCtx := &ca_context.AutoscalingContext{
				ClusterSnapshot:        testsnapshot.NewTestSnapshotOrDie(t),
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{ListerRegistry: listerRegistry},
			}

			res, err := processor.Process(t.Context(), autoscalingCtx, []*v1.Pod{pendingPod})
			if err != nil {
				t.Fatalf("Process() returned unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.wantPods, res); diff != "" {
				t.Errorf("Process() returned unexpected pods (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantPods, defaultPodListProcessor.receivedPods); diff != "" {
				t.Errorf("defaultPodListProcessor received unexpected pods (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantOtherPendingPods, scaleToZero.receivedOtherPendingPods); diff != "" {
				t.Errorf("scaleToZeroProcessor received unexpected other pending pods (-want +got):\n%s", diff)
			}
		})
	}
}

func withComputeClass(computeClass string) func(*v1.Pod) {
	return func(pod *v1.Pod) {
		pod.Spec.NodeSelector = map[string]string{gkelabels.ComputeClassLabel: computeClass}
	}
}

// injectedPodClone returns the first fake pod podInjectionProcessor clones from
// the given pod of the given ReplicaSet.
func injectedPodClone(pod *v1.Pod, replicaSetUID string) *v1.Pod {
	clone := fake.WithFakePodAnnotation(pod.DeepCopy())
	clone.Name = pod.Name + "-copy-1"
	clone.UID = types.UID(replicaSetUID + "-1")
	return clone
}

func replicaSetWithReplicas(name string, replicas int32) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name)},
		Spec:       appsv1.ReplicaSetSpec{Replicas: ptr.To(replicas)},
	}
}

// newPodInjectionListerRegistry returns a ListerRegistry with the listers
// podInjectionProcessor uses.
func newPodInjectionListerRegistry(t *testing.T, allPods []*v1.Pod, replicaSets ...*appsv1.ReplicaSet) kube_util.ListerRegistry {
	t.Helper()
	jobLister, err := kube_util.NewTestJobLister(nil)
	if err != nil {
		t.Fatalf("NewTestJobLister() returned unexpected error: %v", err)
	}
	rsLister, err := kube_util.NewTestReplicaSetLister(replicaSets)
	if err != nil {
		t.Fatalf("NewTestReplicaSetLister() returned unexpected error: %v", err)
	}
	stsLister, err := kube_util.NewTestStatefulSetLister(nil)
	if err != nil {
		t.Fatalf("NewTestStatefulSetLister() returned unexpected error: %v", err)
	}
	return kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(allPods), nil, nil, nil, jobLister, rsLister, stsLister)
}

func TestScaleToZeroReceivesPodsOwnedByOtherInstances(t *testing.T) {
	pOwned := test.BuildTestPod("owned", 100, 1)
	pUnowned := test.BuildTestPod("unowned", 100, 1)
	ownedFilter := cc_processors.NewCccAnnotationPodFilter(&mockCccLister{ownership: map[string]bool{"owned": true}})

	testCases := []struct {
		name                 string
		cccPodFilter         *cc_processors.CccAnnotationPodFilter
		wantPods             []*v1.Pod
		wantOtherPendingPods []*v1.Pod
	}{
		{
			name:         "cccPodFilter is nil: all pods are processed, no other pending pods",
			cccPodFilter: nil,
			wantPods:     []*v1.Pod{pOwned, pUnowned},
		},
		{
			name:                 "cccPodFilter is set: unowned pods are passed as other pending pods",
			cccPodFilter:         ownedFilter,
			wantPods:             []*v1.Pod{pOwned},
			wantOtherPendingPods: []*v1.Pod{pUnowned},
		},
	}

	for _, tc := range testCases {
		for _, lateRun := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, late run: %v", tc.name, lateRun), func(t *testing.T) {
				scaleToZero := &mockScaleToZeroProcessor{}
				processor := &GkeInternalPodListProcessor{
					scaleToZeroProcessor:      scaleToZero,
					defaultPodListerProcessor: &mockDefaultPodListProcessor{},
					cccPodFilter:              tc.cccPodFilter,
					podStatusAggregator:       metrics_processors.NewPodStatusAggregator(),
					experimentsManager: experiments.NewMockManagerWithOptions(version.Version{},
						map[string]bool{experiments.ScaleToZeroLateRunFlag: lateRun}, map[string]string{}),
				}

				res, err := processor.Process(context.TODO(), &ca_context.AutoscalingContext{}, []*v1.Pod{pOwned, pUnowned})
				if err != nil {
					t.Fatalf("Process() returned unexpected error: %v", err)
				}
				if diff := cmp.Diff(tc.wantPods, scaleToZero.receivedPods); diff != "" {
					t.Errorf("scaleToZeroProcessor received unexpected pods (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantOtherPendingPods, scaleToZero.receivedOtherPendingPods); diff != "" {
					t.Errorf("scaleToZeroProcessor received unexpected other pending pods (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantPods, res); diff != "" {
					t.Errorf("Process() returned unexpected pods (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestGkeInternalPodListProcessor_FlexAdvisorSchedulingMode(t *testing.T) {
	pod := test.BuildTestPod("p1", 100, 1)
	pod.Spec.NodeSelector = map[string]string{gkelabels.ComputeClassLabel: "ccc-1"}
	crd1 := ccc.NewCccCrd(&cccv1.ComputeClass{ObjectMeta: metav1.ObjectMeta{Name: "ccc-1"}}, "", false, nil, nil)
	mockLister := npc_lister.NewMockCrdListerWithLabel([]crd.CRD{crd1}, gkelabels.ComputeClassLabel)

	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
		wantRegistered     bool
		wantEarly          bool
	}{
		{
			name:               "default mode (shard-based) - does not register CCC in PodListProcessor",
			experimentsManager: experiments.NewMockManager(),
			wantRegistered:     false,
		},
		{
			name: "explicit classic mode - registers CCC before defaultPodListerProcessor",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeClassic),
			}),
			wantRegistered: true,
			wantEarly:      true,
		},
		{
			name: "explicit late mode - registers CCC after defaultPodListerProcessor",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeLate),
			}),
			wantRegistered: true,
			wantEarly:      false,
		},
		{
			name: "explicit shard-based mode - does not register CCC in PodListProcessor",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeShardBased),
			}),
			wantRegistered: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defaultProcessor := &mockDefaultPodListProcessor{}
			provider := &instanceavailability.MockProvider{}
			var registeredBeforeDefault bool
			if tc.wantRegistered {
				provider.On("RegisterFlexibilityScope", "ccc-1").Run(func(_ mock.Arguments) {
					registeredBeforeDefault = !defaultProcessor.called
				}).Return(nil).Once()
			}

			faPodListProcessor := flexadvisor.NewPodListProcessor(provider, mockLister, tc.experimentsManager)
			processor := &GkeInternalPodListProcessor{
				defaultPodListerProcessor:   defaultProcessor,
				flexAdvisorPodListProcessor: faPodListProcessor,
				podStatusAggregator:         metrics_processors.NewPodStatusAggregator(),
				experimentsManager:          tc.experimentsManager,
			}

			_, err := processor.Process(t.Context(), &ca_context.AutoscalingContext{}, []*v1.Pod{pod})
			if err != nil {
				t.Fatalf("processor.Process() unexpected error: %v", err)
			}
			provider.AssertExpectations(t)
			if tc.wantRegistered && registeredBeforeDefault != tc.wantEarly {
				t.Errorf("processor.Process() registered scope before defaultPodListerProcessor = %v, want %v", registeredBeforeDefault, tc.wantEarly)
			}
		})
	}
}

var registerFlexAdvisorMetricsOnce sync.Once

type passthroughPodShardFilter struct{}

func (passthroughPodShardFilter) FilterPods(_ *ca_context.AutoscalingContext, _ *podsharding.PodShard, _ []*podsharding.PodShard, pods []*v1.Pod) (podsharding.PodFilteringResult, error) {
	return podsharding.PodFilteringResult{Pods: pods}, nil
}

func TestGkeInternalPodListProcessor_FlexAdvisorRejectedScopesReset(t *testing.T) {
	registerFlexAdvisorMetricsOnce.Do(metrics.RegisterAll)
	t.Cleanup(func() {
		metrics.Metrics.UpdateFlexAdvisorRejectedScopes(0)
	})

	pod := test.BuildTestPod("p1", 100, 1)
	pod.Spec.NodeSelector = map[string]string{gkelabels.ComputeClassLabel: "ccc-1"}
	crd1 := ccc.NewCccCrd(&cccv1.ComputeClass{ObjectMeta: metav1.ObjectMeta{Name: "ccc-1"}}, "", false, nil, nil)
	mockLister := npc_lister.NewMockCrdListerWithLabel([]crd.CRD{crd1}, gkelabels.ComputeClassLabel)

	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
		inputPods          []*v1.Pod
		withSharding       bool
		defragDropsAllPods bool
		wantRejected       int
	}{
		{
			name:               "shard-based mode with 0 unschedulable pods - resets gauge to 0",
			experimentsManager: experiments.NewMockManager(),
			withSharding:       true,
			wantRejected:       0,
		},
		{
			name:               "shard-based mode when defrag drains all unschedulable pods - resets gauge to 0",
			experimentsManager: experiments.NewMockManager(),
			inputPods:          []*v1.Pod{pod},
			withSharding:       true,
			defragDropsAllPods: true,
			wantRejected:       0,
		},
		{
			name:               "shard-based mode with nil podShardingProcessor - resets gauge to 0",
			experimentsManager: experiments.NewMockManager(),
			inputPods:          []*v1.Pod{pod},
			withSharding:       false,
			wantRejected:       0,
		},
		{
			name:               "shard-based mode with non-empty pods reaching sharding - defers gauge update to ShardProcessor",
			experimentsManager: experiments.NewMockManager(),
			inputPods:          []*v1.Pod{pod},
			withSharding:       true,
			wantRejected:       2,
		},
		{
			name: "shard-based mode with FlexAdvisorProcessing disabled and 0 pods - leaves gauge untouched",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag: false,
			}, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeShardBased),
			}),
			withSharding: true,
			wantRejected: 2,
		},
		{
			name: "classic mode with 0 pods - resets gauge to 0 via PodListProcessor",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeClassic),
			}),
			withSharding: true,
			wantRejected: 0,
		},
		{
			name: "late mode with 0 pods - resets gauge to 0 via PodListProcessor",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(flexadvisor.SchedulingModeLate),
			}),
			withSharding: true,
			wantRejected: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metrics.Metrics.UpdateFlexAdvisorRejectedScopes(2)

			var shardingProcessor *podsharding.PodShardingProcessor
			if tc.withSharding {
				sharder := podsharding.NewCompositePodSharder(nil, false, tc.experimentsManager)
				shardingProcessor = podsharding.NewPodShardingProcessor(sharder, podsharding.NewLruPodShardSelector(nil), passthroughPodShardFilter{})
			}
			var defragProcessor DefragProcessor
			if tc.defragDropsAllPods {
				defragProcessor = &mockDefragProcessor{
					pickedCandidate: true,
					podsToReturn:    []*v1.Pod{},
				}
			}

			processor := &GkeInternalPodListProcessor{
				defaultPodListerProcessor:   &mockDefaultPodListProcessor{},
				defragProcessor:             defragProcessor,
				podShardingProcessor:        shardingProcessor,
				flexAdvisorPodListProcessor: flexadvisor.NewPodListProcessor(&instanceavailability.MockProvider{}, mockLister, tc.experimentsManager),
				podStatusAggregator:         metrics_processors.NewPodStatusAggregator(),
				experimentsManager:          tc.experimentsManager,
			}

			autoscalingCtx := &ca_context.AutoscalingContext{
				ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
			}
			if _, err := processor.Process(t.Context(), autoscalingCtx, tc.inputPods); err != nil {
				t.Fatalf("processor.Process(ctx, autoscalingCtx, pods=%d) unexpected error: %v", len(tc.inputPods), err)
			}

			wantMetric := fmt.Sprintf(`
# HELP cluster_autoscaler_flexadvisor_rejected_scopes [ALPHA] Number of Flex Advisor scopes rejected in the current loop due to throttling.
# TYPE cluster_autoscaler_flexadvisor_rejected_scopes gauge
cluster_autoscaler_flexadvisor_rejected_scopes %d
`, tc.wantRejected)
			if err := testutil.GatherAndCompare(legacyregistry.DefaultGatherer, strings.NewReader(wantMetric), "cluster_autoscaler_flexadvisor_rejected_scopes"); err != nil {
				t.Errorf("processor.Process(ctx, autoscalingCtx, pods=%d) metric mismatch: %v", len(tc.inputPods), err)
			}
		})
	}
}
