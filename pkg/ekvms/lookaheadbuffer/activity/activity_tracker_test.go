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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	ekvms_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	fakeclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const testWorkloadID = "NoSchedule:group:one"

var (
	testMCP       = machinetypes.NewMachineConfigProvider(nil)
	testMCPGetter = fakeMCPGetter{mcp: testMCP}
	ekFamily      = machinetypes.EK.Name()
	e4aFamily     = machinetypes.E4A.Name()
)

type fakeMCPGetter struct {
	mcp *machinetypes.MachineConfigProvider
}

func (f fakeMCPGetter) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	return f.mcp
}

func TestRecordScheduled(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	tMinus2h := now.Add(-2 * time.Hour)

	ekDefaultNode := ekvms_test.EkNode32("ek-default-node", 1000, 1000)
	ekSeparatedNode := withWorkloadSeparation(ekvms_test.EkNode32("ek-sep-node", 1000, 1000))
	e4aSeparatedNode := withWorkloadSeparation(ekvms_test.E4aNode32("e4a-sep-node", 1000, 1000))
	ekSpotNode := ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("ek-spot-node", 1000, 1000)).
		WithLabel(gkelabels.PreemptibleLabel, "true").Build()
	ekUnsupportedTaintNode := ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("ek-tainted-node", 1000, 1000)).
		WithTaint(apiv1.Taint{Key: "custom-taint", Value: "true", Effect: apiv1.TaintEffectNoSchedule}).Build()
	ekStartupTaintNode := ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("ek-startup-taint-node", 1000, 1000)).
		WithTaint(apiv1.Taint{Key: "startup-taint", Value: "true", Effect: apiv1.TaintEffectNoSchedule}).Build()
	ekEligibleCCNode := ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("ek-cc-node", 1000, 1000)).
		WithLabel(gkelabels.ComputeClassLabel, "autopilot").
		WithTaint(apiv1.Taint{Key: gkelabels.ComputeClassLabel, Value: "autopilot", Effect: apiv1.TaintEffectNoSchedule}).Build()
	ekIneligibleCCNode := ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("ek-spot-cc-node", 1000, 1000)).
		WithLabel(gkelabels.ComputeClassLabel, "autopilot-spot").
		WithTaint(apiv1.Taint{Key: gkelabels.ComputeClassLabel, Value: "autopilot-spot", Effect: apiv1.TaintEffectNoSchedule}).Build()
	nonResizableNode := nonResizableTestNode("n2-node")
	noMachineTypeNode := test.BuildTestNode("no-type-node", 1000, 1000)

	autopilotCRD := crd.NewTestCrd(
		crd.WithName("autopilot"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAutopilotManaged(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
		}),
	)
	autopilotSpotCRD := crd.NewTestCrd(
		crd.WithName("autopilot-spot"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAutopilotManaged(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose")), rules.WithSpotRule(ptr.To(true))),
		}),
	)

	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}
	ekAutopilotCCKey := workloadKey{machineFamily: ekFamily, workloadID: "NoSchedule:cloud.google.com/compute-class:autopilot"}
	e4aSepKey := workloadKey{machineFamily: e4aFamily, workloadID: testWorkloadID}

	enabledAll := &fakeStrategyProvider{
		strategies: map[string]strategy.LookaheadPodStrategy{
			ekFamily:  enabledActivityStrategy(),
			e4aFamily: enabledActivityStrategy(),
		},
	}

	for _, tc := range []struct {
		desc               string
		provider           strategyProvider
		mcpGetter          machineConfigProviderGetter
		crds               []crd.CRD
		ignoredTaints      []string
		skipInitialRefresh bool
		latestEventsBefore map[workloadKey]WorkloadState
		nodes              []*apiv1.Node
		wantLatestEvents   map[workloadKey]WorkloadState
	}{
		{
			desc:      "records default EK workload activity",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			nodes:     []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc:      "records separated EK workload activity",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			nodes:     []*apiv1.Node{ekSeparatedNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekSepKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc:      "refreshes existing workload activity timestamp and trigger",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: tMinus2h, LastTrigger: TriggerCPUSpike},
				ekSepKey:     {LastActivityTime: tMinus2h, LastTrigger: TriggerCPUSpike},
			},
			nodes: []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
				ekSepKey:     {LastActivityTime: tMinus2h, LastTrigger: TriggerCPUSpike},
			},
		},
		{
			desc:      "records multiple machine families and workload IDs independently",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			nodes:     []*apiv1.Node{ekDefaultNode, ekSeparatedNode, e4aSeparatedNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
				ekSepKey:     {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
				e4aSepKey:    {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc:      "duplicate nodes for same workload separation produce single entry",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			nodes:     []*apiv1.Node{ekDefaultNode, ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc:             "skips nil, non-resizable, and unlabeled nodes",
			provider:         enabledAll,
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{nil, nonResizableNode, noMachineTypeNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:             "skips spot or preemptible EK node without waking default workload separation",
			provider:         enabledAll,
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{ekSpotNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:      "skips ineligible compute class and records eligible compute class",
			provider:  enabledAll,
			mcpGetter: testMCPGetter,
			crds:      []crd.CRD{autopilotCRD, autopilotSpotCRD},
			nodes:     []*apiv1.Node{ekIneligibleCCNode, ekEligibleCCNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekAutopilotCCKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc:             "skips node with unsupported taint",
			provider:         enabledAll,
			mcpGetter:        testMCPGetter,
			ignoredTaints:    []string{"startup-taint"},
			nodes:            []*apiv1.Node{ekUnsupportedTaintNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:          "records node with ignored startup taint",
			provider:      enabledAll,
			mcpGetter:     testMCPGetter,
			ignoredTaints: []string{"startup-taint"},
			nodes:         []*apiv1.Node{ekStartupTaintNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc: "skips family when activityAwareConfig is disabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{Enabled: false},
					},
					e4aFamily: enabledActivityStrategy(),
				},
			},
			mcpGetter: testMCPGetter,
			nodes:     []*apiv1.Node{ekDefaultNode, e4aSeparatedNode},
			wantLatestEvents: map[workloadKey]WorkloadState{
				e4aSepKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc: "skips family when activityAwareConfig is nil (V1 or V2 strategy)",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {Status: strategy.Enabled},
				},
			},
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "skips family when strategy status is not enabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Disabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{Enabled: true},
					},
				},
			},
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc: "skips family when strategyProvider returns an error",
			provider: &fakeStrategyProvider{
				errs: map[string]error{ekFamily: errors.New("boom")},
			},
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:             "no-op when strategyProvider is nil",
			provider:         nil,
			mcpGetter:        testMCPGetter,
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:             "no-op when mcpGetter is nil",
			provider:         enabledAll,
			mcpGetter:        nil,
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:             "no-op when MachineConfigProvider returns nil",
			provider:         enabledAll,
			mcpGetter:        fakeMCPGetter{mcp: nil},
			nodes:            []*apiv1.Node{ekDefaultNode},
			wantLatestEvents: map[workloadKey]WorkloadState{},
		},
		{
			desc:               "no-op before initial RecordRequestedCPU refresh",
			provider:           enabledAll,
			mcpGetter:          testMCPGetter,
			skipInitialRefresh: true,
			nodes:              []*apiv1.Node{ekDefaultNode},
			wantLatestEvents:   map[workloadKey]WorkloadState{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			cccLister := lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
			taintConfig := taints.NewTaintConfig(config.AutoscalingOptions{
				StartupTaints: tc.ignoredTaints,
			})
			tracker := NewTracker(tc.provider, tc.mcpGetter, nil, cccLister, taintConfig, fakeclock.NewFakePassiveClock(now))
			if !tc.skipInitialRefresh {
				tracker.RecordRequestedCPU(nil)
			}
			if tc.latestEventsBefore != nil {
				tracker.latestEvents = tc.latestEventsBefore
			}

			tracker.RecordScheduled(tc.nodes)

			if diff := cmp.Diff(tc.wantLatestEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordScheduled() (%s) latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestRecordScheduledNilTracker(t *testing.T) {
	var tracker *Tracker
	tracker.RecordScheduled([]*apiv1.Node{ekvms_test.EkNode32("ek-node", 1000, 1000)})
}

func TestRecordScheduledPods(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	classifier := systempods.NewClassifier([]string{metav1.NamespaceSystem, "gke-managed-system"})
	ekDefaultNode := ekvms_test.EkNode32("ek-default-node", 1000, 1000)
	ekSepNode := withWorkloadSeparation(ekvms_test.EkNode32("ek-sep-node", 1000, 1000))
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}

	userPod := test.BuildTestPod("user-pod", 100, 100)
	systemPod := test.BuildTestPod("sys-pod", 100, 100, func(p *apiv1.Pod) {
		p.Namespace = metav1.NamespaceSystem
	})
	customSystemPod := test.BuildTestPod("custom-sys-pod", 100, 100, func(p *apiv1.Pod) {
		p.Namespace = "gke-managed-system"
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
	minCapacityPod := test.BuildTestPod("min-capacity-pod", 100, 100, func(p *apiv1.Pod) {
		p.Annotations = map[string]string{crd.MinCapacityFakePodAnnotation: "true"}
	})
	laPod := lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, ekFamily)

	for _, tc := range []struct {
		desc             string
		podsByNode       map[*apiv1.Node][]*apiv1.Pod
		wantLatestEvents map[workloadKey]WorkloadState
	}{
		{
			desc: "records only nodes receiving at least one real user workload pod",
			podsByNode: map[*apiv1.Node][]*apiv1.Pod{
				nil:           {userPod},
				ekDefaultNode: {nil, laPod, systemPod, customSystemPod, dsPod, fakePod, defragPod, minCapacityPod},
				ekSepNode:     {laPod, userPod},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekSepKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
		{
			desc: "multiple real user pods on same node record single entry",
			podsByNode: map[*apiv1.Node][]*apiv1.Pod{
				ekDefaultNode: {userPod, test.BuildTestPod("user-pod-2", 100, 100)},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			tracker := NewTracker(
				&fakeStrategyProvider{strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()}},
				testMCPGetter,
				classifier,
				nil,
				taints.TaintConfig{},
				fakeclock.NewFakePassiveClock(now),
			)
			tracker.RecordRequestedCPU(nil)
			tracker.RecordScheduledPods(tc.podsByNode)
			if diff := cmp.Diff(tc.wantLatestEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordScheduledPods() (%s) latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestEnabledConfigs(t *testing.T) {
	ekCfg := &strategy.ActivityAwareConfig{
		Enabled:     true,
		DecayStages: []strategy.DecayStage{{InactivityHours: 24, Multiplier: 0.67}},
	}
	for _, tc := range []struct {
		desc     string
		provider strategyProvider
		mcp      machineConfigProviderGetter
		want     map[string]*strategy.ActivityAwareConfig
	}{
		{
			desc: "returns only enabled strategies with enabled activityAwareConfig",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: ekCfg,
					},
					e4aFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{Enabled: false},
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{ekFamily: ekCfg},
		},
		{
			desc: "skips disabled strategy even when activityAwareConfig is enabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Disabled,
						ActivityAwareConfig: ekCfg,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "skips enabled strategy with nil activityAwareConfig (V1 or V2 strategy)",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status: strategy.Enabled,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "skips families returning strategy error and continues with remaining families",
			provider: &fakeStrategyProvider{
				errs: map[string]error{ekFamily: errors.New("boom")},
				strategies: map[string]strategy.LookaheadPodStrategy{
					e4aFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: ekCfg,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{e4aFamily: ekCfg},
		},
		{
			desc:     "nil strategyProvider returns empty map",
			provider: nil,
			mcp:      testMCPGetter,
			want:     map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "nil mcpGetter returns empty map",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()},
			},
			mcp:  nil,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "nil MachineConfigProvider returns empty map",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()},
			},
			mcp:  fakeMCPGetter{mcp: nil},
			want: map[string]*strategy.ActivityAwareConfig{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			tracker := NewTracker(tc.provider, tc.mcp, nil, nil, taints.TaintConfig{}, fakeclock.NewFakeClock(time.Now()))
			got := tracker.fetchEnabledConfigs()
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("fetchEnabledConfigs() (%s) diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestTrackerConcurrentRecordRequestedCPUAndRecordScheduled(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	provider := &fakeStrategyProvider{
		strategies: map[string]strategy.LookaheadPodStrategy{
			ekFamily: enabledActivityStrategy(),
		},
	}
	tracker := NewTracker(provider, testMCPGetter, nil, nil, taints.TaintConfig{}, fakeclock.NewFakePassiveClock(now))
	node := ekvms_test.EkNode32("ek-node", 1000, 1000)

	const iterations = 100
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range iterations {
			tracker.RecordRequestedCPU(nil)
		}
	}()
	go func() {
		defer wg.Done()
		for range iterations {
			tracker.RecordScheduled([]*apiv1.Node{node})
		}
	}()
	go func() {
		defer wg.Done()
		for range iterations {
			tracker.WorkloadState(ekFamily, "")
		}
	}()
	wg.Wait()
}

func TestRecordRequestedCPU(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}
	ekRecentSepKey := workloadKey{machineFamily: ekFamily, workloadID: "NoSchedule:group:two"}
	e4aDefaultKey := workloadKey{machineFamily: e4aFamily}
	e4aSepKey := workloadKey{machineFamily: e4aFamily, workloadID: testWorkloadID}

	type cpuStep struct {
		at       time.Time
		provider strategyProvider // optional; replaces tracker.strategyProvider before this step
		requests map[string]map[string]apiv1.ResourceList
	}

	ekOnlyProvider := &fakeStrategyProvider{
		strategies: map[string]strategy.LookaheadPodStrategy{
			ekFamily: enabledActivityStrategy(),
		},
	}
	ekCustomProvider := func(thresholdMilliCPU, smoothingMinutes int) strategyProvider {
		return &fakeStrategyProvider{
			strategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily: {
					Status: strategy.Enabled,
					ActivityAwareConfig: &strategy.ActivityAwareConfig{
						Enabled:                     true,
						ActivityThresholdMilliCPU:   thresholdMilliCPU,
						CPUBaselineSmoothingMinutes: smoothingMinutes,
						DecayStages:                 []strategy.DecayStage{{InactivityHours: 24, Multiplier: 0.67}},
					},
				},
			},
		}
	}

	for _, tc := range []struct {
		desc               string
		provider           strategyProvider
		latestEventsBefore map[workloadKey]WorkloadState
		steps              []cpuStep
		wantLatestEvents   map[workloadKey]WorkloadState
		wantBaselines      map[workloadKey]int64
	}{
		{
			desc:     "first observation initializes baseline without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "first CPU observation after existing event preserves timestamp and trigger",
			provider: ekOnlyProvider,
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(-5 * time.Minute), LastTrigger: TriggerPodScheduled},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(-5 * time.Minute), LastTrigger: TriggerPodScheduled},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "CPU spike at exact milliCPU threshold triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2500})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4500})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4500,
			},
		},
		{
			desc:     "CPU increase below threshold keeps baseline anchored without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2500})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4499})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 2500,
			},
		},
		{
			desc:     "gradual small increases accumulate and trigger cpu_spike once delta reaches threshold",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 5000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc:     "scale-down and bounce back within smoothing window does not lower baseline or record activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(5 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(10 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 10000,
			},
		},
		{
			desc:     "sustained scale-down lowers baseline without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc:     "sustained scale-down past smoothing window lowers baseline so subsequent spike triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(20 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 8000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(20 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 8000,
			},
		},
		{
			desc:     "brief dip to zero pods preserves baseline so returning bigger triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekSepKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
				ekSepKey:     6000,
			},
		},
		{
			desc:     "brief dip to zero pods preserves baseline so returning at same size does not trigger cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
				ekSepKey:     3000,
			},
		},
		{
			desc:     "prunes stale CPU baselines after smoothing window expires while preserving recorded activity events within decay window",
			provider: ekOnlyProvider,
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerPodScheduled},
				ekSepKey:     {LastActivityTime: t0, LastTrigger: TriggerPodScheduled},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerPodScheduled},
				ekSepKey:     {LastActivityTime: t0, LastTrigger: TriggerPodScheduled},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc: "prunes stale latestEvents for absent workloads past max decay window while keeping live idle workloads",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status: strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{
							Enabled: true,
							DecayStages: []strategy.DecayStage{
								{InactivityHours: 24, Multiplier: 0.67},
								{InactivityHours: 72, Multiplier: 0.33},
							},
						},
					},
					e4aFamily: {
						Status: strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{
							Enabled: true,
							DecayStages: []strategy.DecayStage{
								{InactivityHours: 144, Multiplier: 0.0},
							},
						},
					},
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey:   {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekSepKey:       {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekRecentSepKey: {LastActivityTime: t0.Add(2 * time.Hour), LastTrigger: TriggerCPUSpike},
				e4aDefaultKey:  {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0.Add(73 * time.Hour), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey:   {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekRecentSepKey: {LastActivityTime: t0.Add(2 * time.Hour), LastTrigger: TriggerCPUSpike},
				e4aDefaultKey:  {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc: "prunes tracked state when activityAwareConfig is disabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {Status: strategy.Enabled},
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines:    map[workloadKey]int64{},
		},
		{
			desc:     "custom ActivityThresholdMilliCPU overrides default threshold",
			provider: ekCustomProvider(5000, 15),
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 7000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 7000,
			},
		},
		{
			desc:     "custom CPUBaselineSmoothingMinutes and mid-run UpdateTtl control baseline lowering",
			provider: ekCustomProvider(2000, 30),
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				// 16m > 15m default, but within custom 30m smoothing window so baseline stays at 10000
				// and rebounding to 8500 does not trigger a false cpu_spike.
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(17 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 8500})},
				// Shrink smoothing window to 1m via UpdateTtl; earlier samples expire so baseline drops to 6000.
				{
					at:       t0.Add(19 * time.Minute),
					provider: ekCustomProvider(2000, 1),
					requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000}),
				},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc: "prunes disabled family while keeping enabled family",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily:  enabledActivityStrategy(),
					e4aFamily: enabledActivityStrategy(),
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				e4aSepKey:    {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{
					at: t0,
					requests: cpuRequests(map[workloadKey]int64{
						ekDefaultKey: 4000,
						e4aSepKey:    3000,
					}),
				},
				{
					at: t0.Add(time.Minute),
					provider: &fakeStrategyProvider{
						strategies: map[string]strategy.LookaheadPodStrategy{
							ekFamily:  enabledActivityStrategy(),
							e4aFamily: {Status: strategy.Enabled},
						},
					},
					requests: cpuRequests(map[workloadKey]int64{
						ekDefaultKey: 4000,
						e4aSepKey:    3000,
					}),
				},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "no-op when strategyProvider is nil",
			provider: nil,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines:    map[workloadKey]int64{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakePassiveClock(t0)
			tracker := NewTracker(tc.provider, testMCPGetter, nil, nil, taints.TaintConfig{}, fakeClock)
			if tc.latestEventsBefore != nil {
				tracker.latestEvents = tc.latestEventsBefore
			}

			for _, step := range tc.steps {
				fakeClock.SetTime(step.at)
				if step.provider != nil {
					tracker.strategyProvider = step.provider
				}
				tracker.RecordRequestedCPU(step.requests)
			}

			if diff := cmp.Diff(tc.wantLatestEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordRequestedCPU() (%s) latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
			gotBaselines := make(map[workloadKey]int64, len(tracker.userPodsCPUBaselines))
			for k, b := range tracker.userPodsCPUBaselines {
				gotBaselines[k] = b.milliCPU
			}
			if diff := cmp.Diff(tc.wantBaselines, gotBaselines, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordRequestedCPU() (%s) cpuBaselines diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestRecordRequestedCPUNilTracker(t *testing.T) {
	var tracker *Tracker
	tracker.RecordRequestedCPU(cpuRequests(map[workloadKey]int64{{machineFamily: ekFamily}: 4000}))
}

func TestWorkloadState(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)

	populatedTracker := NewTracker(
		&fakeStrategyProvider{strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()}},
		testMCPGetter,
		nil,
		nil,
		taints.TaintConfig{},
		fakeclock.NewFakeClock(now),
	)
	populatedTracker.RecordRequestedCPU(nil)
	populatedTracker.RecordScheduled([]*apiv1.Node{ekvms_test.EkNode32("ek-node", 1000, 1000)})

	for _, tc := range []struct {
		desc          string
		tracker       *Tracker
		machineFamily string
		workloadID    string
		want          WorkloadState
		wantOK        bool
	}{
		{
			desc:          "nil tracker returns zero activity",
			tracker:       nil,
			machineFamily: ekFamily,
			wantOK:        false,
		},
		{
			desc:          "recorded workload returns activity state",
			tracker:       populatedTracker,
			machineFamily: ekFamily,
			want:          WorkloadState{LastActivityTime: now, LastTrigger: TriggerPodScheduled},
			wantOK:        true,
		},
		{
			desc:          "unknown workload ID returns zero activity",
			tracker:       populatedTracker,
			machineFamily: ekFamily,
			workloadID:    testWorkloadID,
			wantOK:        false,
		},
		{
			desc:          "unknown machine family returns zero activity",
			tracker:       populatedTracker,
			machineFamily: e4aFamily,
			wantOK:        false,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got, ok := tc.tracker.WorkloadState(tc.machineFamily, tc.workloadID)
			if ok != tc.wantOK {
				t.Fatalf("WorkloadState(%q, %q) [%s] ok = %v, want %v", tc.machineFamily, tc.workloadID, tc.desc, ok, tc.wantOK)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("WorkloadState(%q, %q) [%s] diff (-want +got):\n%s", tc.machineFamily, tc.workloadID, tc.desc, diff)
			}
		})
	}
}

func withWorkloadSeparation(node *apiv1.Node) *apiv1.Node {
	return ekvms_test.NewNodeBuilderFromNode(node).
		WithLabel("group", "one").
		WithTaint(apiv1.Taint{Key: "group", Value: "one", Effect: apiv1.TaintEffectNoSchedule}).
		Build()
}

func nonResizableTestNode(name string) *apiv1.Node {
	node := test.BuildTestNode(name, 1000, 1000)
	node.Labels[apiv1.LabelInstanceTypeStable] = "n2-standard-4"
	return node
}

func cpuRequests(milliCPUByKey map[workloadKey]int64) map[string]map[string]apiv1.ResourceList {
	reqs := make(map[string]map[string]apiv1.ResourceList)
	for key, milliCPU := range milliCPUByKey {
		if reqs[key.machineFamily] == nil {
			reqs[key.machineFamily] = make(map[string]apiv1.ResourceList)
		}
		reqs[key.machineFamily][key.workloadID] = apiv1.ResourceList{
			apiv1.ResourceCPU: *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
		}
	}
	return reqs
}

type fakeStrategyProvider struct {
	strategies map[string]strategy.LookaheadPodStrategy
	errs       map[string]error
}

func (f *fakeStrategyProvider) Strategy(machineFamily string) (strategy.LookaheadPodStrategy, error) {
	if err, ok := f.errs[machineFamily]; ok {
		return strategy.LookaheadPodStrategy{}, err
	}
	return f.strategies[machineFamily], nil
}

func enabledActivityStrategy() strategy.LookaheadPodStrategy {
	return strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled: true,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 24, Multiplier: 0.67},
			},
		},
	}
}
