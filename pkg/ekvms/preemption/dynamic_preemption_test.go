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

package preemption

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	corelisters "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type snapshotCall struct {
	ForceRefresh bool
	Mode         operationtracker.SnapshotFilterMode
}

type fakeResizableNodes struct {
	allNodes, resizable operationtracker.ResizableNodesSnapshot
	resizing            bool
	snapshotCalls       []snapshotCall
}

func (f *fakeResizableNodes) FilteredNodesSnapshot(forceRefresh bool, mode operationtracker.SnapshotFilterMode) operationtracker.ResizableNodesSnapshot {
	f.snapshotCalls = append(f.snapshotCalls, snapshotCall{ForceRefresh: forceRefresh, Mode: mode})
	if mode == operationtracker.ResizableOnly {
		return f.resizable
	}
	return f.allNodes
}

func (f *fakeResizableNodes) IsNodeResizingOrPending(string) bool {
	return f.resizing
}

type errPodLister struct{}

func (errPodLister) List(labels.Selector) ([]*apiv1.Pod, error) {
	return nil, errors.New("pod list failed")
}

func (errPodLister) Pods(string) corelisters.PodNamespaceLister { return nil }

// makeTestPod returns a running pod on node-1.
func makeTestPod(name string, milliCPU, memGiB int64, mutate ...func(*apiv1.Pod)) *apiv1.Pod {
	p := test.BuildTestPod(name, milliCPU, memGiB*size.GiB)
	p.Spec.NodeName = "node-1"
	p.Status.Phase = apiv1.PodRunning
	for _, m := range mutate {
		m(p)
	}
	return p
}

func withResizePending(reason string) func(*apiv1.Pod) {
	return func(p *apiv1.Pod) {
		p.Status.Conditions = append(p.Status.Conditions, apiv1.PodCondition{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: reason})
	}
}

func (e *testEnv) setDynamicEvaluator(nodes resizableNodesProvider) {
	e.r.dynamic = newDynamicEvaluator(e.r.nodeLister, e.informerFactory, e.r.provider, nodes)
}

func (e *testEnv) add(t *testing.T, pods ...*apiv1.Pod) {
	t.Helper()
	podIndexer := e.informerFactory.Core().V1().Pods().Informer().GetIndexer()
	for _, p := range pods {
		if err := podIndexer.Add(p); err != nil {
			t.Fatalf("failed to add pod %q to indexer: %v", p.Name, err)
		}
	}
}

// podsAboveMaxSize returns pods on node-1 requesting 17 CPUs and 68Gi in
// total, one of them with a deferred resize.
func podsAboveMaxSize() []*apiv1.Pod {
	return podsAboveMaxSizeForNode("node-1")
}

func podsAboveMaxSizeForNode(nodeName string) []*apiv1.Pod {
	setNode := func(p *apiv1.Pod) {
		p.Spec.NodeName = nodeName
		p.Name = fmt.Sprintf("%s-%s", nodeName, p.Name)
	}
	return []*apiv1.Pod{
		makeTestPod("pod-1", 14000, 56, withResizePending(apiv1.PodReasonDeferred), setNode),
		makeTestPod("pod-2", 3000, 12, setNode),
	}
}

func TestReconcileOnce_DynamicPreemption(t *testing.T) {
	alloc := func(milliCPU, memGiB int64) size.Allocatable {
		return size.Allocatable{MilliCpus: milliCPU, KBytes: memGiB * size.GiBToKiB}
	}
	fullSize := alloc(16000, 64)
	caOwner := []string{DisableResizePreemptionOwner}
	deferred := withResizePending(apiv1.PodReasonDeferred)
	balloonPod, err := operationtracker.GenerateBalloonPod(makeTestNode("node-1", "ek-standard-32"), resource.MustParse("16"), resource.MustParse("64Gi"), true)
	if err != nil {
		t.Fatalf("GenerateBalloonPod() failed: %v", err)
	}

	testCases := []struct {
		name             string
		machineType      string
		extraNodes       []*apiv1.Node
		owners           []string
		pods             []*apiv1.Pod
		desired          size.Allocatable
		upsizable        size.Allocatable
		reachable        size.Allocatable
		allNodesOverride *operationtracker.ResizableNode
		lastOperation    time.Time
		untracked        bool
		notResizable     bool
		resizing         bool
		podLister        corelisters.PodLister
		wantOwners       []string
		wantPatches      int
		wantNoSnapshot   bool
	}{
		{
			name:        "node at max size",
			owners:      caOwner,
			pods:        podsAboveMaxSize(),
			desired:     fullSize,
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "node at reachable max size below raw upsizable max",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 13003, 28, deferred), makeTestPod("pod-2", 3000, 12)},
			desired:     fullSize,
			upsizable:   alloc(16005, 64),
			reachable:   fullSize,
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "node at max memory doesn't wait for unneeded CPU",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 10000, 56, deferred), makeTestPod("pod-2", 2000, 12)},
			desired:     alloc(12000, 64),
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "waits when only CPU can grow toward requested",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 10000, 56, deferred), makeTestPod("pod-2", 6000, 12)},
			desired:     alloc(12000, 64),
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:        "waits when only memory can grow toward requested",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 12000, 40, deferred), makeTestPod("pod-2", 6000, 28)},
			desired:     alloc(16000, 48),
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:        "zero reachable max size enables preemption",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 6000, 16, deferred), makeTestPod("pod-2", 3000, 18)},
			desired:     alloc(8000, 32),
			upsizable:   fullSize,
			reachable:   size.Allocatable{},
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "oversized deferred pod on resizable node at max size keeps policy",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 20000, 56, deferred), makeTestPod("pod-2", 3000, 12)},
			desired:     fullSize,
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:        "oversized deferred pod does not block preemption for another fittable deferred pod",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 20000, 56, deferred), makeTestPod("pod-2", 10000, 16, deferred), makeTestPod("pod-3", 8000, 32)},
			desired:     fullSize,
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "waits while CA can upsize node",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 6000, 24, deferred), makeTestPod("pod-2", 11000, 44)},
			desired:     alloc(8000, 32),
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:        "requests fit within max size",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 6000, 24, deferred), makeTestPod("pod-2", 8000, 32)},
			desired:     alloc(8000, 32),
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:             "prefers fresher resizable snapshot over stale allNodes entry",
			owners:           caOwner,
			pods:             []*apiv1.Pod{makeTestPod("pod-1", 6000, 24, deferred), makeTestPod("pod-2", 6000, 24)},
			desired:          fullSize,
			upsizable:        fullSize,
			reachable:        fullSize,
			allNodesOverride: &operationtracker.ResizableNode{MachineFamily: "ek", DesiredSize: fullSize, UpsizableMaxSize: fullSize, ReachableMaxSize: alloc(8000, 32)},
			wantOwners:       caOwner,
			wantPatches:      0,
		},
		{
			name:         "fittable deferred pod on node that CA can't upsize",
			owners:       caOwner,
			pods:         podsAboveMaxSize(),
			desired:      fullSize,
			notResizable: true,
			wantOwners:   nil,
			wantPatches:  1,
		},
		{
			name:         "oversized deferred pod on node that CA can't upsize keeps policy",
			owners:       caOwner,
			pods:         podsAboveMaxSize(),
			desired:      alloc(8000, 32),
			notResizable: true,
			wantOwners:   caOwner,
			wantPatches:  0,
		},
		{
			name:        "desired size above max size",
			owners:      caOwner,
			pods:        podsAboveMaxSize(),
			desired:     fullSize,
			upsizable:   alloc(16000, 32),
			reachable:   alloc(16000, 32),
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			name:        "mixed-dimension desired above max keeps policy when deferred pod exceeds desired",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 12000, 48, deferred)},
			desired:     alloc(16000, 32),
			upsizable:   alloc(8000, 64),
			reachable:   alloc(8000, 64),
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:        "mixed-dimension desired above max enables preemption when deferred pod fits within desired",
			owners:      caOwner,
			pods:        []*apiv1.Pod{makeTestPod("pod-1", 12000, 24, deferred)},
			desired:     alloc(16000, 32),
			upsizable:   alloc(8000, 64),
			reachable:   alloc(8000, 64),
			wantOwners:  nil,
			wantPatches: 1,
		},
		{
			// Cleanup of stale policy on e2 still succeeds only if preemptibleNodes
			// (and its errPodLister) is skipped when no resizable node exists.
			name:           "non-resizable cluster skips pod list and snapshot",
			machineType:    "e2-medium",
			owners:         caOwner,
			pods:           podsAboveMaxSize(),
			podLister:      errPodLister{},
			wantOwners:     nil,
			wantPatches:    1,
			wantNoSnapshot: true,
		},
		{
			name:           "non-resizable family skips snapshot",
			machineType:    "e2-medium",
			extraNodes:     []*apiv1.Node{makeTestNode("node-2", "ek-standard-32", DisableResizePreemptionOwner)},
			pods:           podsAboveMaxSize(),
			wantNoSnapshot: true,
		},
		{
			name:        "untracked node",
			owners:      caOwner,
			pods:        podsAboveMaxSize(),
			untracked:   true,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:           "resize in progress",
			owners:         caOwner,
			pods:           podsAboveMaxSize(),
			desired:        fullSize,
			upsizable:      fullSize,
			reachable:      fullSize,
			resizing:       true,
			wantOwners:     caOwner,
			wantPatches:    0,
			wantNoSnapshot: true,
		},
		{
			name:          "within resize grace period",
			owners:        caOwner,
			pods:          podsAboveMaxSize(),
			desired:       fullSize,
			upsizable:     fullSize,
			reachable:     fullSize,
			lastOperation: testStart.Add(time.Second - resizeGracePeriod),
			wantOwners:    caOwner,
			wantPatches:   0,
		},
		{
			name:          "after resize grace period",
			owners:        caOwner,
			pods:          podsAboveMaxSize(),
			desired:       fullSize,
			upsizable:     fullSize,
			reachable:     fullSize,
			lastOperation: testStart.Add(-resizeGracePeriod),
			wantOwners:    nil,
			wantPatches:   1,
		},
		{
			name:   "infeasible resize is ignored",
			owners: caOwner,
			pods: []*apiv1.Pod{
				makeTestPod("pod-1", 14000, 56, withResizePending(apiv1.PodReasonInfeasible)),
				makeTestPod("pod-2", 3000, 12),
			},
			desired:        fullSize,
			upsizable:      fullSize,
			reachable:      fullSize,
			wantNoSnapshot: true,
			wantOwners:     caOwner,
			wantPatches:    0,
		},
		{
			name:   "terminating, completed and balloon pods are ignored",
			owners: caOwner,
			pods: []*apiv1.Pod{
				makeTestPod("pod-1", 14000, 56, deferred),
				makeTestPod("pod-succeeded", 8000, 32, func(p *apiv1.Pod) { p.Status.Phase = apiv1.PodSucceeded }),
				makeTestPod("pod-failed", 8000, 32, func(p *apiv1.Pod) { p.Status.Phase = apiv1.PodFailed }),
				makeTestPod("pod-terminating", 8000, 32, func(p *apiv1.Pod) { p.DeletionTimestamp = &metav1.Time{Time: testStart} }),
				balloonPod,
			},
			desired:     fullSize,
			upsizable:   fullSize,
			reachable:   fullSize,
			wantOwners:  caOwner,
			wantPatches: 0,
		},
		{
			name:           "node without policy: pod list error preserves empty policy",
			owners:         nil,
			pods:           podsAboveMaxSize(),
			desired:        fullSize,
			upsizable:      fullSize,
			reachable:      fullSize,
			podLister:      errPodLister{},
			wantNoSnapshot: true,
			wantOwners:     nil,
			wantPatches:    0,
		},
		{
			name:           "node with policy: pod list error preserves existing policy",
			owners:         caOwner,
			pods:           podsAboveMaxSize(),
			desired:        fullSize,
			upsizable:      fullSize,
			reachable:      fullSize,
			podLister:      errPodLister{},
			wantNoSnapshot: true,
			wantOwners:     caOwner,
			wantPatches:    0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			machineType := tc.machineType
			if machineType == "" {
				machineType = "ek-standard-32"
			}
			node := makeTestNode("node-1", machineType, tc.owners...)
			env := newTestEnv(t, true, map[string]bool{"ek": true}, append([]*apiv1.Node{node}, tc.extraNodes...)...)
			env.add(t, tc.pods...)

			nodes := &fakeResizableNodes{resizing: tc.resizing}
			entry := operationtracker.ResizableNode{
				MachineFamily:     "ek",
				DesiredSize:       tc.desired,
				UpsizableMaxSize:  tc.upsizable,
				ReachableMaxSize:  tc.reachable,
				LastOperationTime: tc.lastOperation,
			}
			if !tc.untracked {
				if tc.allNodesOverride != nil {
					nodes.allNodes = operationtracker.ResizableNodesSnapshot{node.Name: *tc.allNodesOverride}
				} else {
					nodes.allNodes = operationtracker.ResizableNodesSnapshot{node.Name: entry}
				}
			}
			if !tc.untracked && !tc.notResizable {
				nodes.resizable = operationtracker.ResizableNodesSnapshot{node.Name: entry}
			}
			env.setDynamicEvaluator(nodes)
			if tc.podLister != nil {
				env.r.dynamic.podLister = tc.podLister
			}

			env.r.reconcileOnce(t.Context())

			wantCalls := []snapshotCall{
				{ForceRefresh: true, Mode: operationtracker.AllNodes},
				{ForceRefresh: false, Mode: operationtracker.ResizableOnly},
			}
			if tc.wantNoSnapshot {
				wantCalls = nil
			}
			if diff := cmp.Diff(wantCalls, nodes.snapshotCalls); diff != "" {
				t.Errorf("reconcileOnce(%q) snapshotCalls mismatch (-want +got):\n%s", tc.name, diff)
			}
			if got := env.patchCount(); got != tc.wantPatches {
				t.Errorf("reconcileOnce(%q) patchCount = %d, want %d", tc.name, got, tc.wantPatches)
			}
			if diff := cmp.Diff(policyOf(tc.wantOwners...), env.policy(t, node.Name)); diff != "" {
				t.Errorf("reconcileOnce(%q) node.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

type nodeKind string

const (
	nodeKindAddition  nodeKind = "addition"
	nodeKindRemoval   nodeKind = "removal"
	nodeKindUntouched nodeKind = "untouched"
)

type testNodeSpec struct {
	kind  nodeKind
	count int
}

func setupPrioritizationEnv(t *testing.T, specs []testNodeSpec) (*testEnv, map[string]nodeKind) {
	t.Helper()
	maxSize := size.Allocatable{MilliCpus: 16000, KBytes: 64 * size.GiBToKiB}
	snap := make(operationtracker.ResizableNodesSnapshot)
	kindByName := make(map[string]nodeKind)
	var (
		nodes []*apiv1.Node
		pods  []*apiv1.Pod
		seq   int
	)
	for _, spec := range specs {
		for range spec.count {
			seq++
			name := fmt.Sprintf("node-%02d", seq)
			kindByName[name] = spec.kind
			switch spec.kind {
			case nodeKindAddition:
				nodes = append(nodes, makeTestNode(name, "ek-standard-32"))
			case nodeKindRemoval:
				nodes = append(nodes, makeTestNode(name, "ek-standard-32", DisableResizePreemptionOwner))
				pods = append(pods, podsAboveMaxSizeForNode(name)...)
				snap[name] = operationtracker.ResizableNode{
					MachineFamily:    "ek",
					DesiredSize:      maxSize,
					UpsizableMaxSize: maxSize,
					ReachableMaxSize: maxSize,
				}
			case nodeKindUntouched:
				nodes = append(nodes, makeTestNode(name, "ek-standard-32", DisableResizePreemptionOwner))
			default:
				t.Fatalf("unexpected nodeKind %q", spec.kind)
			}
		}
	}
	env := newTestEnv(t, true, map[string]bool{"ek": true}, nodes...)
	env.add(t, pods...)
	env.setDynamicEvaluator(&fakeResizableNodes{allNodes: snap, resizable: snap})
	return env, kindByName
}

func extractPatchedNodeNames(actions []clienttesting.Action) ([]string, error) {
	var names []string
	for _, a := range actions {
		if a.GetVerb() == "patch" && a.GetResource().Resource == "nodes" {
			pa, ok := a.(clienttesting.PatchAction)
			if !ok {
				return nil, fmt.Errorf("unexpected patch action type %T", a)
			}
			names = append(names, pa.GetName())
		}
	}
	return names, nil
}

func TestReconcileOnce_PatchPrioritization(t *testing.T) {
	testCases := []struct {
		name      string
		nodes     []testNodeSpec
		wantKinds []nodeKind
	}{
		{
			name: "removals prioritized when combined count exceeds limit",
			nodes: []testNodeSpec{
				{kind: nodeKindAddition, count: maxPatchesPerPass},
				{kind: nodeKindRemoval, count: 1},
				{kind: nodeKindUntouched, count: 2},
			},
			wantKinds: slices.Concat(slices.Repeat([]nodeKind{nodeKindRemoval}, 1), slices.Repeat([]nodeKind{nodeKindAddition}, maxPatchesPerPass-1)),
		},
		{
			name: "all fit within maxPatchesPerPass",
			nodes: []testNodeSpec{
				{kind: nodeKindAddition, count: 2},
				{kind: nodeKindRemoval, count: 2},
				{kind: nodeKindUntouched, count: 1},
			},
			wantKinds: slices.Concat(slices.Repeat([]nodeKind{nodeKindRemoval}, 2), slices.Repeat([]nodeKind{nodeKindAddition}, 2)),
		},
		{
			name: "removals only exceeding limit",
			nodes: []testNodeSpec{
				{kind: nodeKindRemoval, count: maxPatchesPerPass + 2},
			},
			wantKinds: slices.Repeat([]nodeKind{nodeKindRemoval}, maxPatchesPerPass),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env, kindByName := setupPrioritizationEnv(t, tc.nodes)
			env.r.reconcileOnce(t.Context())

			patchedNames, err := extractPatchedNodeNames(env.client.Actions())
			if err != nil {
				t.Fatalf("extractPatchedNodeNames() failed for %q: %v", tc.name, err)
			}
			gotKinds := make([]nodeKind, 0, len(patchedNames))
			for _, name := range patchedNames {
				kind, ok := kindByName[name]
				if !ok {
					t.Fatalf("reconcileOnce(%q) patched unknown node %q", tc.name, name)
				}
				gotKinds = append(gotKinds, kind)
			}
			if diff := cmp.Diff(tc.wantKinds, gotKinds); diff != "" {
				t.Errorf("reconcileOnce(%q) patched node kinds mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}
