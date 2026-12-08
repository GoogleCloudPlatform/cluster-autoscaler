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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const otherOwner = "other.io/owner"

var testStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type fakeResizingProvider struct {
	enabledByFamily map[string]bool
	mcp             *machinetypes.MachineConfigProvider
}

func (f fakeResizingProvider) ResizingEnabled(family string) bool {
	return f.enabledByFamily[family]
}

func (f fakeResizingProvider) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	return f.mcp
}

type testEnv struct {
	r               *Reconciler
	client          *fake.Clientset
	informerFactory informers.SharedInformerFactory
	clk             *clock.FakeClock
	indexer         cache.Indexer
}

func newTestEnv(t *testing.T, enabled bool, resizingEnabledByFamily map[string]bool, nodes ...*apiv1.Node) *testEnv {
	t.Helper()

	objs := make([]runtime.Object, 0, len(nodes))
	for _, n := range nodes {
		objs = append(objs, n)
	}
	client := fake.NewSimpleClientset(objs...)
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	indexer := informerFactory.Core().V1().Nodes().Informer().GetIndexer()
	for _, n := range nodes {
		if err := indexer.Add(n); err != nil {
			t.Fatalf("failed to add node %q to indexer: %v", n.Name, err)
		}
	}

	testClock := clock.NewFakeClock(testStart)
	optsTracker := tracking.StaticOptionsTracker(options.AutoscalingOptions{
		InternalOptions: options.InternalOptions{ResizableVmUpsizeBeforeIpprPreemptionEnabled: enabled},
	})
	r := NewReconciler(client, informerFactory,
		fakeResizingProvider{enabledByFamily: resizingEnabledByFamily, mcp: machinetypes.NewMachineConfigProvider(nil)},
		optsTracker, nil)
	r.clk = testClock
	return &testEnv{r: r, client: client, informerFactory: informerFactory, clk: testClock, indexer: indexer}
}

// syncInformer copies the API server's current node state into the informer
// cache, simulating watch events after patches.
func (e *testEnv) syncInformer(t *testing.T) {
	t.Helper()
	nodes, err := e.client.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list nodes: %v", err)
	}
	for i := range nodes.Items {
		if err := e.indexer.Update(&nodes.Items[i]); err != nil {
			t.Fatalf("failed to update node %q in indexer: %v", nodes.Items[i].Name, err)
		}
	}
}

func (e *testEnv) patchCount() int {
	count := 0
	for _, a := range e.client.Actions() {
		if a.GetVerb() == "patch" && a.GetResource().Resource == "nodes" {
			count++
		}
	}
	return count
}

func (e *testEnv) policy(t *testing.T, name string) *apiv1.NodePodPreemptionPolicy {
	t.Helper()
	n, err := e.client.CoreV1().Nodes().Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get node %q: %v", name, err)
	}
	return n.Spec.PodPreemptionPolicy
}

func (e *testEnv) paused() bool {
	return e.r.clk.Now().Before(e.r.unsupportedUntil)
}

func makeTestNode(name, machineType string, owners ...string) *apiv1.Node {
	n := test.BuildTestNode(name, 4000, 16*1024*1024*1024)
	n.ResourceVersion = "1"
	if machineType != "" {
		n.Labels[apiv1.LabelInstanceTypeStable] = machineType
	}
	n.Spec.PodPreemptionPolicy = policyOf(owners...)
	return n
}

func policyOf(owners ...string) *apiv1.NodePodPreemptionPolicy {
	if len(owners) == 0 {
		return nil
	}
	return &apiv1.NodePodPreemptionPolicy{DisableResizePreemption: slices.Clone(owners)}
}

func TestReconcileOnce(t *testing.T) {
	toBeDeleted := func(n *apiv1.Node) {
		n.Spec.Taints = append(n.Spec.Taints, apiv1.Taint{Key: taints.ToBeDeletedTaint, Value: "true", Effect: apiv1.TaintEffectNoSchedule})
	}
	deleting := func(n *apiv1.Node) {
		now := metav1.Now()
		n.DeletionTimestamp = &now
		n.Finalizers = []string{"test.io/finalizer"}
	}

	testCases := []struct {
		name        string
		enabled     bool
		machineType string
		owners      []string
		mutate      func(*apiv1.Node)
		wantOwners  []string
		wantPatches int
	}{
		{
			name:        "enabled, resizable node without entry gets entry",
			enabled:     true,
			machineType: "ek-standard-8",
			wantOwners:  []string{DisableResizePreemptionOwner},
			wantPatches: 1,
		},
		{
			name:        "enabled, resizable node keeps other owner's entry",
			enabled:     true,
			machineType: "e4a-standard-8",
			owners:      []string{otherOwner},
			wantOwners:  []string{otherOwner, DisableResizePreemptionOwner},
			wantPatches: 1,
		},
		{
			name:        "enabled, resizable node already has entry",
			enabled:     true,
			machineType: "ek-standard-8",
			owners:      []string{DisableResizePreemptionOwner},
			wantOwners:  []string{DisableResizePreemptionOwner},
		},
		{
			name:        "enabled, family with resizing disabled loses only CA's entry",
			enabled:     true,
			machineType: "e4-standard-8",
			owners:      []string{otherOwner, DisableResizePreemptionOwner},
			wantOwners:  []string{otherOwner},
			wantPatches: 1,
		},
		{
			name:        "enabled, non-resizable family is untouched",
			enabled:     true,
			machineType: "e2-medium",
		},
		{
			name:       "enabled, node without instance type label is untouched",
			enabled:    true,
			owners:     []string{DisableResizePreemptionOwner},
			wantOwners: []string{DisableResizePreemptionOwner},
		},
		{
			name:        "enabled, node marked for scale-down is skipped",
			enabled:     true,
			machineType: "ek-standard-8",
			mutate:      toBeDeleted,
		},
		{
			name:        "enabled, deleting node is skipped",
			enabled:     true,
			machineType: "ek-standard-8",
			mutate:      deleting,
		},
		{
			name:        "disabled, CA's only entry is removed with the empty policy",
			machineType: "ek-standard-8",
			owners:      []string{DisableResizePreemptionOwner},
			wantPatches: 1,
		},
		{
			name:        "disabled, other owner's entry is kept",
			machineType: "ek-standard-8",
			owners:      []string{otherOwner, DisableResizePreemptionOwner},
			wantOwners:  []string{otherOwner},
			wantPatches: 1,
		},
		{
			name:        "disabled, resizable node without entry is untouched",
			machineType: "ek-standard-8",
		},
		{
			name:        "disabled, node without instance type label loses CA's entry",
			owners:      []string{DisableResizePreemptionOwner},
			wantPatches: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTestNode("node", tc.machineType, tc.owners...)
			if tc.mutate != nil {
				tc.mutate(node)
			}
			env := newTestEnv(t, tc.enabled, map[string]bool{"ek": true, "e4a": true, "e4": false}, node)

			env.r.reconcileOnce(t.Context())

			if got := env.patchCount(); got != tc.wantPatches {
				t.Errorf("reconcileOnce(%q): patchCount() = %d, want %d", tc.name, got, tc.wantPatches)
			}
			if diff := cmp.Diff(policyOf(tc.wantOwners...), env.policy(t, "node")); diff != "" {
				t.Errorf("reconcileOnce(%q) node.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

// failFirstPatchedNode intercepts patch actions so reaction handles whichever
// node is patched first and returns a helper reporting the remaining node once
// a patch attempt has occurred.
func failFirstPatchedNode(env *testEnv, reaction clienttesting.ReactionFunc) func() (string, bool) {
	var failedNode string
	env.client.PrependReactor("patch", "nodes", func(action clienttesting.Action) (bool, runtime.Object, error) {
		name := action.(clienttesting.PatchAction).GetName()
		if failedNode == "" {
			failedNode = name
		}
		if name == failedNode {
			return reaction(action)
		}
		return false, nil, nil
	})
	return func() (string, bool) {
		if failedNode == "" {
			return "", false
		}
		if failedNode == "node-2" {
			return "node-1", true
		}
		return "node-2", true
	}
}

func TestReconcileOnce_PatchErrors(t *testing.T) {
	silentDrop := func(action clienttesting.Action) (bool, runtime.Object, error) {
		name := action.(clienttesting.PatchAction).GetName()
		return true, makeTestNode(name, "ek-standard-8"), nil
	}
	failWith := func(err error) clienttesting.ReactionFunc {
		return func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, err }
	}

	testCases := []struct {
		name string
		// reaction handles the first patched node; the remaining node
		// is patched normally.
		reaction        clienttesting.ReactionFunc
		wantPaused      bool
		wantPatches     int
		wantOtherOwners []string
	}{
		{
			name: "422 FieldValueForbidden on podPreemptionPolicy pauses",
			reaction: failWith(errors.NewInvalid(schema.GroupKind{Kind: "Node"}, "node-1",
				field.ErrorList{field.Forbidden(field.NewPath("spec", "podPreemptionPolicy"), "")})),
			wantPaused:  true,
			wantPatches: 1,
		},
		{
			name:        "400 BadRequest pauses",
			reaction:    failWith(errors.NewBadRequest("unknown field")),
			wantPaused:  true,
			wantPatches: 1,
		},
		{
			name:        "silently dropped field pauses",
			reaction:    silentDrop,
			wantPaused:  true,
			wantPatches: 1,
		},
		{
			name:            "403 Forbidden is a per-node error",
			reaction:        failWith(errors.NewForbidden(apiv1.Resource("nodes"), "node-1", nil)),
			wantPatches:     2,
			wantOtherOwners: []string{DisableResizePreemptionOwner},
		},
		{
			name: "422 TooMany owners is a per-node error",
			reaction: failWith(errors.NewInvalid(schema.GroupKind{Kind: "Node"}, "node-1",
				field.ErrorList{field.TooMany(field.NewPath("spec", "podPreemptionPolicy", "disableResizePreemption"), 21, 20)})),
			wantPatches:     2,
			wantOtherOwners: []string{DisableResizePreemptionOwner},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t, true, map[string]bool{"ek": true},
				makeTestNode("node-1", "ek-standard-8"), makeTestNode("node-2", "ek-standard-8"))
			otherNode := failFirstPatchedNode(env, tc.reaction)

			env.r.reconcileOnce(t.Context())

			if got := env.paused(); got != tc.wantPaused {
				t.Errorf("reconcileOnce(%q): paused() = %v, want %v", tc.name, got, tc.wantPaused)
			}
			if got := env.patchCount(); got != tc.wantPatches {
				t.Errorf("reconcileOnce(%q): patchCount() = %d, want %d", tc.name, got, tc.wantPatches)
			}
			other, ok := otherNode()
			if !ok {
				t.Fatalf("reconcileOnce(%q) made 0 patch attempts, want at least 1", tc.name)
			}
			if diff := cmp.Diff(policyOf(tc.wantOtherOwners...), env.policy(t, other)); diff != "" {
				t.Errorf("reconcileOnce(%q) %s.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", tc.name, other, diff)
			}
		})
	}
}

func TestReconcileOnce_PauseAndRecovery(t *testing.T) {
	env := newTestEnv(t, true, map[string]bool{"ek": true},
		makeTestNode("node-1", "ek-standard-8"), makeTestNode("node-2", "ek-standard-8"))
	gateEnabled := false
	env.client.PrependReactor("patch", "nodes", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if gateEnabled {
			return false, nil, nil
		}
		return true, nil, errors.NewInvalid(schema.GroupKind{Kind: "Node"}, action.(clienttesting.PatchAction).GetName(),
			field.ErrorList{field.Forbidden(field.NewPath("spec", "podPreemptionPolicy"), "")})
	})

	// Sequential steps against the same Reconciler and fake clock to verify
	// cooldown, re-probing, and recovery (wantPatches is cumulative).
	steps := []struct {
		name        string
		advance     time.Duration
		gateEnabled bool
		wantPatches int
		wantPaused  bool
	}{
		{name: "gate off: first patch is rejected and the pass aborts", wantPatches: 1, wantPaused: true},
		{name: "within the pause: no patches", advance: 30 * time.Second, wantPatches: 1, wantPaused: true},
		{name: "after the pause: probe is rejected again", advance: 30 * time.Second, wantPatches: 2, wantPaused: true},
		{name: "gate on: probe succeeds and the batch continues", advance: 1 * time.Minute, gateEnabled: true, wantPatches: 4},
		{name: "converged: no further patches", gateEnabled: true, wantPatches: 4},
	}
	for _, step := range steps {
		env.clk.Step(step.advance)
		gateEnabled = step.gateEnabled
		env.syncInformer(t)

		env.r.reconcileOnce(t.Context())

		if got := env.patchCount(); got != step.wantPatches {
			t.Errorf("reconcileOnce(%q): patchCount() = %d, want %d", step.name, got, step.wantPatches)
		}
		if got := env.paused(); got != step.wantPaused {
			t.Errorf("reconcileOnce(%q): paused() = %v, want %v", step.name, got, step.wantPaused)
		}
	}
	for _, name := range []string{"node-1", "node-2"} {
		if diff := cmp.Diff(policyOf(DisableResizePreemptionOwner), env.policy(t, name)); diff != "" {
			t.Errorf("reconcileOnce() %s.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", name, diff)
		}
	}
}

func TestReconcileOnce_PerPassCap(t *testing.T) {
	nodes := make([]*apiv1.Node, maxPatchesPerPass+1)
	for i := range nodes {
		nodes[i] = makeTestNode(fmt.Sprintf("node-%02d", i+1), "ek-standard-8")
	}
	env := newTestEnv(t, true, map[string]bool{"ek": true}, nodes...)

	env.r.reconcileOnce(t.Context())
	if got := env.patchCount(); got != maxPatchesPerPass {
		t.Fatalf("reconcileOnce(pass 1): patchCount() = %d, want %d", got, maxPatchesPerPass)
	}

	env.syncInformer(t)
	env.r.reconcileOnce(t.Context())
	if got := env.patchCount(); got != len(nodes) {
		t.Errorf("reconcileOnce(pass 2): patchCount() = %d, want %d", got, len(nodes))
	}
	for _, n := range nodes {
		if diff := cmp.Diff(policyOf(DisableResizePreemptionOwner), env.policy(t, n.Name)); diff != "" {
			t.Errorf("reconcileOnce(pass 2) %s.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", n.Name, diff)
		}
	}
}

var registerMetricsOnce sync.Once

var allReasons = []metrics.IpprPreemptionReason{
	metrics.IpprPreemptionReasonMaxSizeReached,
	metrics.IpprPreemptionReasonNotResizable,
	metrics.IpprPreemptionReasonDesiredAboveMax,
}

// maxSizeSnapshot returns a snapshot with node-1 at 16 CPUs / 64Gi desired and
// the given reachable CPU max.
func maxSizeSnapshot(reachableCPU int64) operationtracker.ResizableNodesSnapshot {
	desired := size.Allocatable{MilliCpus: 16000, KBytes: 64 * size.GiBToKiB}
	reachable := size.Allocatable{MilliCpus: reachableCPU, KBytes: 64 * size.GiBToKiB}
	return operationtracker.ResizableNodesSnapshot{
		"node-1": {MachineFamily: "ek", DesiredSize: desired, UpsizableMaxSize: reachable, ReachableMaxSize: reachable},
	}
}

func newMetricTestEnv(t *testing.T, enabled bool, allNodes, resizable operationtracker.ResizableNodesSnapshot) *testEnv {
	t.Helper()
	registerMetricsOnce.Do(metrics.RegisterAll)
	metrics.ResetAllForTest()
	env := newTestEnv(t, enabled, map[string]bool{"ek": true}, makeTestNode("node-1", "ek-standard-32", DisableResizePreemptionOwner))
	env.add(t, podsAboveMaxSize()...)
	env.setDynamicEvaluator(&fakeResizableNodes{allNodes: allNodes, resizable: resizable})
	return env
}

func mustReadEnabledMetrics(t *testing.T, env *testEnv) map[metrics.IpprPreemptionReason]float64 {
	t.Helper()
	env.r.reconcileOnce(t.Context())
	// CA doesn't patch the node again once its entry is removed, so it
	// records the metric only once.
	env.syncInformer(t)
	env.r.reconcileOnce(t.Context())

	gotCounts := make(map[metrics.IpprPreemptionReason]float64, len(allReasons))
	for _, reason := range allReasons {
		got, err := metrics.GetResizableVmIpprPreemptionEnabledCountForTest("ek", reason)
		if err != nil {
			t.Fatalf("GetResizableVmIpprPreemptionEnabledCountForTest(%q, %q) failed: %v", "ek", reason, err)
		}
		gotCounts[reason] = got
	}
	return gotCounts
}

func metricCounts(want map[metrics.IpprPreemptionReason]float64) map[metrics.IpprPreemptionReason]float64 {
	counts := make(map[metrics.IpprPreemptionReason]float64, len(allReasons))
	for _, reason := range allReasons {
		counts[reason] = want[reason]
	}
	return counts
}

func TestReconcileOnce_PreemptionEnabledMetric(t *testing.T) {
	testCases := []struct {
		name       string
		allNodes   operationtracker.ResizableNodesSnapshot
		resizable  operationtracker.ResizableNodesSnapshot
		disabled   bool
		wantCounts map[metrics.IpprPreemptionReason]float64
	}{
		{
			name:       "max size reached recorded once",
			allNodes:   maxSizeSnapshot(16000),
			resizable:  maxSizeSnapshot(16000),
			wantCounts: map[metrics.IpprPreemptionReason]float64{metrics.IpprPreemptionReasonMaxSizeReached: 1},
		},
		{
			name:       "not resizable recorded once",
			allNodes:   maxSizeSnapshot(16000),
			wantCounts: map[metrics.IpprPreemptionReason]float64{metrics.IpprPreemptionReasonNotResizable: 1},
		},
		{
			name:       "desired above max recorded once",
			allNodes:   maxSizeSnapshot(12000),
			resizable:  maxSizeSnapshot(12000),
			wantCounts: map[metrics.IpprPreemptionReason]float64{metrics.IpprPreemptionReasonDesiredAboveMax: 1},
		},
		{
			name:      "not recorded when feature is disabled",
			allNodes:  maxSizeSnapshot(16000),
			resizable: maxSizeSnapshot(16000),
			disabled:  true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newMetricTestEnv(t, !tc.disabled, tc.allNodes, tc.resizable)
			gotCounts := mustReadEnabledMetrics(t, env)
			if diff := cmp.Diff(metricCounts(tc.wantCounts), gotCounts); diff != "" {
				t.Errorf("reconcileOnce(%q) metric counts mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestReconcileOnce_PreemptionEnabledMetric_PatchError(t *testing.T) {
	env := newMetricTestEnv(t, true, maxSizeSnapshot(16000), maxSizeSnapshot(16000))
	env.client.PrependReactor("patch", "nodes", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.NewForbidden(apiv1.Resource("nodes"), "node-1", nil)
	})
	gotCounts := mustReadEnabledMetrics(t, env)
	if diff := cmp.Diff(metricCounts(nil), gotCounts); diff != "" {
		t.Errorf("reconcileOnce(patch error) metric counts mismatch (-want +got):\n%s", diff)
	}
}

func TestReconcileOnce_PreemptionEnabledMetric_NoOpConflict(t *testing.T) {
	env := newMetricTestEnv(t, true, maxSizeSnapshot(16000), maxSizeSnapshot(16000))
	// Simulate the entry already removed on the API server while the informer cache is stale.
	if _, err := env.client.CoreV1().Nodes().Update(t.Context(), makeTestNode("node-1", "ek-standard-32"), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Nodes().Update() failed: %v", err)
	}
	conflicted := false
	env.client.PrependReactor("patch", "nodes", func(clienttesting.Action) (bool, runtime.Object, error) {
		if !conflicted {
			conflicted = true
			return true, nil, errors.NewConflict(apiv1.Resource("nodes"), "node-1", nil)
		}
		return false, nil, nil
	})
	gotCounts := mustReadEnabledMetrics(t, env)
	if diff := cmp.Diff(metricCounts(nil), gotCounts); diff != "" {
		t.Errorf("reconcileOnce(no-op conflict) metric counts mismatch (-want +got):\n%s", diff)
	}
}

func TestAddCAOwnerEntry(t *testing.T) {
	testCases := []struct {
		name       string
		owners     []string
		wantOwners []string
		wantChange bool
	}{
		{name: "add to empty policy", wantOwners: []string{DisableResizePreemptionOwner}, wantChange: true},
		{name: "add next to other owner", owners: []string{otherOwner}, wantOwners: []string{otherOwner, DisableResizePreemptionOwner}, wantChange: true},
		{name: "add when present", owners: []string{DisableResizePreemptionOwner}, wantOwners: []string{DisableResizePreemptionOwner}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTestNode("node", "ek-standard-8", tc.owners...)
			if got := addCAOwnerEntry(node); got != tc.wantChange {
				t.Errorf("addCAOwnerEntry(owners=%v) = %v, want %v", tc.owners, got, tc.wantChange)
			}
			if diff := cmp.Diff(policyOf(tc.wantOwners...), node.Spec.PodPreemptionPolicy); diff != "" {
				t.Errorf("addCAOwnerEntry(owners=%v) node.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", tc.owners, diff)
			}
		})
	}
}

func TestRemoveCAOwnerEntry(t *testing.T) {
	testCases := []struct {
		name       string
		owners     []string
		wantOwners []string
		wantChange bool
	}{
		{name: "remove last entry clears policy", owners: []string{DisableResizePreemptionOwner}, wantChange: true},
		{name: "remove keeps other owner", owners: []string{otherOwner, DisableResizePreemptionOwner}, wantOwners: []string{otherOwner}, wantChange: true},
		{name: "remove when absent", owners: []string{otherOwner}, wantOwners: []string{otherOwner}},
		{name: "remove from nil policy"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTestNode("node", "ek-standard-8", tc.owners...)
			if got := removeCAOwnerEntry(node); got != tc.wantChange {
				t.Errorf("removeCAOwnerEntry(owners=%v) = %v, want %v", tc.owners, got, tc.wantChange)
			}
			if diff := cmp.Diff(policyOf(tc.wantOwners...), node.Spec.PodPreemptionPolicy); diff != "" {
				t.Errorf("removeCAOwnerEntry(owners=%v) node.Spec.PodPreemptionPolicy mismatch (-want +got):\n%s", tc.owners, diff)
			}
		})
	}
}
