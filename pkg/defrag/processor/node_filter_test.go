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

package processor

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gang/gangtest"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"

	apiv1 "k8s.io/api/core/v1"
	v1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/observability"
	scaledown_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/eligibility"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability/rules"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestNewValidCandidateNodes(t *testing.T) {
	onlyNXNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			var result []*apiv1.Node
			for _, n := range nodes {
				if strings.HasPrefix(n.Name, "n") {
					result = append(result, n)
				}
			}
			return result
		},
	}

	pdbs := []*v1.PodDisruptionBudget{
		buildPdb("pdb-remaining", 1),
		buildPdb("pdb-missing", 0),
	}
	pdbTracker := pdb.NewBasicRemainingPdbTracker()
	err := pdbTracker.SetPdbs(pdbs)
	assert.NoError(t, err)

	testCases := []struct {
		name              string
		nodesWithPods     map[*apiv1.Node][]*apiv1.Pod
		allCandidateNodes []string
		wantNodes         []string
	}{
		{
			name: "no nodes",
		},
		{
			name: "some valid nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-remaining"),
				},
			},
			wantNodes: []string{"n1", "n2", "n3"},
		},
		{
			name: "some valid candidate nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-remaining"),
				},
			},
			allCandidateNodes: []string{"n1"},
			wantNodes:         []string{"n2", "n3"},
		},
		{
			name: "various nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n3"), "rs"), "pdb-remaining"),
				},
				test.BuildTestNode("n4", 1000, 1):      {},
				buildUpcomingNode("n5", 1000, 1):       {},
				buildDuringDeletionNode("n6", 1000, 1): {},
				buildReadyNode("n7", 1000, 1): {
					test.BuildScheduledTestPod("p3", 100, 1, "n7"),
				},
				buildReadyNode("n8", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p4", 100, 1, "n2"), "rs"), "pdb-missing"),
				},
				buildReadyNode("m1", 1000, 1): {},
			},
			allCandidateNodes: []string{"n3"},
			wantNodes:         []string{"n1", "n2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
				CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
			}
			for node, pods := range tc.nodesWithPods {
				assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			allCandidateNodes := make(map[string]bool)
			for _, node := range tc.allCandidateNodes {
				allCandidateNodes[node] = true
			}

			factory := newDefragNodeFilterFactory(nil, onlyNXNodesProcessor, options.NodeDeleteOptions{}, rules.Default(options.NodeDeleteOptions{}), newTestTrackerFactory(nil), nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)

			gotNodes, err := nodeFilter.newValidCandidateNodes(ctx, pdbTracker, allCandidateNodes)
			assert.NoError(t, err)
			assert.ElementsMatch(t, tc.wantNodes, gotNodes)
		})
	}
}

func TestFilterInvalidCandidateNodes(t *testing.T) {
	onlyNXNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			var result []*apiv1.Node
			for _, n := range nodes {
				if strings.HasPrefix(n.Name, "n") {
					result = append(result, n)
				}
			}
			return result
		},
	}

	pdbs := []*v1.PodDisruptionBudget{
		buildPdb("pdb-remaining", 1),
		buildPdb("pdb-missing", 0),
	}
	pdbTracker := pdb.NewBasicRemainingPdbTracker()
	err := pdbTracker.SetPdbs(pdbs)
	assert.NoError(t, err)

	testCases := []struct {
		name          string
		nodesWithPods map[*apiv1.Node][]*apiv1.Pod
		candidate     *defrag.Candidate
		wantNodes     []string
	}{
		{
			name:      "candidate without nodes",
			candidate: &defrag.Candidate{IsAtomic: true},
		},
		{
			name: "candidate with valid nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-remaining"),
				},
			},
			candidate: &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3"}},
			wantNodes: []string{"n1", "n2", "n3"},
		},
		{
			name: "candidate with invalid and deleted nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				test.BuildTestNode("n1", 1000, 1):      {},
				buildUpcomingNode("n2", 1000, 1):       {},
				buildDuringDeletionNode("n3", 1000, 1): {},
				buildReadyNode("n4", 1000, 1): {
					test.BuildScheduledTestPod("p1", 100, 1, "n4"),
				},
				buildReadyNode("n5", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-missing"),
				},
				buildReadyNode("m1", 1000, 1): {},
			},
			candidate: &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3", "n4", "n5", "m1"}},
		},
		{
			name: "candidate with various nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-remaining"),
				},
				test.BuildTestNode("n4", 1000, 1):      {},
				buildUpcomingNode("n5", 1000, 1):       {},
				buildDuringDeletionNode("n6", 1000, 1): {},
				buildReadyNode("n7", 1000, 1): {
					test.BuildScheduledTestPod("p3", 100, 1, "n6"),
				},
				buildReadyNode("n8", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p4", 100, 1, "n2"), "rs"), "pdb-missing"),
				},
				buildReadyNode("m1", 1000, 1): {},
			},
			candidate: &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "m1"}},
			wantNodes: []string{"n1", "n2", "n3"},
		},
		{
			name: "candidate with invalid nodes according to plugin",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "pdb-remaining"),
				},
			},
			candidate: &defrag.Candidate{IsAtomic: true,
				Nodes: []string{"n1", "n2", "n3"},
				Plugin: &fakePlugin{
					validFilter: func(nodeName string) bool {
						return nodeName != "n2"
					},
				},
			},
			wantNodes: []string{"n1", "n3"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
				CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
			}
			for node, pods := range tc.nodesWithPods {
				assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			if tc.candidate.Plugin == nil {
				tc.candidate.Plugin = &fakePlugin{}
			}

			deleteOpts := options.NodeDeleteOptions{}
			factory := newDefragNodeFilterFactory(nil, onlyNXNodesProcessor, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)
			nodeFilter.filterInvalidCandidateNodes(ctx, pdbTracker, tc.candidate)
			assert.Equal(t, tc.wantNodes, tc.candidate.Nodes)
		})
	}
}

func TestFilterDeletedCandidateNodes(t *testing.T) {
	onlyNXNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
	}

	testCases := []struct {
		name          string
		nodesWithPods map[*apiv1.Node][]*apiv1.Pod
		candidate     *defrag.Candidate
		wantNodes     []string
	}{
		{
			name:      "candidate without nodes",
			candidate: &defrag.Candidate{IsAtomic: true},
		},
		{
			name: "candidate with existing, deleted, and terminating nodes",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1):             {},
				buildDuringDeletionNode("n2", 1000, 1):    {},
				buildReadyNode("n3", 1000, 1):             {},
				buildUnschedulableNode("n5", 1000, 1):     {},
				buildDeletionTimestampNode("n6", 1000, 1): {},
			},
			candidate: &defrag.Candidate{
				Nodes: []string{"n1", "n2", "n3", "n4", "n5", "n6"},
			},
			wantNodes: []string{"n1", "n3"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
				CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
			}
			for node, pods := range tc.nodesWithPods {
				assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			deleteOpts := options.NodeDeleteOptions{}
			factory := newDefragNodeFilterFactory(nil, onlyNXNodesProcessor, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)
			nodeFilter.filterDeletedCandidateNodes(ctx, tc.candidate)
			assert.Equal(t, tc.wantNodes, tc.candidate.Nodes)
		})
	}
}

func TestFilterDeletedCandidateNodesReportsPipelineReasonForCordonedNode(t *testing.T) {
	// A node pool operation cordons the nodes it works on, and the scale-down
	// pipeline knows about the operation. A tracked candidate's node that gets
	// cordoned that way is reported under the operation, not as a cordon.
	chain := scaledown_processors.NewGkeInternalAutoscalingScaleDownNodeProcessor([]nodes.ScaleDownNodeProcessor{
		&droppingProcessorWithReason{reason: observability.NodePoolOperationInProgress},
	})
	ctx := &ca_context.AutoscalingContext{
		ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
		CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
	}
	assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(buildUnschedulableNode("n1", 1000, 1))))

	deleteOpts := options.NodeDeleteOptions{}
	factory := newDefragNodeFilterFactory(nil, chain, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
	nodeFilter, err := factory.NewDefragNodeFilter(ctx)
	assert.NoError(t, err)

	candidate := &defrag.Candidate{Nodes: []string{"n1"}}
	nodeFilter.filterDeletedCandidateNodes(ctx, candidate)
	assert.Empty(t, candidate.Nodes)
	got, ok := nodeFilter.BlockReasons().Reason("n1")
	assert.True(t, ok, "no reason recorded for n1")
	assert.Equal(t, observability.NodePoolOperationInProgress, got)
}

func TestIsCandidateNodeValid(t *testing.T) {
	allNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			assert.Equal(t, 1, len(nodes))
			return nodes
		},
	}

	noNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			assert.Equal(t, 1, len(nodes))
			return nil
		},
	}

	testUid := "1000"
	testLabelKey1 := "testKey1"
	testLabels := map[string]string{testLabelKey1: "true"}

	// nodePoolOperationChain excludes every node and, like the GKE processors
	// that hold whole node pools back, says why.
	nodePoolOperationChain := scaledown_processors.NewGkeInternalAutoscalingScaleDownNodeProcessor([]nodes.ScaleDownNodeProcessor{
		&droppingProcessorWithReason{reason: observability.NodePoolOperationInProgress},
	})

	testCases := []struct {
		name          string
		processor     nodes.ScaleDownNodeProcessor
		node          *apiv1.Node
		pods          []*apiv1.Pod
		defragEnabled bool
		want          bool
		// wantReason is the reason the rejection should be reported under. It
		// is empty both for valid nodes and for nodes that are already being
		// deleted, since those are progressing rather than blocked.
		wantReason observability.BlockReason
	}{
		{
			name:       "node during deletion",
			processor:  allNodesProcessor,
			node:       buildDuringDeletionNode("n", 1000, 1),
			want:       false,
			wantReason: "",
		},
		{
			name:       "unready node",
			processor:  allNodesProcessor,
			node:       test.BuildTestNode("n", 1000, 1),
			want:       false,
			wantReason: observability.NodeNotReady,
		},
		{
			name:       "upcoming node",
			processor:  allNodesProcessor,
			node:       buildUpcomingNode("n", 1000, 1),
			want:       false,
			wantReason: observability.NodeNotReady,
		},
		{
			name:       "no scale down node",
			processor:  allNodesProcessor,
			node:       buildNoScaleDownNode("n", 1000, 1),
			want:       false,
			wantReason: observability.NodeConsolidationDisabled,
		},
		{
			name:       "cordoned node",
			processor:  allNodesProcessor,
			node:       buildUnschedulableNode("n", 1000, 1),
			want:       false,
			wantReason: observability.Cordoned,
		},
		{
			name:      "node filtered by ScaleDownNodeProcessor",
			processor: noNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			want:      false,
			// The mock processor cannot report per-stage attribution, so the
			// exclusion falls back to the generic reason.
			wantReason: observability.MigrationBlocked,
		},
		{
			// The cordon is the operation's doing, and the pipeline says so.
			name:       "cordoned node excluded by a node pool operation",
			processor:  nodePoolOperationChain,
			node:       buildUnschedulableNode("n", 1000, 1),
			want:       false,
			wantReason: observability.NodePoolOperationInProgress,
		},
		{
			// The pipeline cannot say why it excluded the node, so what the
			// node's own state says stands.
			name:       "cordoned node excluded without attribution",
			processor:  noNodesProcessor,
			node:       buildUnschedulableNode("n", 1000, 1),
			want:       false,
			wantReason: observability.Cordoned,
		},
		{
			name:       "unready node excluded by a node pool operation",
			processor:  nodePoolOperationChain,
			node:       test.BuildTestNode("n", 1000, 1),
			want:       false,
			wantReason: observability.NodePoolOperationInProgress,
		},
		{
			// Several of the node's own blockers apply at once; the most
			// significant one is reported regardless of the order they are
			// checked in.
			name:      "cordoned node with no scale down annotation",
			processor: allNodesProcessor,
			node: func() *apiv1.Node {
				node := buildNoScaleDownNode("n", 1000, 1)
				node.Spec.Unschedulable = true
				return node
			}(),
			want:       false,
			wantReason: observability.Cordoned,
		},
		{
			name:       "valid node",
			processor:  allNodesProcessor,
			node:       buildReadyNode("n", 1000, 1),
			want:       true,
			wantReason: "",
		},
		{
			name:      "kube-system pods with defrag enabled",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				createTestPod("p1", testUid, "kube-system", "n", map[string]string{}, testLabels, time.Now().Add(-2*time.Hour)),
			},
			defragEnabled: true,
			want:          true,
			wantReason:    "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					ListerRegistry: kubernetes.NewListerRegistry(nil, nil, nil, kubernetes.NewTestPodDisruptionBudgetLister(nil), nil, nil, nil, nil, nil),
				},
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
				CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
			}
			assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(tc.node, tc.pods...)))

			deleteOpts := options.NodeDeleteOptions{}
			factory := newDefragNodeFilterFactory(nil, tc.processor, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)

			nodeInfo, err := ctx.ClusterSnapshot.GetNodeInfo(tc.node.Name)
			assert.NoError(t, err)
			got, gotReason := nodeFilter.isCandidateNodeValid(ctx, nodeInfo)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantReason, gotReason)
		})
	}
}

func TestHasBlockingPods(t *testing.T) {
	allNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			assert.Equal(t, 1, len(nodes))
			return nodes
		},
	}

	testCases := []struct {
		name      string
		processor *mockScaleDownNodeProcessor
		node      *apiv1.Node
		pods      []*apiv1.Pod
		pdbs      []*v1.PodDisruptionBudget
		want      bool
		// wantReason distinguishes a transient PDB shortage, which clears on
		// its own, from a pod that needs its owner to intervene.
		wantReason observability.BlockReason
	}{
		{
			name:      "replicated pod",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				test.SetRSPodSpec(test.BuildScheduledTestPod("p", 100, 1, "n"), "rs"),
			},
			want:       false,
			wantReason: "",
		},
		{
			name:      "blocking non-replicated pods",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				test.BuildScheduledTestPod("p", 100, 1, "n"),
			},
			want:       true,
			wantReason: observability.BlockingPods,
		},
		{
			name:      "pdb with remaining disruptions",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n"), "rs"), "label"),
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n"), "rs"), "label"),
			},
			pdbs: []*v1.PodDisruptionBudget{
				buildPdb("label", 1),
			},
			want:       false,
			wantReason: "",
		},
		{
			name:      "pdb without remaining disruptions",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n"), "rs"), "label"),
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n"), "rs"), "label"),
			},
			pdbs: []*v1.PodDisruptionBudget{
				buildPdb("label", 0),
			},
			want:       true,
			wantReason: observability.PodDisruptionBudget,
		},
		{
			name:      "pdb with various remaining disruptions",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n"), "rs"), "label"),
				setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n"), "rs"), "label"),
			},
			pdbs: []*v1.PodDisruptionBudget{
				buildPdb("label", 1),
				buildPdb("label", 0),
			},
			want:       true,
			wantReason: observability.PodDisruptionBudget,
		},
		{
			name:      "on-completion pod",
			processor: allNodesProcessor,
			node:      buildReadyNode("n", 1000, 1),
			pods: []*apiv1.Pod{
				buildOnCompletionPod("p", "n"),
			},
			want:       true,
			wantReason: observability.BlockingPods,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
				CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
			}
			assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(tc.node, tc.pods...)))

			deleteOpts := options.NodeDeleteOptions{}
			factory := newDefragNodeFilterFactory(nil, tc.processor, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)

			pdbTracker := pdb.NewBasicRemainingPdbTracker()
			err = pdbTracker.SetPdbs(tc.pdbs)
			assert.NoError(t, err)

			nodeInfo, err := ctx.ClusterSnapshot.GetNodeInfo(tc.node.Name)
			assert.NoError(t, err)
			got, gotReason := nodeFilter.hasBlockingPods(nodeInfo, ctx, pdbTracker)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantReason, gotReason)
		})
	}
}

func TestFilterNodesViolatingMinSize(t *testing.T) {

	ng_nonexistent := test.BuildTestNode("ng-nonexistent", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 3, 5)
	ng2_nodes := buildNodeGroup(provider, "ng2", 2, 3)
	ng3_nodes := buildNodeGroup(provider, "ng3", 0, 3)
	ng4_nodes := buildNodeGroup(provider, "ng4", 1, 1)

	allNodes := slices.Concat(ng1_nodes, ng2_nodes, ng3_nodes, ng4_nodes)

	testCases := []struct {
		name               string
		candidateInfos     []*candidateInfo
		actuationStatus    fakeActuationStatus
		wantCandidateInfos []*candidateInfo
	}{
		{
			name: "one group cumulative skip ng1_n5",
			// ng1 size: 5, min: 3
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng1_nodes[3].Name, ng1_nodes[4].Name},
					},
				},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng1_nodes[3].Name},
					},
				},
			},
		},
		{
			name: "mixed groups cumulative skip, ng2_n3 and ng1_n5",
			// ng1 size: 5, min: 3 | ng2 size: 3, min: 2
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng2_nodes[1].Name, ng1_nodes[3].Name, ng2_nodes[2].Name, ng1_nodes[4].Name},
					},
				},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng2_nodes[1].Name, ng1_nodes[3].Name},
					},
				},
			},
		},
		{
			name: "nodes are skipped across multiple candidates (cross-candidate pollution is present)",
			// ng1 size: 5, min: 3 | ng2 size: 3, min: 2 | ng3 size: 3, min: 0
			// We expect candidate evaluations to affect subsequent ones in the same loop
			// because f.nodeGroupSize is modified in-place and shared.
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng2_nodes[1].Name, ng1_nodes[3].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng2_nodes[2].Name, ng3_nodes[1].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[4].Name, ng3_nodes[2].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng4_nodes[0].Name},
					},
				},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng2_nodes[1].Name, ng1_nodes[3].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng3_nodes[1].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng3_nodes[2].Name},
					},
				},
				{
					candidate: &defrag.Candidate{IsAtomic: true},
				},
			},
		},
		{
			name: "ng2 has 1 node in deletion, skip ng2_n2",
			// ng1 size: 5, min: 3 | ng2 size: 3, min: 2
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng2_nodes[1].Name, ng1_nodes[3].Name},
					},
				},
			},
			actuationStatus: fakeActuationStatus{
				deletionsCountsByGroup: map[string]int{
					"ng2": 1,
				},
				emptyNodesList: []string{ng2_nodes[0].Name}, // Simulate ng2-0 is being deleted
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng1_nodes[3].Name},
					},
				},
			},
		},
		{
			name: "node group not found",
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng_nonexistent.Name, ng1_nodes[3].Name},
					},
				},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: true,
						Nodes: []string{ng1_nodes[2].Name, ng1_nodes[3].Name},
					},
				},
			},
		},
		{
			name:           "empty list",
			candidateInfos: []*candidateInfo{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&tc.actuationStatus)

			ctx := &ca_context.AutoscalingContext{
				CloudProvider:     provider,
				ClusterSnapshot:   testsnapshot.NewTestSnapshotOrDie(t),
				ScaleDownActuator: scaleDownActuator,
			}

			for _, node := range allNodes {
				node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
				assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
			}

			deleteOpts := options.NodeDeleteOptions{}
			processor := &mockScaleDownNodeProcessor{
				candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
					assert.Equal(t, 12, len(nodes))
					return nodes
				},
			}

			trackerFactory := newTestTrackerFactory(nil)

			factory := newDefragNodeFilterFactory(nil, processor, deleteOpts, rules.Default(deleteOpts), trackerFactory, nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)

			for idx, candidateInfo := range tc.candidateInfos {
				resultNames := nodeFilter.filterNodesViolatingMinSize(ctx, candidateInfo.candidate.Nodes)
				assert.Equal(t, tc.wantCandidateInfos[idx].candidate.Nodes, resultNames, "Result nodes for removal do not match expected list")
			}
		})
	}
}

func TestFilterNodesViolatingTotalMinSize(t *testing.T) {
	// Both MIGs have three nodes. Each can lose two on its own, but the
	// pool can only lose two in total, including any in-flight deletions.
	tests := map[string]struct {
		sizes     map[string]int
		deletions map[string]int
		want      []string
	}{
		"AboveMinimum": {
			sizes: map[string]int{"a": 3, "b": 3},
			want:  []string{"node-a", "node-b"},
		},
		"PreviousRemovalInOtherMIG": {
			sizes: map[string]int{"a": 2, "b": 3},
			want:  []string{"node-a"},
		},
		"DeletionsInOtherMIG": {
			sizes:     map[string]int{"a": 3, "b": 3},
			deletions: map[string]int{"b": 2},
		},
		"UnknownSiblingSize": {
			sizes: map[string]int{"a": 3},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			manager := &gke.GkeManagerMock{}
			provider := &gke.GkeCloudProviderMock{}
			actuator := &mockScaleDownActuator{}
			actuator.On("CheckStatus").Return(&fakeActuationStatus{deletionsCountsByGroup: tc.deletions}).Once()
			ctx := &ca_context.AutoscalingContext{
				CloudProvider:     provider,
				ClusterSnapshot:   testsnapshot.NewTestSnapshotOrDie(t),
				ScaleDownActuator: actuator,
			}
			var migs []*gke.GkeMig
			for _, id := range []string{"a", "b"} {
				mig := gke.NewTestGkeMigBuilder().SetId(id).SetGceRefZone(id).
					SetGkeManager(manager).SetExist(true).SetTotalMinSize(4).SetTotalMaxSize(10).Build()
				migs = append(migs, mig)
				manager.On("GetMigSize", mig).Return(int64(3), nil)
				manager.On("GetNumberOfSurgeNodesInMig", mig).Return(0)
				node := buildReadyNode("node-"+id, 1000, 1000)
				if err := ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node)); err != nil {
					t.Fatalf("AddNodeInfo(%s) failed: %v", node.Name, err)
				}
				provider.On("NodeGroupForNode", node).Return(mig, nil)
			}
			gke.AddMigsToNodePool("pool", migs...)
			manager.On("GetMigsTargetSize", []gce.GceRef{migs[0].GceRef(), migs[1].GceRef()}).Return(int64(6), nil)

			filter := &defragNodeFilter{nodeGroupSize: tc.sizes, reasons: observability.NewRegistry()}
			nodeNames := []string{"node-a", "node-b"}
			got := filter.filterNodesViolatingMinSize(ctx, nodeNames)
			if !slices.Equal(got, tc.want) {
				t.Errorf("filterNodesViolatingMinSize(%v) = %v, want %v", nodeNames, got, tc.want)
			}
		})
	}
}

func TestFilterNodesViolatingMinQuotas(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 0, 3)

	quota := &resourcequotas.FakeQuota{
		Name: "min-2-nodes",
		AppliesToFn: func(node *apiv1.Node) bool {
			return true
		},
		LimitsVal: map[string]int64{
			resourcequotas.ResourceNodes: 2,
		},
	}

	testCases := []struct {
		name      string
		nodes     []string
		wantNodes []string
	}{
		{
			name:      "scale down one node is allowed, second is blocked",
			nodes:     []string{ng1_nodes[0].Name, ng1_nodes[1].Name},
			wantNodes: []string{ng1_nodes[0].Name},
		},
		{
			name:      "scale down all is blocked after first",
			nodes:     []string{ng1_nodes[0].Name, ng1_nodes[1].Name, ng1_nodes[2].Name},
			wantNodes: []string{ng1_nodes[0].Name},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &ca_context.AutoscalingContext{
				CloudProvider:   provider,
				ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
			}

			for _, node := range ng1_nodes {
				node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
				assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
			}

			deleteOpts := options.NodeDeleteOptions{}
			processor := &mockScaleDownNodeProcessor{
				candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
					return nodes
				},
			}

			trackerFactory := newTestTrackerFactory([]resourcequotas.Quota{quota})

			factory := newDefragNodeFilterFactory(nil, processor, deleteOpts, rules.Default(deleteOpts), trackerFactory, nil)
			nodeFilter, err := factory.NewDefragNodeFilter(ctx)
			assert.NoError(t, err)

			resultNames, err := nodeFilter.filterNodesViolatingMinQuotas(ctx, tc.nodes)
			assert.NoError(t, err)
			assert.Equal(t, tc.wantNodes, resultNames)
		})
	}
}

func TestFilterNodesViolatingMinQuotas_MultipleCandidates(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 0, 3)

	quota := &resourcequotas.FakeQuota{
		Name: "min-2-nodes",
		AppliesToFn: func(node *apiv1.Node) bool {
			return true
		},
		LimitsVal: map[string]int64{
			resourcequotas.ResourceNodes: 2,
		},
	}

	ctx := &ca_context.AutoscalingContext{
		CloudProvider:   provider,
		ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
	}

	for _, node := range ng1_nodes {
		node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
		assert.NoError(t, ctx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
	}

	deleteOpts := options.NodeDeleteOptions{}
	processor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			return nodes
		},
	}

	trackerFactory := newTestTrackerFactory([]resourcequotas.Quota{quota})

	factory := newDefragNodeFilterFactory(nil, processor, deleteOpts, rules.Default(deleteOpts), trackerFactory, nil)
	nodeFilter, err := factory.NewDefragNodeFilter(ctx)
	assert.NoError(t, err)

	// Candidate 1: attempts to remove ng1-0. Allowed (since total nodes = 3, min = 2, so 3 - 1 >= 2).
	res1, err := nodeFilter.filterNodesViolatingMinQuotas(ctx, []string{ng1_nodes[0].Name})
	assert.NoError(t, err)
	assert.Equal(t, []string{ng1_nodes[0].Name}, res1)

	// Candidate 2: attempts to remove ng1-1.
	// Since quota was consumed by Candidate 1, remaining nodes is 2, min is 2.
	// Removing ng1-1 would bring it to 1, which violates the quota.
	// So Candidate 2's node should be skipped.
	res2, err := nodeFilter.filterNodesViolatingMinQuotas(ctx, []string{ng1_nodes[1].Name})
	assert.NoError(t, err)
	assert.Empty(t, res2)
}

func createTestPod(name, uid, namespace, nodeName string, annotations, labels map[string]string, creationTimestamp time.Time) *apiv1.Pod {
	isController := true
	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			UID:               types.UID(uid),
			Namespace:         namespace,
			Name:              name,
			Annotations:       annotations,
			CreationTimestamp: metav1.NewTime(creationTimestamp),
			Labels:            labels,
			OwnerReferences:   []metav1.OwnerReference{{UID: types.UID(uid), Kind: "ReplicaSet", Controller: &isController}},
		},
		Spec: apiv1.PodSpec{
			NodeName: nodeName,
			Containers: []apiv1.Container{
				{
					Resources: apiv1.ResourceRequirements{
						Requests: apiv1.ResourceList{},
					},
				},
			},
		},
	}
	return pod
}

func buildReadyNode(name string, cpu, mem int64) *apiv1.Node {
	node := test.BuildTestNode(name, cpu, mem)
	node.Status.Conditions = append(node.Status.Conditions, apiv1.NodeCondition{Type: apiv1.NodeReady})
	return node
}

func buildUpcomingNode(name string, cpu, mem int64) *apiv1.Node {
	node := buildReadyNode(name, cpu, mem)
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[annotations.NodeUpcomingAnnotation] = "true"
	return node
}

func buildDuringDeletionNode(name string, cpu, mem int64) *apiv1.Node {
	node := buildReadyNode(name, cpu, mem)
	node.Spec.Taints = append(node.Spec.Taints, apiv1.Taint{
		Key:    taints.ToBeDeletedTaint,
		Value:  fmt.Sprint(time.Now().Unix()),
		Effect: apiv1.TaintEffectNoSchedule,
	})
	return node
}

func buildUnschedulableNode(name string, cpu, mem int64) *apiv1.Node {
	node := buildReadyNode(name, cpu, mem)
	node.Spec.Unschedulable = true
	return node
}

func buildDeletionTimestampNode(name string, cpu, mem int64) *apiv1.Node {
	node := buildReadyNode(name, cpu, mem)
	now := metav1.Now()
	node.DeletionTimestamp = &now
	return node
}

func buildNoScaleDownNode(name string, cpu, mem int64) *apiv1.Node {
	node := buildReadyNode(name, cpu, mem)
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[eligibility.ScaleDownDisabledKey] = "true"
	return node
}

func buildNodeGroup(provider *testprovider.TestCloudProvider, groupName string, minSize, numNodes int) (nodes []*apiv1.Node) {
	maxSize := 10
	nodes = make([]*apiv1.Node, numNodes)
	provider.AddNodeGroup(groupName, minSize, maxSize, numNodes)
	for i := range numNodes {
		newNode := test.BuildTestNode(fmt.Sprintf("%s-%d", groupName, i), 1000, 1000)
		nodes[i] = newNode
		provider.AddNode(groupName, newNode)
	}
	return nodes
}

func setPodLabel(pod *apiv1.Pod, label string) *apiv1.Pod {
	if pod.Labels == nil {
		pod.Labels = make(map[string]string)
	}
	pod.Labels[label] = "true"
	return pod
}

func buildOnCompletionPod(name, node string) *apiv1.Pod {
	pod := test.BuildScheduledTestPod(name, 100, 1, node)
	pod.Annotations[drain.PodSafeToEvictKey] = drain.PodSafeToEvictOnCompletionValue
	return pod
}

func buildPdb(label string, remaining int32) *v1.PodDisruptionBudget {
	zero := intstr.FromInt32(0)
	return &v1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pdb",
			Namespace: "default",
		},
		Spec: v1.PodDisruptionBudgetSpec{
			MinAvailable: &zero,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					label: "true",
				},
			},
		},
		Status: v1.PodDisruptionBudgetStatus{
			DisruptionsAllowed: remaining,
		},
	}
}

type mockScaleDownNodeProcessor struct {
	candidatesFilter func([]*apiv1.Node) []*apiv1.Node
}

func (p *mockScaleDownNodeProcessor) GetPodDestinationCandidates(*ca_context.AutoscalingContext, []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return nil, nil
}

func (p *mockScaleDownNodeProcessor) GetScaleDownCandidates(ctx context.Context, _ *ca_context.AutoscalingContext, nodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return p.candidatesFilter(nodes), nil
}

func (p *mockScaleDownNodeProcessor) CleanUp() {}

// droppingProcessorWithReason excludes every node it is given and declares the
// reason through scaledown_processors.ExclusionReasonProvider.
type droppingProcessorWithReason struct {
	reason observability.BlockReason
}

func (p *droppingProcessorWithReason) GetPodDestinationCandidates(_ *ca_context.AutoscalingContext, nodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return nodes, nil
}

func (p *droppingProcessorWithReason) GetScaleDownCandidates(context.Context, *ca_context.AutoscalingContext, []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return nil, nil
}

func (p *droppingProcessorWithReason) CleanUp() {}

func (p *droppingProcessorWithReason) ExclusionReason() observability.BlockReason {
	return p.reason
}

type testNodeFilter struct {
	actuator scaledown.Actuator
}

func (f *testNodeFilter) ExcludeFromTracking(node *apiv1.Node) bool {
	if f.actuator == nil || reflect.ValueOf(f.actuator).IsNil() {
		return false
	}
	status := f.actuator.CheckStatus()
	if status == nil || reflect.ValueOf(status).IsNil() {
		return false
	}
	empty, drained := status.DeletionsInProgress()
	for _, name := range empty {
		if name == node.Name {
			return true
		}
	}
	for _, name := range drained {
		if name == node.Name {
			return true
		}
	}
	return false
}

type dummyCustomResourcesProcessor struct{}

func (f *dummyCustomResourcesProcessor) FilterOutNodesWithUnreadyResources(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, allNodes, readyNodes []*apiv1.Node, draSnapshot *drasnapshot.Snapshot, csiSnapshot *csisnapshot.Snapshot) ([]*apiv1.Node, []*apiv1.Node) {
	return allNodes, readyNodes
}

func (f *dummyCustomResourcesProcessor) GetNodeResourceTargets(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node, nodeGroup cloudprovider.NodeGroup) ([]customresources.CustomResourceTarget, errors.AutoscalerError) {
	return nil, nil
}

func (f *dummyCustomResourcesProcessor) CleanUp() {}

func newTestTrackerFactory(quotas []resourcequotas.Quota) *resourcequotas.TrackerFactory {
	return newTestTrackerFactoryWithActuator(quotas, nil)
}

func newTestTrackerFactoryWithActuator(quotas []resourcequotas.Quota, actuator scaledown.Actuator) *resourcequotas.TrackerFactory {
	return resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		CustomResourcesProcessor: &dummyCustomResourcesProcessor{},
		QuotaProvider:            resourcequotas.NewFakeProvider(quotas),
		NodeFilter:               &testNodeFilter{actuator: actuator},
	})
}

// gangDisruptingFakePlugin is a fakePlugin that opted in to disrupting gangs.
type gangDisruptingFakePlugin struct {
	fakePlugin
}

func (gangDisruptingFakePlugin) MayDisruptGangs() bool {
	return true
}

func newGangTestFilter(t *testing.T, autoscalingCtx *ca_context.AutoscalingContext) *defragNodeFilter {
	t.Helper()
	deleteOpts := options.NodeDeleteOptions{}
	keepAll := &mockScaleDownNodeProcessor{candidatesFilter: func(allNodes []*apiv1.Node) []*apiv1.Node { return allNodes }}
	kubeClient := gangtest.NewPodGroupReader(gangtest.NewGangPodGroup("gang", 2))
	factory := newDefragNodeFilterFactory(kubeClient, keepAll, deleteOpts, rules.Default(deleteOpts), newTestTrackerFactory(nil), nil)
	filter, err := factory.NewDefragNodeFilter(autoscalingCtx)
	if err != nil {
		t.Fatalf("factory.NewDefragNodeFilter() unexpected error: %v", err)
	}
	return filter
}

func newGangTestAutoscalingContext(t *testing.T, podGroupsEnabled bool) *ca_context.AutoscalingContext {
	t.Helper()
	autoscalingCtx := &ca_context.AutoscalingContext{
		ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t),
		CloudProvider:   testprovider.NewTestCloudProviderBuilder().Build(),
		AutoscalingOptions: config.AutoscalingOptions{
			PodGroupSupportEnabled: podGroupsEnabled,
		},
	}
	plain := buildReadyNode("plain", 1000, 1)
	withGang := buildReadyNode("with-gang", 1000, 1)
	assert.NoError(t, autoscalingCtx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(plain,
		test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, plain.Name), "rs"))))
	assert.NoError(t, autoscalingCtx.ClusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(withGang,
		test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, withGang.Name), "rs"),
		test.SetRSPodSpec(test.BuildTestPod("p3", 100, 1, test.WithNodeName(withGang.Name), gangtest.InPodGroup("gang")), "rs"))))
	return autoscalingCtx
}

func TestFilterNodesWithGangPods(t *testing.T) {
	for _, tc := range []struct {
		name             string
		plugin           defrag.Plugin
		podGroupsEnabled bool
		want             []string
		wantReason       map[string]observability.BlockReason
	}{
		{
			name:             "plugin that may not disrupt gangs loses the node",
			plugin:           &fakePlugin{},
			podGroupsEnabled: true,
			want:             []string{"plain"},
			wantReason:       map[string]observability.BlockReason{"with-gang": observability.BlockingPods},
		},
		{
			name:             "plugin that may disrupt gangs keeps the node",
			plugin:           &gangDisruptingFakePlugin{},
			podGroupsEnabled: true,
			want:             []string{"plain", "with-gang"},
		},
		{
			name:             "no filtering when pod groups are disabled",
			plugin:           &fakePlugin{},
			podGroupsEnabled: false,
			want:             []string{"plain", "with-gang"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			autoscalingCtx := newGangTestAutoscalingContext(t, tc.podGroupsEnabled)
			filter := newGangTestFilter(t, autoscalingCtx)

			got := filter.filterNodesWithGangPods(t.Context(), autoscalingCtx, tc.plugin, []string{"plain", "with-gang"})
			assert.Equal(t, tc.want, got)
			for node, want := range tc.wantReason {
				reason, ok := filter.BlockReasons().Reason(node)
				assert.True(t, ok, "no reason recorded for %s", node)
				assert.Equal(t, want, reason)
			}
		})
	}
}

func TestFilterInvalidCandidateNodesDropsGangNodesPerPlugin(t *testing.T) {
	autoscalingCtx := newGangTestAutoscalingContext(t, true)
	pdbTracker := pdb.NewBasicRemainingPdbTracker()

	optional := &defrag.Candidate{Plugin: &fakePlugin{}, Nodes: []string{"plain", "with-gang"}}
	newGangTestFilter(t, autoscalingCtx).filterInvalidCandidateNodes(autoscalingCtx, pdbTracker, optional)
	assert.Equal(t, []string{"plain"}, optional.Nodes)

	required := &defrag.Candidate{Plugin: &gangDisruptingFakePlugin{}, Nodes: []string{"plain", "with-gang"}}
	newGangTestFilter(t, autoscalingCtx).filterInvalidCandidateNodes(autoscalingCtx, pdbTracker, required)
	assert.Equal(t, []string{"plain", "with-gang"}, required.Nodes)
}

func TestMayDisruptGangs(t *testing.T) {
	assert.False(t, defrag.MayDisruptGangs(&fakePlugin{}))
	assert.True(t, defrag.MayDisruptGangs(&gangDisruptingFakePlugin{}))
}
