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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	apiv1 "k8s.io/api/core/v1"
	v1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	gke_labels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	crdtest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	listertest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	cc_processors "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/observability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/scaledown"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/fairness"
	. "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	caconfig "sigs.k8s.io/cluster-autoscaler/pkg/config"
	cacontext "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability/rules"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestCleanUpCandidates(t *testing.T) {
	backoffDuration := 12 * time.Minute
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

	alwaysValidPlugin := &fakePlugin{
		backoffDuration: backoffDuration,
	}

	neverValidPlugin := &fakePlugin{
		validFilter: func(nodeName string) bool {
			return false
		},
		backoffDuration: backoffDuration,
	}

	allPlugins := []defrag.Plugin{alwaysValidPlugin, neverValidPlugin}

	timeNow := time.Now()
	overScaleUpTimeout := time.Now().Add(-10 * time.Minute)
	overScaleDownTimeout := time.Now().Add(-5 * time.Minute)

	testCases := []struct {
		name                     string
		pdbs                     []*v1.PodDisruptionBudget
		nodesWithPods            map[*apiv1.Node][]*apiv1.Pod
		candidateInfos           []*candidateInfo
		scaleDownTimes           []*time.Time
		minNodeGroupSize         int
		wantPdbs                 []*v1.PodDisruptionBudget
		wantCandidateInfos       []*candidateInfo
		wantBackoffFilteredNodes map[defrag.Plugin][]string
		wantBackoffedNodes       map[defrag.Plugin][]string
	}{
		{
			name: "no candidates",
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "candidate without nodes is removed",
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "invalid and non-existing nodes removed from candidate",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				test.BuildTestNode("n3", 1000, 1):      {},
				buildUpcomingNode("n4", 1000, 1):       {},
				buildDuringDeletionNode("n5", 1000, 1): {},
				buildReadyNode("n6", 1000, 1): {
					test.BuildScheduledTestPod("p2", 100, 1, "n6"),
				},
				buildReadyNode("m1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6", "m1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3", "n4", "n5", "n6", "m1"},
				neverValidPlugin:  {"n1", "n2", "n3", "n4", "n5", "n6", "m1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove nodes from candidate to avoid going under the min node group size",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
				buildReadyNode("n3", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n2"), "rs"),
				},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1", "n2", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes:   []*time.Time{nil},
			minNodeGroupSize: 2,
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3"},
				neverValidPlugin:  {"n1", "n2", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "candidate removed if all nodes are invalid/non-existing",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				test.BuildTestNode("n3", 1000, 1):      {},
				buildUpcomingNode("n4", 1000, 1):       {},
				buildDuringDeletionNode("n5", 1000, 1): {},
				buildReadyNode("n6", 1000, 1): {
					test.BuildScheduledTestPod("p2", 100, 1, "n6"),
				},
				buildReadyNode("m1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n0", "n3", "n4", "n5", "n6", "m1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n3", "n4", "n5", "n6", "m1"},
				neverValidPlugin:  {"n3", "n4", "n5", "n6", "m1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "keep candidate undergoing scale-down within scale-down timeout",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{&timeNow},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "keep atomic candidate undergoing scale-down when partially deleted",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n3", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3", "n4"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{&timeNow},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n3"},
				neverValidPlugin:  {"n1", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "keep atomic candidate undergoing scale-down when node is unschedulable (ongoing deletion)",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1):         {},
				buildUnschedulableNode("n2", 1000, 1): {},
				buildReadyNode("n3", 1000, 1):         {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{&timeNow},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3"},
				neverValidPlugin:  {"n1", "n2", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove atomic candidate undergoing scale-down if a node was deleted and surviving node violates min group size",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n3", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			minNodeGroupSize: 1,
			scaleDownTimes:   []*time.Time{&timeNow},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n3"},
				neverValidPlugin:  {"n1", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove atomic candidate undergoing scale-down if a node is ongoing deletion and surviving node violates min group size",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1):         {},
				buildUnschedulableNode("n2", 1000, 1): {},
				buildReadyNode("n3", 1000, 1):         {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			minNodeGroupSize: 2,
			scaleDownTimes:   []*time.Time{&timeNow},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3"},
				neverValidPlugin:  {"n1", "n2", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "keep atomic candidate if some nodes are deleted before scale-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n3", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n3"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n3"},
				neverValidPlugin:  {"n1", "n3"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove atomic candidate if it loses nodes due to invalidation before scale-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {
					test.BuildScheduledTestPod("p1", 100, 1, "n2"),
				},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2"},
				neverValidPlugin:  {"n1", "n2"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove atomic candidate if it loses nodes due to min group size violation before scale-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			minNodeGroupSize: 1,
			scaleDownTimes:   []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2"},
				neverValidPlugin:  {"n1", "n2"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove candidate undergoing scale-down over scale-down timeout",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{&overScaleDownTimeout},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove candidate over scale-up timeout",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {},
			},
		},
		{
			name: "keep candidate over scale-up timeout if it is scaled-down within limit",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
			},
			scaleDownTimes: []*time.Time{&timeNow},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove candidate over scale-up timeout if it is scaled-down over limit",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
			},
			scaleDownTimes: []*time.Time{&overScaleDownTimeout},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {},
			},
		},
		{
			name: "remove candidate without scale up options",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					scaleUpNoOptions: true,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {},
			},
		},
		{
			name: "candidate with invalid nodes according to plugin",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: neverValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1"},
				neverValidPlugin:  {"n1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "track remaining PDB across cleaned candidates",
			pdbs: []*v1.PodDisruptionBudget{
				buildPdb("big-pdb", 2),
				buildPdb("small-pdb", 0),
			},
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n1"), "rs"), "big-pdb"),
				},
				buildReadyNode("n2", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"), "small-pdb"),
				},
				buildReadyNode("n3", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p3", 100, 1, "n3"), "rs"), "big-pdb"),
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p4", 100, 1, "n3"), "rs"), "small-pdb"),
				},
				buildReadyNode("n4", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p5", 100, 1, "n4"), "rs"), "big-pdb"),
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p6", 100, 1, "n4"), "rs"), "big-pdb"),
				},
				buildReadyNode("n5", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p7", 100, 1, "n5"), "rs"), "big-pdb"),
				},
				buildReadyNode("n6", 1000, 1): {
					setPodLabel(test.SetRSPodSpec(test.BuildScheduledTestPod("p8", 100, 1, "n6"), "rs"), "big-pdb"),
				},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin}, // Disruptions for big-pdb within limit
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n2"}, Plugin: alwaysValidPlugin}, // Disruptions for small-pdb exceeded
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n3", "n4", "n5"}, Plugin: alwaysValidPlugin}, // n3 exceeds disruptions for small-pdb, n4 and n5 with >0 remaining disruptions for big-pdb
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n6"}, Plugin: alwaysValidPlugin}, // Remaining disruptions for big-pdb exceeded
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{nil, nil, nil, nil},
			wantPdbs: []*v1.PodDisruptionBudget{
				buildPdb("big-pdb", -2),
				buildPdb("small-pdb", 0),
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n4", "n5"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3", "n4", "n5", "n6"},
				neverValidPlugin:  {"n1", "n2", "n3", "n4", "n5", "n6"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "partial candidate nodes are reorganized",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {},
				buildReadyNode("n2", 1000, 1): {},
				buildReadyNode("n3", 1000, 1): {},
				buildReadyNode("n4", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: false,
						Nodes:  []string{"n1", "n2", "n3", "n4"},
						Mode:   defrag.CreateBeforeDelete,
						Plugin: alwaysValidPlugin,
					},
					creationTime: timeNow,
					defragPossibleMap: map[string]time.Time{
						"n2": timeNow,
						"n3": timeNow,
					},
				},
			},
			scaleDownTimes: []*time.Time{nil},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate: &defrag.Candidate{IsAtomic: false,
						Nodes:  []string{"n2", "n3", "n1", "n4"},
						Mode:   defrag.CreateBeforeDelete,
						Plugin: alwaysValidPlugin,
					},
					creationTime: timeNow,
					defragPossibleMap: map[string]time.Time{
						"n2": timeNow,
						"n3": timeNow,
					},
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3", "n4"},
				neverValidPlugin:  {"n1", "n2", "n3", "n4"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {},
				neverValidPlugin:  {},
			},
		},
		{
			name: "everything together",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 1): {
					test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 100, 1, "n1"), "rs"),
				},
				test.BuildTestNode("n2", 1000, 1):      {},
				buildUpcomingNode("n3", 1000, 1):       {},
				buildDuringDeletionNode("n4", 1000, 1): {},
				buildReadyNode("n5", 1000, 1): {
					test.BuildScheduledTestPod("p2", 100, 1, "n9"),
				},
				buildReadyNode("m1", 1000, 1):  {},
				buildReadyNode("n6", 1000, 1):  {},
				buildReadyNode("n7", 1000, 1):  {},
				buildReadyNode("n8", 1000, 1):  {},
				buildReadyNode("n9", 1000, 1):  {},
				buildReadyNode("n10", 1000, 1): {},
				buildReadyNode("n11", 1000, 1): {},
				buildReadyNode("n12", 1000, 1): {},
			},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n0", "n1", "n2", "n3", "n4", "n5", "m1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n0", "n2", "n3", "n4", "n5", "m1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n6"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n7"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n8"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n9"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n10"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n11"}, Plugin: alwaysValidPlugin},
					scaleUpNoOptions: true,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n12"}, Plugin: neverValidPlugin},
					creationTime: timeNow,
				},
			},
			scaleDownTimes: []*time.Time{
				nil,
				nil,
				nil,
				&timeNow,
				&overScaleDownTimeout,
				nil,
				&timeNow,
				&overScaleDownTimeout,
				nil,
				nil,
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: false, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n6"}, Plugin: alwaysValidPlugin},
					creationTime: timeNow,
				},
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n9"}, Plugin: alwaysValidPlugin},
					creationTime: overScaleUpTimeout,
				},
			},
			wantBackoffFilteredNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n1", "n2", "n3", "n4", "n5", "n6", "n9", "n12", "m1"},
				neverValidPlugin:  {"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9", "n10", "n11", "n12", "m1"},
			},
			wantBackoffedNodes: map[defrag.Plugin][]string{
				alwaysValidPlugin: {"n7", "n8", "n10", "n11"},
				neverValidPlugin:  {},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", tc.minNodeGroupSize, 1000, len(tc.nodesWithPods))

			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			var nodes []string
			for node, pods := range tc.nodesWithPods {
				provider.AddNode("ng1", node)
				nodes = append(nodes, node.Name)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			pdbTracker := pdb.NewBasicRemainingPdbTracker()
			assert.NoError(t, pdbTracker.SetPdbs(tc.pdbs))

			config := Config{ScaleUpTimeout: 10 * time.Minute, ScaleDownTimeout: 5 * time.Minute}
			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor:  onlyNXNodesProcessor,
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Config:                  config,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})

			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})

			processor.candidateInfos = tc.candidateInfos
			processor.ctx = &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				RemainingPdbTracker: pdbTracker,
				CloudProvider:       provider,
				ScaleDownActuator:   scaleDownActuator,
			}
			nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
			assert.NoError(t, err)

			for idx := range tc.candidateInfos {
				if tc.scaleDownTimes[idx] != nil {
					for _, nodeName := range tc.candidateInfos[idx].candidate.Nodes {
						processor.actuator.scaledDownNodes[nodeName] = *tc.scaleDownTimes[idx]
					}
				}
			}

			assert.NoError(t, processor.cleanUpCandidates(nodeFilter))
			assert.ElementsMatch(t, tc.wantPdbs, processor.pdbTracker.GetPdbs())
			assert.Equal(t, tc.wantCandidateInfos, processor.candidateInfos)
			for _, plugin := range allPlugins {
				availableNodes, backedOffNodes := processor.backoff.splitNodesBasedOnBackoff(plugin, nodes)
				assert.ElementsMatch(t, tc.wantBackoffFilteredNodes[plugin], availableNodes)
				assert.ElementsMatch(t, tc.wantBackoffedNodes[plugin], backedOffNodes)
			}
		})
	}
}

func TestCleanUpCandidatesMaxDisruptionPreservesPendingCandidate(t *testing.T) {
	alwaysValidPlugin := &fakePlugin{
		backoffDuration: 12 * time.Minute,
	}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 0, 3)

	crd1 := crdtest.NewTestCrd(
		crdtest.WithName("test-crd1"),
		crdtest.WithLabel(ccc.CrdType),
		crdtest.WithMaxNodeDisruption(ptrInt32(2)),
	)
	testLister := listertest.NewMockCrdListerWithLabel([]crdtest.CRD{crd1}, ccc.CrdType)
	customLister := &testMaxDisruptionLister{
		Lister:  testLister,
		crdName: "test-crd1",
		crd:     crd1,
	}

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	for _, node := range ng1_nodes {
		test.SetNodeReadyState(node, true, time.Now())
		node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
		node.Labels = map[string]string{ccc.CrdType: "test-crd1"}
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
	}

	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Config:                  Config{ScaleUpTimeout: 10 * time.Minute, ScaleDownTimeout: 5 * time.Minute},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
		CcLister:                customLister,
	})

	// Actuator has 1 deletion in progress for ng1, so disruption budget remaining is 2 - 1 = 1
	scaleDownActuator := &mockScaleDownActuator{}
	scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{
		deletionsCountsByGroup: map[string]int{"ng1": 1},
	})

	candidate := &defrag.Candidate{
		Nodes:  []string{ng1_nodes[0].Name},
		Plugin: alwaysValidPlugin,
		Mode:   defrag.CreateBeforeDelete,
	}
	processor.candidateInfos = []*candidateInfo{
		{
			candidate:    candidate,
			creationTime: time.Now(),
		},
	}
	processor.ctx = &cacontext.AutoscalingContext{
		ClusterSnapshot:     snapshot,
		RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
		CloudProvider:       provider,
		ScaleDownActuator:   scaleDownActuator,
	}

	nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
	assert.NoError(t, err)

	// Disruption tracker initially has 1 budget left
	budget, exists := nodeFilter.disruptionTracker.Budget("test-crd1")
	assert.True(t, exists)
	assert.Equal(t, 1, budget)

	// cleanUpCandidates should preserve the pending candidate (!isScaledDown)
	// and reserve its budget without modifying candidate.Nodes or backing off
	assert.NoError(t, processor.cleanUpCandidates(nodeFilter))

	assert.Len(t, processor.candidateInfos, 1)
	assert.Equal(t, []string{ng1_nodes[0].Name}, processor.candidateInfos[0].candidate.Nodes)
	// Budget is reserved (decremented from 1 to 0)
	budget, exists = nodeFilter.disruptionTracker.Budget("test-crd1")
	assert.True(t, exists)
	assert.Equal(t, 0, budget)

	// Backoff was NOT applied
	availableNodes, backedOffNodes := processor.backoff.splitNodesBasedOnBackoff(alwaysValidPlugin, []string{ng1_nodes[0].Name})
	assert.Equal(t, []string{ng1_nodes[0].Name}, availableNodes)
	assert.Empty(t, backedOffNodes)
}

func TestCleanUpCandidatesMaxDisruptionNoLeakOnCandidateRemoval(t *testing.T) {
	alwaysValidPlugin := &fakePlugin{
		backoffDuration: 12 * time.Minute,
	}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 0, 3)

	crd1 := crdtest.NewTestCrd(
		crdtest.WithName("test-crd1"),
		crdtest.WithLabel(ccc.CrdType),
		crdtest.WithMaxNodeDisruption(ptrInt32(2)),
	)
	testLister := listertest.NewMockCrdListerWithLabel([]crdtest.CRD{crd1}, ccc.CrdType)
	customLister := &testMaxDisruptionLister{
		Lister:  testLister,
		crdName: "test-crd1",
		crd:     crd1,
	}

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	for _, node := range ng1_nodes {
		test.SetNodeReadyState(node, true, time.Now())
		node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
		node.Labels = map[string]string{ccc.CrdType: "test-crd1"}
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
	}

	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Config:                  Config{ScaleUpTimeout: 10 * time.Minute, ScaleDownTimeout: 5 * time.Minute},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
		CcLister:                customLister,
	})

	scaleDownActuator := &mockScaleDownActuator{}
	scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})

	// Candidate timed out on scale up, so shouldRemoveCandidate will remove it
	candidate := &defrag.Candidate{
		Nodes:  []string{ng1_nodes[0].Name},
		Plugin: alwaysValidPlugin,
		Mode:   defrag.CreateBeforeDelete,
	}
	processor.candidateInfos = []*candidateInfo{
		{
			candidate:    candidate,
			creationTime: time.Now().Add(-20 * time.Minute), // exceeded ScaleUpTimeout
		},
	}
	processor.ctx = &cacontext.AutoscalingContext{
		ClusterSnapshot:     snapshot,
		RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
		CloudProvider:       provider,
		ScaleDownActuator:   scaleDownActuator,
	}

	nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
	assert.NoError(t, err)

	budget, exists := nodeFilter.disruptionTracker.Budget("test-crd1")
	assert.True(t, exists)
	assert.Equal(t, 2, budget)

	// Candidate is removed, budget must NOT be leaked/consumed
	assert.NoError(t, processor.cleanUpCandidates(nodeFilter))

	assert.Empty(t, processor.candidateInfos)
	// Disruption budget remains 2 (not leaked!)
	budget, exists = nodeFilter.disruptionTracker.Budget("test-crd1")
	assert.True(t, exists)
	assert.Equal(t, 2, budget)
}

func TestCleanUpCandidatesAtomicCandidateDroppedIfNodeStripped(t *testing.T) {
	alwaysValidPlugin := &fakePlugin{
		backoffDuration: 12 * time.Minute,
	}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	// ng1 has size 2 and MinSize 2, so scaling down any node will violate min size!
	provider.AddNodeGroup("ng1", 2, 1000, 2)
	node1 := test.BuildTestNode("n1", 1000, 10)
	node2 := test.BuildTestNode("n2", 1000, 10)
	test.SetNodeReadyState(node1, true, time.Now())
	test.SetNodeReadyState(node2, true, time.Now())
	provider.AddNode("ng1", node1)
	provider.AddNode("ng1", node2)

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node1)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node2)))

	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Config:                  Config{ScaleUpTimeout: 10 * time.Minute, ScaleDownTimeout: 5 * time.Minute},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
	})

	scaleDownActuator := &mockScaleDownActuator{}
	scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})

	candidate := &defrag.Candidate{
		Nodes:    []string{"n1", "n2"},
		Plugin:   alwaysValidPlugin,
		Mode:     defrag.CreateBeforeDelete,
		IsAtomic: true,
	}
	processor.candidateInfos = []*candidateInfo{
		{
			candidate:    candidate,
			creationTime: time.Now(),
		},
	}
	processor.ctx = &cacontext.AutoscalingContext{
		ClusterSnapshot:     snapshot,
		RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
		CloudProvider:       provider,
		ScaleDownActuator:   scaleDownActuator,
	}

	nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
	assert.NoError(t, err)

	// Since minSize is reached, filterNodesViolatingMinSize strips nodes,
	// and because IsAtomic is true, the candidate should be invalidated and removed
	assert.NoError(t, processor.cleanUpCandidates(nodeFilter))
	assert.Empty(t, processor.candidateInfos)
}

func TestShouldRemoveCandidate(t *testing.T) {
	alwaysValidPlugin := &mockPlugin{}
	alwaysValidPlugin.On("IsCandidateValid", mock.Anything, mock.Anything).Return(true)
	alwaysValidPlugin.On("Type").Return(defrag.StandardPluginType)

	neverValidPlugin := &mockPlugin{}
	neverValidPlugin.On("IsCandidateValid", mock.Anything, mock.Anything).Return(false)
	neverValidPlugin.On("Type").Return(defrag.StandardPluginType)

	resizesOnlyPlugin := &mockPlugin{}
	resizesOnlyPlugin.On("IsCandidateValid", mock.Anything, mock.Anything).Return(true)
	resizesOnlyPlugin.On("Type").Return(defrag.ResizesOnlyPluginType)

	timeNow := time.Now()
	overScaleUpTimeout := time.Now().Add(-10 * time.Minute)
	overScaleDownTimeout := time.Now().Add(-5 * time.Minute)

	testCases := []struct {
		name             string
		candidateInfo    *candidateInfo
		scaleDownTime    *time.Time
		wantShouldRemove bool
		wantReason       removeCandidateReason
	}{
		{
			name: "candidate with some nodes is not removed",
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime: timeNow,
			},
			wantShouldRemove: false,
		},
		{
			name: "candidate without nodes is removed",
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{}, Plugin: alwaysValidPlugin},
				creationTime: timeNow,
			},
			wantShouldRemove: true,
			wantReason:       noValidNodes,
		},
		{
			name: "candidate over scale up timeout is removed",
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime: overScaleUpTimeout,
			},
			wantShouldRemove: true,
			wantReason:       scaleUpTimeoutExceeded,
		},
		{
			name: "candidate without scale up options is removed",
			candidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantShouldRemove: true,
			wantReason:       noScaleUpOptions,
		},
		{
			name: "candidate without scale up options is not removed if it is waiting for upcoming nodes",
			candidateInfo: &candidateInfo{
				candidate:         &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime:      timeNow,
				scaleUpNoOptions:  true,
				waitingForScaleUp: true,
			},
			wantShouldRemove: false,
		},
		{
			name: "candidate for resizes without scale up options not removed",
			candidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: resizesOnlyPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantShouldRemove: false,
		},
		{
			name: "no scale up options, waiting for scale down delay, not removed",
			candidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			wantShouldRemove: false,
		},
		{
			name: "no scale up options, node with scale down delay no longer in the candidate, removed",
			candidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
				defragPossibleMap: map[string]time.Time{
					"n3": timeNow,
				},
			},
			wantShouldRemove: true,
			wantReason:       noScaleUpOptions,
		},
		{
			name: "scaled down candidate with some nodes is not removed",
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime: timeNow,
			},
			scaleDownTime:    &timeNow,
			wantShouldRemove: false,
		},
		{
			name: "candidate over scale down timeout is removed",
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1", "n2"}, Plugin: alwaysValidPlugin},
				creationTime: timeNow,
			},
			scaleDownTime:    &overScaleDownTimeout,
			wantShouldRemove: true,
			wantReason:       scaleDownTimeoutExceeded,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{ScaleUpTimeout: 10 * time.Minute, ScaleDownTimeout: 5 * time.Minute}
			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Config:                  config,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			if tc.scaleDownTime != nil {
				for _, nodeName := range tc.candidateInfo.candidate.Nodes {
					processor.actuator.scaledDownNodes[nodeName] = *tc.scaleDownTime
				}
			}

			shouldRemove, reason := processor.shouldRemoveCandidate(tc.candidateInfo)
			assert.Equal(t, tc.wantShouldRemove, shouldRemove)
			assert.Equal(t, tc.wantReason, reason)
		})
	}
}

func TestProcessCandidates(t *testing.T) {
	timeNow := time.Now()

	allNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			return nodes
		},
	}

	pod1 := test.SetRSPodSpec(test.BuildTestPod("p1", 400, 1), "rs")
	pod2 := test.SetRSPodSpec(test.BuildTestPod("p2", 500, 1), "rs")
	pod3 := test.SetRSPodSpec(test.BuildTestPod("p3", 600, 1), "rs")

	pdbPod1 := setPodLabel(test.SetRSPodSpec(test.BuildTestPod("p1-pdb", 400, 1), "rs"), "pdb")
	pdbPod2 := setPodLabel(test.SetRSPodSpec(test.BuildTestPod("p2-pdb", 500, 1), "rs"), "pdb")
	pdbPod3 := setPodLabel(test.SetRSPodSpec(test.BuildTestPod("p3-pdb", 600, 1), "rs"), "pdb")

	specialPlugin := mockPluginBuilder{
		targetNodeName: "special",
		mode:           defrag.CreateBeforeDelete,
		isAtomic:       true,
	}.build()
	otherPlugin := mockPluginBuilder{
		targetNodeName: "other",
		mode:           defrag.CreateBeforeDelete,
		isAtomic:       true,
	}.build()
	deletePlugin := mockPluginBuilder{
		targetNodeName: "delete",
		mode:           defrag.DeleteBeforeCreate,
		isAtomic:       true,
	}.build()

	testCases := []struct {
		name           string
		pdbs           []*v1.PodDisruptionBudget
		nodesWithPods  map[*apiv1.Node][]*apiv1.Pod
		plugins        []defrag.Plugin
		candidateInfos []*candidateInfo

		wantStartDeletionCallsNodes  [][]*apiv1.Node
		wantStartDeletionCallsErrors []error

		wantPdbs                []*v1.PodDisruptionBudget
		wantNodesWithPods       map[*apiv1.Node][]*apiv1.Pod
		wantCandidateInfos      []*candidateInfo
		wantPickedCandidateInfo *candidateInfo
		wantCandidatePods       []*apiv1.Pod
		wantErr                 bool
	}{
		{
			name:    "no candidates, no new candidates",
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
		},
		{
			name: "no candidates, single new candidate with unschedulable pods",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2},
		},
		{
			name: "no candidates, single new candidate with pods partially schedulable on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10):     {pod1, pod2},
				buildUpcomingNode("upcoming", 400, 10): {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10):     {pod1, pod2},
				buildUpcomingNode("upcoming", 400, 10): {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "no candidates, single new candidate with pods fully schedulable on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10):     {pod1, pod2},
				buildUpcomingNode("upcoming", 900, 10): {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10):     {pod1, pod2},
				buildUpcomingNode("upcoming", 900, 10): {pod1, pod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime: timeNow,
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "no candidates, single new candidate with pods partially schedulable on existing",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("ready", 400, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("ready", 400, 10):   {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "no candidates, single new candidate with pods fully schedulable on existing",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("ready", 900, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{
					buildReadyNode("special", 900, 10),
				},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("ready", 900, 10):   {pod1, pod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "no candidates, single potential candidate without enough remaining PDB",
			pdbs: []*v1.PodDisruptionBudget{buildPdb("pdb", 0)},
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pdbPod1, pdbPod2},
				buildReadyNode("ready", 900, 10):   {},
			},
			plugins:  []defrag.Plugin{specialPlugin, otherPlugin},
			wantPdbs: []*v1.PodDisruptionBudget{buildPdb("pdb", 0)},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pdbPod1, pdbPod2},
				buildReadyNode("ready", 900, 10):   {},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "no candidates, multiple potential candidates, but the first one is not fully reschedulable",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 400, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 400, 10):   {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "no candidates, multiple potential candidates, only first is fully reschedulable",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 900, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 900, 10):   {pod1, pod2},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{
					buildReadyNode("special", 900, 10),
				},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "no candidates, multiple potential candidates, both are fully reschedulable",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 1500, 10):  {},
			},
			plugins:                      []defrag.Plugin{specialPlugin, otherPlugin},
			wantStartDeletionCallsErrors: []error{nil, nil},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{
					buildReadyNode("special", 900, 10),
				},
				{
					buildReadyNode("other", 600, 10),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 1500, 10):  {pod1, pod2, pod3},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "no candidates, multiple potential candidates, only one within remaining pdb",
			pdbs: []*v1.PodDisruptionBudget{buildPdb("pdb", 1)},
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pdbPod1, pdbPod2},
				buildReadyNode("other", 600, 10):   {pdbPod3},
				buildReadyNode("ready", 1500, 10):  {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{
					buildReadyNode("special", 900, 10),
				},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantPdbs:                     []*v1.PodDisruptionBudget{buildPdb("pdb", -1)},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 900, 10): {pdbPod1, pdbPod2},
				buildReadyNode("other", 600, 10):   {pdbPod3},
				buildReadyNode("ready", 1500, 10):  {pdbPod1, pdbPod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "single non-reschedulable candidate, no new candidates",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 200, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}},
					creationTime: timeNow.Add(-10 * time.Minute),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 200, 10):   {},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}},
					creationTime:     timeNow.Add(-10 * time.Minute),
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}},
				creationTime:     timeNow.Add(-10 * time.Minute),
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod1},
		},
		{
			name: "single reschedulable candidate, single new non-reschedulable candidate",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 400, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("old", 400, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 400, 10):   {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "single reschedulable candidate, two new reschedulable & non-reschedulable candidates",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 900, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("old", 400, 10)},
				{buildReadyNode("special", 500, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil, nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 900, 10):   {pod1, pod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "single reschedulable candidate, two new reschedulable candidates",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 1500, 10):  {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("old", 400, 10)},
				{buildReadyNode("special", 500, 10)},
				{buildReadyNode("other", 600, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil, nil, nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("old", 400, 10):     {pod1},
				buildReadyNode("special", 500, 10): {pod2},
				buildReadyNode("other", 600, 10):   {pod3},
				buildReadyNode("ready", 1500, 10):  {pod1, pod2, pod3},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"old"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "first candidate schedulable on existing, second on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 400, 10):     {pod1},
				buildReadyNode("other", 500, 10):       {pod2},
				buildReadyNode("ready", 400, 10):       {},
				buildUpcomingNode("upcoming", 500, 10): {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-20 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("special", 400, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 400, 10):     {pod1},
				buildReadyNode("other", 500, 10):       {pod2},
				buildReadyNode("ready", 400, 10):       {pod1},
				buildUpcomingNode("upcoming", 500, 10): {pod2},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-20 * time.Minute),
					defragPossible:     false,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
		{
			name: "first candidate schedulable on the second",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 400, 10):     {pod1},
				buildReadyNode("other", 900, 10):       {pod2},
				buildUpcomingNode("upcoming", 400, 10): {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("special", 400, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 400, 10):     {pod1},
				buildReadyNode("other", 900, 10):       {pod1, pod2},
				buildUpcomingNode("upcoming", 400, 10): {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"special"}, Plugin: specialPlugin},
					creationTime:       timeNow,
					defragPossible:     true,
					defragPossibleTime: timeNow,
				},
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"other"}, Plugin: otherPlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "candidate is delete before create",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("delete", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):  {pod3},
				buildReadyNode("ready", 400, 10):  {},
			},
			plugins: []defrag.Plugin{deletePlugin, otherPlugin},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("delete", 900, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("delete", 900, 10): {pod1, pod2},
				buildReadyNode("other", 600, 10):  {pod3},
				buildReadyNode("ready", 400, 10):  {pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"delete"}, Mode: defrag.DeleteBeforeCreate, Plugin: deletePlugin},
					creationTime:     timeNow,
					scaleUpNoOptions: true,
				},
			},
			wantPickedCandidateInfo: &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Nodes: []string{"delete"}, Mode: defrag.DeleteBeforeCreate, Plugin: deletePlugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			},
			wantCandidatePods: []*apiv1.Pod{pod2},
		},
		{
			name: "candidate limit reached, no new candidates",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 400, 10):      {pod1},
				buildReadyNode("n2", 400, 10):      {pod1},
				buildReadyNode("n3", 400, 10):      {pod1},
				buildReadyNode("special", 400, 10): {pod1},
				buildReadyNode("big", 10000, 10):   {},
			},
			plugins: []defrag.Plugin{specialPlugin, otherPlugin},
			candidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n2"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-20 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n3"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-30 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantStartDeletionCallsNodes: [][]*apiv1.Node{
				{buildReadyNode("n1", 400, 10)},
				{buildReadyNode("n2", 400, 10)},
				{buildReadyNode("n3", 400, 10)},
			},
			wantStartDeletionCallsErrors: []error{nil, nil, nil},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 400, 10):      {pod1},
				buildReadyNode("n2", 400, 10):      {pod1},
				buildReadyNode("n3", 400, 10):      {pod1},
				buildReadyNode("special", 400, 10): {pod1},
				buildReadyNode("big", 10000, 10):   {pod1, pod1, pod1},
			},
			wantCandidateInfos: []*candidateInfo{
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-10 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n2"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-20 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
				{
					candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n3"}, Plugin: otherPlugin},
					creationTime:       timeNow.Add(-30 * time.Minute),
					defragPossible:     true,
					defragPossibleTime: timeNow.Add(-2 * time.Minute),
				},
			},
			wantPickedCandidateInfo: nil,
			wantCandidatePods:       nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 1000, len(tc.nodesWithPods))

			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			client := fake.NewClientset()
			for node, pods := range tc.nodesWithPods {
				provider.AddNode("ng1", node)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
				_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
				assert.NoError(t, err)
			}

			fakeClock := &FakePassiveClock{}
			fakeClock.SetTime(timeNow)

			defragTaints := []apiv1.Taint{
				{
					Key:    defrag.HardTaint,
					Value:  fmt.Sprint(fakeClock.Now().Unix()),
					Effect: apiv1.TaintEffectNoSchedule,
				},
				{
					Key:    defrag.SoftTaint,
					Value:  fmt.Sprint(fakeClock.Now().Unix()),
					Effect: apiv1.TaintEffectPreferNoSchedule,
				},
			}
			for _, info := range tc.candidateInfos {
				for _, nodeName := range info.candidate.Nodes {
					nodeInfo, err := snapshot.GetNodeInfo(nodeName)
					assert.NoError(t, err)
					node := nodeInfo.Node()
					node.Spec.Taints = append(node.Spec.Taints, defragTaints...)
				}
			}

			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			for i := range tc.wantStartDeletionCallsErrors {
				for _, n := range tc.wantStartDeletionCallsNodes[i] {
					n.Spec.Taints = append(n.Spec.Taints, defragTaints...)
				}
				scaleDownActuator.On("StartDeletion", []*apiv1.Node(nil), mock.MatchedBy(func(nodes []*apiv1.Node) bool {
					for j, node := range nodes {
						if node.Name != tc.wantStartDeletionCallsNodes[i][j].Name {
							return false
						}
					}
					return true
				})).Return(status.ScaleDownNoNodeDeleted, []*status.ScaleDownNode{}, tc.wantStartDeletionCallsErrors[i]).Once()
			}

			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor:  allNodesProcessor,
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Plugins:                 tc.plugins,
				Config:                  Config{CandidateLimit: 3},
				Clock:                   fakeClock,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			processor.candidateInfos = tc.candidateInfos
			processor.ctx = &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				CloudProvider:       provider,
				ScaleDownActuator:   scaleDownActuator,
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
				AutoscalingKubeClients: cacontext.AutoscalingKubeClients{
					ClientSet: client,
				},
			}
			nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
			assert.NoError(t, err)

			assert.NoError(t, processor.ctx.RemainingPdbTracker.SetPdbs(tc.pdbs))
			assert.NoError(t, processor.pdbTracker.SetPdbs(tc.pdbs))

			pods, err := processor.processCandidates(t.Context(), nodeFilter)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.ElementsMatch(t, tc.wantCandidatePods, pods)
				assert.NoError(t, err)
			}
			assert.Equal(t, tc.wantPdbs, processor.pdbTracker.GetPdbs())
			assert.Equal(t, tc.wantCandidateInfos, processor.candidateInfos)
			assert.Equal(t, tc.wantPickedCandidateInfo, processor.pickedCandidateInfo)

			candidateNodes := make(map[string]bool)
			for _, info := range processor.candidateInfos {
				for _, nodeName := range info.candidate.Nodes {
					candidateNodes[nodeName] = true
				}
			}

			scaleDownActuator.AssertNumberOfCalls(t, "StartDeletion", len(tc.wantStartDeletionCallsNodes))
			for node, wantPods := range tc.wantNodesWithPods {
				if _, ok := candidateNodes[node.Name]; ok {
					node.Spec.Taints = append(node.Spec.Taints, defragTaints...)
				}
				nodeInfo, err := snapshot.GetNodeInfo(node.Name)
				assert.NoError(t, err)
				diff := cmp.Diff(node, nodeInfo.Node(),
					cmp.FilterPath(func(path cmp.Path) bool {
						return path.String() == "ObjectMeta.Labels"
					}, cmpopts.EquateEmpty()),
					cmpopts.IgnoreTypes(metav1.TypeMeta{}),                     // Ignore Kind and APIVersion
					cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ManagedFields"), // Ignore server-set ManagedFields
				)
				if diff != "" {
					t.Errorf("nodes diff (-want +got):\n%s", diff)
				}
				var pods []*apiv1.Pod
				for _, podInfo := range nodeInfo.Pods() {
					pods = append(pods, podInfo.Pod)
				}
				assert.ElementsMatch(t, wantPods, pods)
			}
		})
	}
}

const testCC = "my-ccc"

// withComputeClass returns node with the ComputeClass label set to cc and, for
// a defrag candidate, the defrag taint.
func withComputeClass(node *apiv1.Node, cc string, defragCandidate bool) *apiv1.Node {
	node.Labels[gke_labels.ComputeClassLabel] = cc
	if defragCandidate {
		node.Spec.Taints = append(node.Spec.Taints, apiv1.Taint{Key: defrag.HardTaint, Effect: apiv1.TaintEffectNoSchedule})
	}
	return node
}

func TestProcessCandidate(t *testing.T) {
	timeNow := time.Now()

	pod1 := test.SetRSPodSpec(test.BuildTestPod("p1", 400, 1), "rs1")
	pod2 := test.SetRSPodSpec(test.BuildTestPod("p2", 500, 1), "rs2")
	pod3 := test.SetRSPodSpec(test.BuildTestPod("p3", 600, 1), "rs3")
	pod4 := test.SetRSPodSpec(test.BuildTestPod("p4", 500, 1), "rs3")
	pod5 := test.SetRSPodSpec(test.BuildTestPod("p5", 500, 1), "rs3")

	testCases := []struct {
		name              string
		nodesWithPods     map[*apiv1.Node][]*apiv1.Pod
		allCandidateNodes []string
		isScaledDown      bool
		// scaledDownNodes marks only the given candidate nodes as already
		// started, unlike isScaledDown which marks all of them.
		scaledDownNodes []string
		candidateInfo   *candidateInfo

		wantStartDeletionCall       bool
		wantStartDeletionEmptyNodes []*apiv1.Node
		wantStartDeletionDrainNodes []*apiv1.Node
		wantStartDeletionError      error

		wantCandidatePods []*apiv1.Pod
		wantCandidateInfo *candidateInfo
		wantNodesWithPods map[*apiv1.Node][]*apiv1.Pod
		// wantNodesAbsent lists nodes that must no longer be in the snapshot.
		wantNodesAbsent []string
		wantErr         bool
		// minCapacityCrds, if set, enforces the ComputeClass min capacity with
		// the real ComputeClassMinCapacityProcessor and these ComputeClasses.
		minCapacityCrds []crdtest.CRD
	}{
		{
			name: "candidate with non-reschedulable pods",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate with all pods reschedulable on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):    {pod1, pod2, pod3},
				buildUpcomingNode("n2", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):    {pod1, pod2, pod3},
				buildUpcomingNode("n2", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate with some pods reschedulable on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):   {pod1, pod2, pod3},
				buildUpcomingNode("n2", 400, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):   {pod1, pod2, pod3},
				buildUpcomingNode("n2", 400, 10): {pod1},
			},
		},
		{
			name: "candidate with all pods reschedulable on ready just now",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate with all pods reschedulable on ready for some time",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1500, 10),
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "create-before-delete candidate blocked by ComputeClass min capacity",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true):  {pod1, pod2, pod3},
				withComputeClass(buildReadyNode("n2", 1500, 10), testCC, false): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			minCapacityCrds:   []crdtest.CRD{crdtest.NewTestCrd(crdtest.WithName(testCC), crdtest.WithTargetNodeCount(ptr.To(2)))},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true):  {pod1, pod2, pod3},
				withComputeClass(buildReadyNode("n2", 1500, 10), testCC, false): {pod1, pod2, pod3},
			},
		},
		{
			name: "create-before-delete candidate scaled down when ComputeClass keeps its min capacity",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true):  {pod1, pod2, pod3},
				withComputeClass(buildReadyNode("n2", 1500, 10), testCC, false): nil,
				withComputeClass(buildReadyNode("n3", 1500, 10), testCC, false): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			minCapacityCrds:       []crdtest.CRD{crdtest.NewTestCrd(crdtest.WithName(testCC), crdtest.WithTargetNodeCount(ptr.To(2)))},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true),
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Mode: defrag.CreateBeforeDelete, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true): {pod1, pod2, pod3},
			},
		},
		{
			name: "delete-before-create candidate not blocked by ComputeClass min capacity",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true): {pod1, pod2, pod3},
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Mode: defrag.DeleteBeforeCreate, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			minCapacityCrds:       []crdtest.CRD{crdtest.NewTestCrd(crdtest.WithName(testCC), crdtest.WithTargetNodeCount(ptr.To(1)))},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true),
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Mode: defrag.DeleteBeforeCreate, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1500, 10), testCC, true): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate with no longer reschedulable pods",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate with some pods reschedulable on ready",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 400, 10):  nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 400, 10):  {pod1},
			},
		},
		{
			name: "candidate with some pods reschedulable on ready, some on upcoming",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):    {pod1, pod2, pod3},
				buildReadyNode("n2", 400, 10):     nil,
				buildUpcomingNode("n3", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10):    {pod1, pod2, pod3},
				buildReadyNode("n2", 400, 10):     {pod1},
				buildUpcomingNode("n3", 1500, 10): {pod2, pod3},
			},
		},
		{
			name: "candidate with non-reschedulable pods, but it is delete-before-create",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Mode: defrag.DeleteBeforeCreate},
				creationTime: timeNow,
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1500, 10),
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2, pod3},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}, Mode: defrag.DeleteBeforeCreate},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "candidate already initiated scaled-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			isScaledDown:      true,
			candidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantCandidatePods: []*apiv1.Pod{},
			wantCandidateInfo: &candidateInfo{
				candidate:    &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime: timeNow,
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): {pod1, pod2, pod3},
			},
		},
		{
			name: "error during node scale-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): nil,
			},
			allCandidateNodes: []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1500, 10),
			},
			wantStartDeletionError: caerrors.NewAutoscalerError("type", "msg"),
			wantCandidateInfo: &candidateInfo{
				candidate:          &defrag.Candidate{IsAtomic: true, Nodes: []string{"n1"}},
				creationTime:       timeNow,
				defragPossible:     true,
				defragPossibleTime: timeNow.Add(-1 * time.Minute),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1500, 10): {pod1, pod2, pod3},
				buildReadyNode("n2", 1500, 10): {pod1, pod2, pod3},
			},
			wantErr: true,
		},
		{
			name: "partial defrag, some nodes can be scaled down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
				},
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod1, pod2},
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			// n1's ComputeClass has no min capacity, n2's needs both n2 and n3.
			name: "partial defrag, create-before-delete scale-down trimmed to the nodes ComputeClass min capacity can spare",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n1", 1000, 10), "other-ccc", true): {},
				withComputeClass(buildReadyNode("n2", 1000, 10), testCC, true):      {},
				withComputeClass(buildReadyNode("n3", 1000, 10), testCC, false):     {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			minCapacityCrds:       []crdtest.CRD{crdtest.NewTestCrd(crdtest.WithName(testCC), crdtest.WithTargetNodeCount(ptr.To(2)))},
			wantStartDeletionCall: true,
			wantStartDeletionEmptyNodes: []*apiv1.Node{
				withComputeClass(buildReadyNode("n1", 1000, 10), "other-ccc", true),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				withComputeClass(buildReadyNode("n3", 1000, 10), testCC, false): {},
			},
			wantCandidatePods: []*apiv1.Pod{},
		},
		{
			name: "partial defrag, pods fit on upcoming node, but destination nodes must be ready",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10):    {pod1, pod2},
				buildReadyNode("n2", 1000, 10):    {pod3},
				buildUpcomingNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
			},
			wantStartDeletionCall: false,
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime:      timeNow,
				waitingForScaleUp: true,
				defragPossibleMap: make(map[string]time.Time),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10):    {pod1, pod2},
				buildReadyNode("n2", 1000, 10):    {pod3},
				buildUpcomingNode("n3", 1000, 10): {pod1, pod2},
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "partial defrag, node removals take precedence over regular simulations",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod3},
				buildReadyNode("n2", 1000, 10): {pod2},
				buildReadyNode("n3", 900, 10):  {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n2", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod3},
				buildReadyNode("n3", 900, 10):  {pod2, pod1},
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "partial defrag, multiple deletions",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod4, pod5},
				buildReadyNode("n4", 2000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2", "n3"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2", "n3"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 10),
				buildReadyNode("n2", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2", "n3"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow.Add(-1 * time.Minute),
					"n2": timeNow.Add(-1 * time.Minute),
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n3", 1000, 10): {pod4, pod5},
				buildReadyNode("n4", 2000, 10): {pod1, pod2, pod3, pod4},
			},
			wantCandidatePods: []*apiv1.Pod{pod5},
		},
		{
			name: "partial defrag, node removable, but waiting for scale down delay",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod1, pod2},
			},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "partial defrag, node was removable in previous iteration, but is no longer removable",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 500, 10):  {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.CreateBeforeDelete,
				},
				creationTime:      timeNow,
				defragPossibleMap: make(map[string]time.Time),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 500, 10):  {pod1},
			},
			wantCandidatePods: []*apiv1.Pod{pod2, pod3},
		},
		{
			name: "partial delete-before-create, unremovable nodes are scaled down too",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 10),
				buildReadyNode("n2", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			// n1 was removed by the removal simulator and its pods placed on n3;
			// n2 stays in the snapshot with its pod even though it is being deleted.
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod1, pod2},
			},
			wantNodesAbsent:   []string{"n1"},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "partial delete-before-create, nothing removable, whole candidate is scaled down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 10),
				buildReadyNode("n2", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime:      timeNow,
				defragPossibleMap: make(map[string]time.Time),
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
			},
			wantCandidatePods: []*apiv1.Pod{pod1, pod2, pod3},
		},
		{
			name: "partial delete-before-create, nodes already being scaled down are skipped",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			scaledDownNodes:   []string{"n1"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n2", 1000, 10),
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod1, pod2},
			},
			wantNodesAbsent:   []string{"n1"},
			wantCandidatePods: []*apiv1.Pod{pod3},
		},
		{
			name: "partial delete-before-create, error during node scale-down",
			nodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n1", 1000, 10): {pod1, pod2},
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {},
			},
			allCandidateNodes: []string{"n1", "n2"},
			candidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
			},
			wantStartDeletionCall: true,
			wantStartDeletionDrainNodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 10),
				buildReadyNode("n2", 1000, 10),
			},
			wantStartDeletionError: caerrors.NewAutoscalerError("type", "msg"),
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					Nodes: []string{"n1", "n2"},
					Mode:  defrag.DeleteBeforeCreate,
				},
				creationTime: timeNow,
				defragPossibleMap: map[string]time.Time{
					"n1": timeNow,
				},
			},
			wantNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("n2", 1000, 10): {pod3},
				buildReadyNode("n3", 1000, 10): {pod1, pod2},
			},
			wantNodesAbsent: []string{"n1"},
			wantErr:         true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			for node, pods := range tc.nodesWithPods {
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			if tc.wantStartDeletionCall {
				var scaledDownNodes []*status.ScaleDownNode
				for _, node := range tc.wantStartDeletionEmptyNodes {
					scaledDownNodes = append(scaledDownNodes, &status.ScaleDownNode{Node: node})
				}
				for _, node := range tc.wantStartDeletionDrainNodes {
					scaledDownNodes = append(scaledDownNodes, &status.ScaleDownNode{Node: node})
				}
				scaleDownActuator.
					On("StartDeletion", tc.wantStartDeletionEmptyNodes, tc.wantStartDeletionDrainNodes).
					Return(status.ScaleDownNodeDeleteStarted, scaledDownNodes, tc.wantStartDeletionError).
					Once()
				plugin := mockPluginBuilder{}.build()
				tc.candidateInfo.candidate.Plugin = plugin
				tc.wantCandidateInfo.candidate.Plugin = plugin
			}

			deleteOpts := options.NodeDeleteOptions{}
			fakeClock := &FakePassiveClock{}
			fakeClock.SetTime(timeNow)
			opts := Options{
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Config:                  Config{ScaleDownDelay: time.Minute},
				Clock:                   fakeClock,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			}
			var cloudProvider *testprovider.TestCloudProvider
			if len(tc.minCapacityCrds) > 0 {
				opts.Config.EnableScaleDownFilter = true
				opts.ScaleDownNodesFilter = scaledown.NewComputeClassMinCapacityProcessor(listertest.NewMockCrdLister(tc.minCapacityCrds), experiments.NewMockManager(), nil, nil)
				// One node group per node, atomic for an atomic candidate.
				cloudProvider = testprovider.NewTestCloudProviderBuilder().Build()
				for node := range tc.nodesWithPods {
					cloudProvider.AddNodeGroupWithCustomOptions(node.Name, 0, 10, 1, &caconfig.NodeGroupAutoscalingOptions{ZeroOrMaxNodeScaling: tc.candidateInfo.candidate.IsAtomic})
					cloudProvider.AddNode(node.Name, node)
				}
			}
			processor := NewProcessor(opts)
			processor.candidateInfos = []*candidateInfo{tc.candidateInfo}
			processor.ctx = &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				ScaleDownActuator:   scaleDownActuator,
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
			}
			if cloudProvider != nil {
				processor.ctx.CloudProvider = cloudProvider
			}
			if tc.isScaledDown {
				for _, nodeName := range tc.candidateInfo.candidate.Nodes {
					processor.actuator.scaledDownNodes[nodeName] = timeNow
				}
			}
			for _, nodeName := range tc.scaledDownNodes {
				processor.actuator.scaledDownNodes[nodeName] = timeNow
			}

			allCandidateNodes := make(map[string]bool)
			for _, node := range tc.allCandidateNodes {
				allCandidateNodes[node] = true
			}
			pods, err := processor.processCandidate(tc.candidateInfo, allCandidateNodes)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.ElementsMatch(t, tc.wantCandidatePods, pods)
				assert.NoError(t, err)
			}
			assert.Equal(t, []*candidateInfo{tc.wantCandidateInfo}, processor.candidateInfos)
			if tc.wantStartDeletionCall {
				scaleDownActuator.AssertNumberOfCalls(t, "StartDeletion", 1)
			} else {
				scaleDownActuator.AssertNumberOfCalls(t, "StartDeletion", 0)
			}
			for node, wantPods := range tc.wantNodesWithPods {
				nodeInfo, err := snapshot.GetNodeInfo(node.Name)
				assert.NoError(t, err)
				assert.Equal(t, node, nodeInfo.Node())
				var pods []*apiv1.Pod
				for _, podInfo := range nodeInfo.Pods() {
					pods = append(pods, podInfo.Pod)
				}
				assert.ElementsMatch(t, wantPods, pods)
			}
			for _, nodeName := range tc.wantNodesAbsent {
				_, err := snapshot.GetNodeInfo(nodeName)
				assert.ErrorIs(t, err, clustersnapshot.ErrNodeNotFound, "node %s should have been removed from the snapshot", nodeName)
			}
		})
	}
}

func TestNewCandidate(t *testing.T) {
	allNodesProcessor := &mockScaleDownNodeProcessor{
		candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
			return nodes
		},
	}

	noCandidatePlugin := &mockPlugin{}
	noCandidatePlugin.On("NewCandidate", mock.Anything, mock.Anything).Return(nil)
	noCandidatePlugin.On("LatestUnfitNodesCount").Return(0)

	specialPlugin := mockPluginBuilder{
		targetNodeName: "special",
		mode:           defrag.CreateBeforeDelete,
		isAtomic:       true,
	}.build()
	otherPlugin := mockPluginBuilder{
		targetNodeName: "other",
		mode:           defrag.CreateBeforeDelete,
		isAtomic:       true,
	}.build()

	timeNow := time.Now()

	testCases := []struct {
		name              string
		plugins           []defrag.Plugin
		allNodesWithPods  map[*apiv1.Node][]*apiv1.Pod
		allCandidateNodes []string
		minNodeGroupSize  int
		wantCandidateInfo *candidateInfo
	}{
		{
			name:    "no nodes",
			plugins: []defrag.Plugin{noCandidatePlugin, specialPlugin, otherPlugin},
		},
		{
			name: "no plugins",
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {},
				buildReadyNode("other", 1000, 1):   {},
			},
		},
		{
			name:    "plugin does not produce candidate",
			plugins: []defrag.Plugin{noCandidatePlugin},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {},
				buildReadyNode("other", 1000, 1):   {},
			},
		},
		{
			name:    "plugin produces a candidate",
			plugins: []defrag.Plugin{specialPlugin},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {},
				buildReadyNode("other", 1000, 1):   {},
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{IsAtomic: true,
					Nodes:  []string{"special"},
					Plugin: specialPlugin,
				},
				creationTime: timeNow,
			},
		},
		{
			name: "skip valid node to maintain the node group size",
			plugins: []defrag.Plugin{
				&fakePlugin{
					targetNodes: []string{"node-1", "node-2"},
					mode:        defrag.CreateBeforeDelete,
					isAtomic:    false,
				},
			},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("node-1", 1000, 1): {},
				buildReadyNode("node-2", 1000, 1): {},
			},
			minNodeGroupSize: 1,
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{IsAtomic: false,
					Mode:  defrag.CreateBeforeDelete,
					Nodes: []string{"node-1"},
					Plugin: &fakePlugin{
						targetNodes: []string{"node-1", "node-2"},
						mode:        defrag.CreateBeforeDelete,
						isAtomic:    false,
					},
				},
				creationTime: timeNow,
			},
		},
		{
			name:    "one plugin does not produce, another produces a candidate",
			plugins: []defrag.Plugin{noCandidatePlugin, specialPlugin},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {},
				buildReadyNode("other", 1000, 1):   {},
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{IsAtomic: true,
					Nodes:  []string{"special"},
					Plugin: specialPlugin,
				},
				creationTime: timeNow,
			},
		},
		{
			name:    "multiple plugins produce a candidate",
			plugins: []defrag.Plugin{otherPlugin, specialPlugin},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {},
				buildReadyNode("other", 1000, 1):   {},
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{IsAtomic: true,
					Nodes:  []string{"other"},
					Plugin: otherPlugin,
				},
				creationTime: timeNow,
			},
		},
		{
			name:    "regular plugin produces no candidate with blocking pods",
			plugins: []defrag.Plugin{specialPlugin},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("special", 1000, 1): {
					test.BuildScheduledTestPod("p", 100, 1, "n"),
				},
				buildReadyNode("other", 1000, 1): {},
			},
		},
		{
			name: "partial plugin produces partial candidate",
			plugins: []defrag.Plugin{
				&fakePlugin{
					targetNodes: []string{"partial"},
					mode:        defrag.CreateBeforeDelete,
					isAtomic:    false,
				},
			},
			allNodesWithPods: map[*apiv1.Node][]*apiv1.Pod{
				buildReadyNode("partial", 1000, 1): {},
			},
			wantCandidateInfo: &candidateInfo{
				candidate: &defrag.Candidate{
					IsAtomic: false,
					Nodes:    []string{"partial"},
					Plugin: &fakePlugin{
						targetNodes: []string{"partial"},
						mode:        defrag.CreateBeforeDelete,
						isAtomic:    false,
					},
					Mode: defrag.CreateBeforeDelete,
				},
				creationTime: timeNow,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", tc.minNodeGroupSize, 1000, len(tc.allNodesWithPods))

			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			client := fake.NewClientset()
			for node, pods := range tc.allNodesWithPods {
				provider.AddNode("ng1", node)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
				_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
				assert.NoError(t, err)
			}

			deleteOpts := options.NodeDeleteOptions{}
			fakeClock := &FakePassiveClock{}
			fakeClock.SetTime(timeNow)
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor:  allNodesProcessor,
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Plugins:                 tc.plugins,
				Clock:                   fakeClock,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			processor.ctx = &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				CloudProvider:       provider,
				ScaleDownActuator:   scaleDownActuator,
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
				AutoscalingKubeClients: cacontext.AutoscalingKubeClients{
					ClientSet: client,
				},
			}
			nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
			assert.NoError(t, err)

			allCandidateNodes := make(map[string]bool)
			for _, node := range tc.allCandidateNodes {
				allCandidateNodes[node] = true
			}
			candidateInfo, err := processor.newCandidate(t.Context(), nodeFilter, allCandidateNodes)
			assert.Equal(t, tc.wantCandidateInfo, candidateInfo)
			assert.NoError(t, err)

			if tc.wantCandidateInfo != nil {
				for _, nodeName := range candidateInfo.candidate.Nodes {
					info, err := snapshot.GetNodeInfo(nodeName)
					assert.NoError(t, err)
					node := info.Node()
					assert.True(t, taints.HasTaint(node, defrag.HardTaint))
					assert.True(t, taints.HasTaint(node, defrag.SoftTaint))
				}
			}
		})
	}
}

type mockPluginBuilder struct {
	targetNodeName string
	mode           defrag.Mode
	isAtomic       bool
}

func (b mockPluginBuilder) build() *mockPlugin {
	containsNode := func(nodeNames []string) bool {
		for _, nodeName := range nodeNames {
			if nodeName == b.targetNodeName {
				return true
			}
		}
		return false
	}
	notContainsNode := func(nodeNames []string) bool { return !containsNode(nodeNames) }

	plugin := &mockPlugin{}
	plugin.On("NewCandidate", mock.Anything, mock.MatchedBy(containsNode)).
		Return(&defrag.Candidate{IsAtomic: b.isAtomic, Nodes: []string{b.targetNodeName}, Mode: b.mode})
	plugin.On("NewCandidate", mock.Anything, mock.MatchedBy(notContainsNode)).
		Return(nil)
	plugin.On("LatestUnfitNodesCount").Return(0)

	return plugin
}

func setDefragTaints(node *apiv1.Node) *apiv1.Node {
	node.Spec.Taints = append(node.Spec.Taints, apiv1.Taint{
		Key:    defrag.HardTaint,
		Effect: apiv1.TaintEffectNoSchedule,
	}, apiv1.Taint{
		Key:    defrag.SoftTaint,
		Effect: apiv1.TaintEffectPreferNoSchedule,
	})
	return node
}

func TestFilterExpansionOptions(t *testing.T) {
	cheapOption := expander.Option{Debug: "cheap"}
	expensiveOption := expander.Option{Debug: "expensive"}

	timeNow := time.Now()

	testCases := []struct {
		name              string
		initPlugin        func() *mockPlugin
		options           []expander.Option
		wantOptions       []expander.Option
		wantCandidateInfo *candidateInfo
	}{
		{
			name: "No options",
			initPlugin: func() *mockPlugin {
				return &mockPlugin{}
			},
			wantCandidateInfo: &candidateInfo{creationTime: timeNow, scaleUpNoOptions: true},
		},
		{
			name: "Plugin likes all options",
			initPlugin: func() *mockPlugin {
				plugin := &mockPlugin{}
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, cheapOption).Return(true).Once()
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, expensiveOption).Return(true).Once()
				return plugin
			},
			options:           []expander.Option{cheapOption, expensiveOption},
			wantOptions:       []expander.Option{cheapOption, expensiveOption},
			wantCandidateInfo: &candidateInfo{creationTime: timeNow},
		},
		{
			name: "Plugin does not like expensive option",
			initPlugin: func() *mockPlugin {
				plugin := &mockPlugin{}
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, cheapOption).Return(true).Once()
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, expensiveOption).Return(false).Once()
				return plugin
			},
			options:           []expander.Option{cheapOption, expensiveOption},
			wantOptions:       []expander.Option{cheapOption},
			wantCandidateInfo: &candidateInfo{creationTime: timeNow},
		},
		{
			name: "Plugin does not like any option",
			initPlugin: func() *mockPlugin {
				plugin := &mockPlugin{}
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, cheapOption).Return(false).Once()
				plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, expensiveOption).Return(false).Once()
				return plugin
			},
			options:           []expander.Option{cheapOption, expensiveOption},
			wantCandidateInfo: &candidateInfo{creationTime: timeNow, scaleUpNoOptions: true},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			plugin := tc.initPlugin()
			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Plugins:                 []defrag.Plugin{plugin},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			processor.pickedCandidateInfo = &candidateInfo{
				candidate:        &defrag.Candidate{IsAtomic: true, Plugin: plugin},
				creationTime:     timeNow,
				scaleUpNoOptions: true,
			}
			tc.wantCandidateInfo.candidate = processor.pickedCandidateInfo.candidate
			assert.ElementsMatch(t, tc.wantOptions, processor.BestOptions(context.TODO(), tc.options, nil))
			assert.Equal(t, tc.wantCandidateInfo, processor.pickedCandidateInfo)
		})
	}
}

func TestFilterExpansionOptionsSalvo(t *testing.T) {
	validOption := expander.Option{Debug: "valid"}
	invalidOption := expander.Option{Debug: "invalid"}

	testCases := []struct {
		name          string
		salvoOptions  [][]expander.Option
		wantOptions   [][]expander.Option
		wantNoOptions bool
	}{
		{
			name:          "valid option in first salvo then no valid options in second salvo - scaleUpNoOptions is false",
			salvoOptions:  [][]expander.Option{{validOption, invalidOption}, {invalidOption}},
			wantOptions:   [][]expander.Option{{validOption}, nil},
			wantNoOptions: false,
		},
		{
			name:          "no valid options in first salvo then valid option in second salvo - scaleUpNoOptions is false",
			salvoOptions:  [][]expander.Option{{invalidOption}, {validOption}},
			wantOptions:   [][]expander.Option{nil, {validOption}},
			wantNoOptions: false,
		},
		{
			name:          "no valid options across all salvos - scaleUpNoOptions remains true",
			salvoOptions:  [][]expander.Option{{invalidOption}, {invalidOption}},
			wantOptions:   [][]expander.Option{nil, nil},
			wantNoOptions: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			plugin := &mockPlugin{}
			plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, validOption).Return(true).Maybe()
			plugin.On("IsExpansionOptionValid", mock.Anything, mock.Anything, invalidOption).Return(false).Maybe()

			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Plugins:                 []defrag.Plugin{plugin},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			processor.pickedCandidateInfo = &candidateInfo{
				candidate:        &defrag.Candidate{Plugin: plugin},
				scaleUpNoOptions: true,
			}

			for i, options := range tc.salvoOptions {
				gotOptions := processor.BestOptions(context.TODO(), options, nil)
				assert.ElementsMatch(t, tc.wantOptions[i], gotOptions)
			}
			assert.Equal(t, tc.wantNoOptions, processor.pickedCandidateInfo.scaleUpNoOptions)
		})
	}
}

type mockPlugin struct {
	mock.Mock
}

func (m *mockPlugin) LatestUnfitNodesCount() int {
	args := m.Called()
	return args.Get(0).(int)
}

func (m *mockPlugin) NewCandidate(ctx *cacontext.AutoscalingContext, nodeNames []string) *defrag.Candidate {
	args := m.Called(ctx, nodeNames)
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).(*defrag.Candidate)
}

func (m *mockPlugin) ValidCandidateNodes(ctx *cacontext.AutoscalingContext, nodeNames []string) []string {
	args := m.Called(ctx, nodeNames)
	return args.Get(0).([]string)
}

func (m *mockPlugin) IsExpansionOptionValid(ctx *cacontext.AutoscalingContext, candidate *defrag.Candidate, option expander.Option) bool {
	args := m.Called(ctx, candidate, option)
	return args.Get(0).(bool)
}

func (m *mockPlugin) BackoffDuration(ctx *cacontext.AutoscalingContext, candidate *defrag.Candidate) time.Duration {
	args := m.Called(ctx, candidate)
	return args.Get(0).(time.Duration)
}

func (m *mockPlugin) Type() defrag.PluginType {
	args := m.Called()
	return args.Get(0).(defrag.PluginType)
}

type fakePlugin struct {
	mode            defrag.Mode
	isAtomic        bool
	targetNodes     []string
	validFilter     func(string) bool
	backoffDuration time.Duration
}

func (f fakePlugin) String() string {
	return "fake"
}

func (f fakePlugin) Type() defrag.PluginType {
	return defrag.StandardPluginType
}

func (f fakePlugin) NewCandidate(ctx *cacontext.AutoscalingContext, nodeNames []string) *defrag.Candidate {
	var candidateNodes []string
	// keep order of nodes in targetNodes to avoid flaky tests, as nodes in the snapshot
	// are stored in a map.
	for _, node := range f.targetNodes {
		if slices.Contains(nodeNames, node) {
			candidateNodes = append(candidateNodes, node)
		}
	}
	return &defrag.Candidate{IsAtomic: f.isAtomic,
		Plugin: f,
		Nodes:  candidateNodes,
		Mode:   f.mode,
	}
}

func (f fakePlugin) ValidCandidateNodes(ctx *cacontext.AutoscalingContext, nodeNames []string) []string {
	var candidateNodes []string
	for _, nodeName := range nodeNames {
		if f.validFilter == nil || f.validFilter(nodeName) {
			candidateNodes = append(candidateNodes, nodeName)
		}
	}
	return candidateNodes
}

func (f fakePlugin) IsExpansionOptionValid(ctx *cacontext.AutoscalingContext, candidate *defrag.Candidate, option expander.Option) bool {
	return true
}

func (f fakePlugin) BackoffDuration(ctx *cacontext.AutoscalingContext, candidate *defrag.Candidate) time.Duration {
	return f.backoffDuration
}

func (f fakePlugin) LatestUnfitNodesCount() int {
	return 0
}

// incompleteAtomicGroupPlugin never produces a candidate. It holds back every
// node it is given, as if their atomic group were missing members.
type incompleteAtomicGroupPlugin struct {
	fakePlugin
	gotNodes []string
}

func (p *incompleteAtomicGroupPlugin) NewCandidate(_ *cacontext.AutoscalingContext, nodeNames []string) *defrag.Candidate {
	p.gotNodes = nodeNames
	return nil
}

func (p *incompleteAtomicGroupPlugin) LatestAtomicGroupBlockedNodes() []string {
	return p.gotNodes
}

func TestNewCandidateRecordsIncompleteAtomicGroups(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 1000, 3)
	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	client := fake.NewClientset()
	nodesWithPods := map[*apiv1.Node][]*apiv1.Pod{
		buildReadyNode("blocked", 1000, 1): {test.BuildScheduledTestPod("bare", 100, 1, "blocked")},
		buildReadyNode("peer-1", 1000, 1):  {},
		buildReadyNode("peer-2", 1000, 1):  {},
	}
	for node, pods := range nodesWithPods {
		provider.AddNode("ng1", node)
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
		_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
		assert.NoError(t, err)
	}

	plugin := &incompleteAtomicGroupPlugin{}
	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Plugins:                 []defrag.Plugin{plugin},
		Clock:                   &FakePassiveClock{},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
	})
	scaleDownActuator := &mockScaleDownActuator{}
	scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
	processor.ctx = &cacontext.AutoscalingContext{
		ClusterSnapshot:        snapshot,
		CloudProvider:          provider,
		ScaleDownActuator:      scaleDownActuator,
		RemainingPdbTracker:    pdb.NewBasicRemainingPdbTracker(),
		AutoscalingKubeClients: cacontext.AutoscalingKubeClients{ClientSet: client},
	}
	nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
	assert.NoError(t, err)

	candidateInfo, err := processor.newCandidate(t.Context(), nodeFilter, map[string]bool{})
	assert.NoError(t, err)
	assert.Nil(t, candidateInfo)

	assert.ElementsMatch(t, []string{"peer-1", "peer-2"}, plugin.gotNodes, "the blocked node should be filtered out before the plugin sees it")
	wantReasons := map[string]observability.BlockReason{
		"blocked": observability.BlockingPods,
		"peer-1":  observability.AtomicGroupBlocked,
		"peer-2":  observability.AtomicGroupBlocked,
	}
	for nodeName, want := range wantReasons {
		got, ok := nodeFilter.BlockReasons().Reason(nodeName)
		assert.True(t, ok, "no reason recorded for %s", nodeName)
		assert.Equal(t, want, got, "reason for %s", nodeName)
	}
}

func TestCleanPickedCandidate(t *testing.T) {
	testCases := []struct {
		name  string
		admit bool
	}{
		{
			name:  "defrag admitted",
			admit: true,
		},
		{
			name:  "defrag not admitted",
			admit: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			deleteOpts := options.NodeDeleteOptions{}
			config := Config{MaxDelay: time.Hour}
			allNodesProcessor := &mockScaleDownNodeProcessor{
				candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
					return nodes
				},
			}
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor:  allNodesProcessor,
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Config:                  config,
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			processor.pickedCandidateInfo = &candidateInfo{}
			maxLoopsBeforeAdmission := 5
			sharedFairnessManager := fairness.NewSharedEnforcerManager(maxLoopsBeforeAdmission, nil)
			processor.fairnessEnforcer = sharedFairnessManager.CreateEnforcer(DefragProcessorName)
			sharedFairnessManager.StartLoop()
			processor.fairnessEnforcer.Admit(nil, true) // sets previously admitted.

			// Use empty/non-empty unschedulablePods to force admission
			var unschedulablePods []*apiv1.Pod
			if !tc.admit {
				unschedulablePods = append(unschedulablePods, &apiv1.Pod{})
			}
			sharedFairnessManager.StartLoop()
			assert.Equal(t, tc.admit, processor.fairnessEnforcer.Admit(unschedulablePods, true))

			ctx := &cacontext.AutoscalingContext{
				ClusterSnapshot:     testsnapshot.NewTestSnapshotOrDie(t),
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
				CloudProvider:       provider,
			}

			sharedFairnessManager.StartLoop()
			pods, err := processor.Process(context.TODO(), ctx, unschedulablePods)
			assert.Equal(t, pods, unschedulablePods)
			assert.NoError(t, err)

			assert.Nil(t, processor.pickedCandidateInfo)
		})
	}
}

func TestDefragPickedCandidate(t *testing.T) {
	testCases := []struct {
		name     string
		picked   *candidateInfo
		expected bool
	}{
		{
			name:     "candidate picked",
			picked:   &candidateInfo{},
			expected: true,
		},
		{
			name:     "no candidate picked",
			picked:   nil,
			expected: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Processor{
				pickedCandidateInfo: tc.picked,
			}
			assert.Equal(t, tc.expected, p.DefragPickedCandidate())
		})
	}
}

type fakeFairnessEnforcer struct {
	admit bool
}

func (f fakeFairnessEnforcer) Admit(unschedulablePods []*apiv1.Pod, wantsToRun bool) bool {
	return f.admit
}

func TestProcessReturnedPods(t *testing.T) {
	specialPlugin := mockPluginBuilder{
		targetNodeName: "special",
		mode:           defrag.CreateBeforeDelete,
		isAtomic:       true,
	}.build()

	testCases := []struct {
		name                    string
		admit                   bool
		addDefragCandidateNode  bool
		wantPickedCandidate     bool
		wantEqual               bool
		wantActiveMigrationPods bool
	}{
		{
			name:                "When defrag is not admitted, returned pods are the same as the pods passed to the Process function",
			admit:               false,
			wantPickedCandidate: false,
			wantEqual:           true,
		},
		{
			name:                "When defrag is admitted but no candidate picked, returned pods are the same as the pods passed to the Process function",
			admit:               true,
			wantPickedCandidate: false,
			wantEqual:           true,
		},
		{
			name:                    "When defrag picked a candidate, returned pods are NOT the same as the pods passed to the Process function",
			admit:                   true,
			addDefragCandidateNode:  true,
			wantPickedCandidate:     true,
			wantEqual:               false,
			wantActiveMigrationPods: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			client := fake.NewSimpleClientset()
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})

			var candidateNodeName string
			if tc.addDefragCandidateNode {
				node := buildReadyNode("special", 900, 10)
				candidateNodeName = node.Name
				pod1 := test.SetRSPodSpec(test.BuildTestPod("p1", 400, 1), "rs")
				pod2 := test.SetRSPodSpec(test.BuildTestPod("p2", 500, 1), "rs")

				provider.AddNodeGroup("ng1", 0, 10, 1)
				provider.AddNode("ng1", node)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pod1, pod2)))
				_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
				assert.NoError(t, err)
			}

			deleteOpts := options.NodeDeleteOptions{}
			config := Config{MaxDelay: time.Hour, CandidateLimit: 3}
			allNodesProcessor := &mockScaleDownNodeProcessor{
				candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node {
					return nodes
				},
			}

			processor := NewProcessor(Options{
				ScaleDownNodeProcessor:  allNodesProcessor,
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Plugins:                 []defrag.Plugin{specialPlugin},
				Config:                  config,
				FairnessEnforcer:        fakeFairnessEnforcer{admit: tc.admit},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})

			ctx := &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				CloudProvider:       provider,
				ScaleDownActuator:   scaleDownActuator,
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
				AutoscalingKubeClients: cacontext.AutoscalingKubeClients{
					ClientSet: client,
				},
			}

			unschedulablePods := []*apiv1.Pod{test.BuildTestPod("p3", 100, 100)}
			returnedPods, err := processor.Process(context.TODO(), ctx, unschedulablePods)
			assert.NoError(t, err)
			assert.Equal(t, tc.wantPickedCandidate, processor.DefragPickedCandidate())

			if tc.wantEqual {
				assert.Equal(t, unschedulablePods, returnedPods)
			} else {
				assert.NotEqual(t, unschedulablePods, returnedPods)
			}

			// Pods surfaced to scale-up are marked, so that status reporting can
			// attribute the resulting node provisioning to active migration.
			if tc.wantActiveMigrationPods {
				assert.NotEmpty(t, returnedPods)
			}
			for _, pod := range returnedPods {
				assert.Equal(t, tc.wantActiveMigrationPods, pod.Annotations[defrag.ActiveMigrationPodAnnotation] == "true",
					"unexpected active migration annotation on returned pod %s", pod.Name)
			}

			// Marking must not leak into the pods kept in the cluster snapshot.
			if candidateNodeName != "" {
				nodeInfo, err := snapshot.GetNodeInfo(candidateNodeName)
				assert.NoError(t, err)
				for _, podInfo := range nodeInfo.Pods() {
					assert.NotContains(t, podInfo.Annotations, defrag.ActiveMigrationPodAnnotation,
						"snapshot pod %s should not be annotated", podInfo.Name)
				}
			}
		})
	}
}

func TestProcessPlacesMinCapacityPodsForItsOwnPass(t *testing.T) {
	// PlaceInSnapshot places fake pods in node name order, so the candidate gets a
	// fake pod before the spare node.
	const (
		candidateFirstByName = "a-candidate"
		spareAfterCandidate  = "b-spare"
		minCapacity          = 1
	)
	testCases := []struct {
		name string
		// otherNodes are idle ComputeClass nodes next to the candidate.
		otherNodes         []string
		admit              bool
		defragOnlyFakePods bool
		wantPicked         bool
		// wantReturnedFakePods is the number of min capacity fake pods
		// surfaced to scale-up as replacement requests.
		wantReturnedFakePods int
		// wantDefragPossible expects the candidate to be tracked with all of
		// its pods fitting on ready nodes.
		wantDefragPossible bool
	}{
		{
			name:                 "at the min capacity, the candidate's fake pod requests a replacement",
			admit:                true,
			defragOnlyFakePods:   true,
			wantPicked:           true,
			wantReturnedFakePods: 1,
		},
		{
			name:               "above the min capacity, the candidate's fake pod moves and nothing is requested",
			otherNodes:         []string{spareAfterCandidate},
			admit:              true,
			defragOnlyFakePods: true,
			wantDefragPossible: true,
		},
		{
			name:               "with ComputeClassMinCapacityDefragOnlyFakePods disabled defrag does not place the pods",
			admit:              true,
			defragOnlyFakePods: false,
			wantDefragPossible: true,
		},
		{
			name:               "not admitted: no candidate is picked",
			admit:              false,
			defragOnlyFakePods: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 10, 1)
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			client := fake.NewSimpleClientset()
			for _, name := range append([]string{candidateFirstByName}, tc.otherNodes...) {
				node := withComputeClass(buildReadyNode(name, 1000, 10), testCC, false)
				provider.AddNode("ng1", node)
				if err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)); err != nil {
					t.Fatalf("AddNodeInfo(%q) failed: %v", name, err)
				}
				if _, err := client.CoreV1().Nodes().Create(t.Context(), node, metav1.CreateOptions{}); err != nil {
					t.Fatalf("Create(%q) failed: %v", name, err)
				}
			}
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			experimentsManager := experiments.NewMockManagerWithOptions(version.Version{},
				map[string]bool{experiments.ComputeClassMinCapacityDefragOnlyFakePodsEnabledFlag: tc.defragOnlyFakePods}, map[string]string{})
			crds := []crdtest.CRD{crdtest.NewTestCrd(crdtest.WithName(testCC), crdtest.WithTargetNodeCount(ptr.To(minCapacity)))}
			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes }},
				DeleteOptions:          deleteOpts,
				DrainabilityRules:      rules.Default(deleteOpts),
				Plugins:                []defrag.Plugin{mockPluginBuilder{targetNodeName: candidateFirstByName, mode: defrag.CreateBeforeDelete, isAtomic: true}.build()},
				// ScaleDownDelay keeps a candidate whose pods fit elsewhere from
				// being scaled down within this single pass.
				Config:                  Config{CandidateLimit: 3, ScaleDownDelay: time.Hour, EnableScaleDownFilter: true},
				FairnessEnforcer:        fakeFairnessEnforcer{admit: tc.admit},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
				ScaleDownNodesFilter:    scaledown.NewComputeClassMinCapacityProcessor(listertest.NewMockCrdLister(crds), experiments.NewMockManager(), nil, nil),
				MinCapacityPodPlacer:    cc_processors.NewMinCapacityPodListProcessor(listertest.NewMockCrdLister(crds), nil, experimentsManager, nil, nil),
				ExperimentsManager:      experimentsManager,
			})
			autoscalingCtx := &cacontext.AutoscalingContext{
				ClusterSnapshot:        snapshot,
				CloudProvider:          provider,
				ScaleDownActuator:      scaleDownActuator,
				RemainingPdbTracker:    pdb.NewBasicRemainingPdbTracker(),
				AutoscalingKubeClients: cacontext.AutoscalingKubeClients{ClientSet: client},
			}

			returnedPods, err := processor.Process(t.Context(), autoscalingCtx, nil)

			assert.NoError(t, err)
			assert.Equal(t, tc.wantPicked, processor.DefragPickedCandidate(), "DefragPickedCandidate() after Process()")
			gotDefragPossible := len(processor.candidateInfos) == 1 && processor.candidateInfos[0].defragPossible
			assert.Equal(t, tc.wantDefragPossible, gotDefragPossible, "Process() tracked the candidate with every pod fitting on ready nodes")
			assert.Len(t, returnedPods, tc.wantReturnedFakePods, "Process() returned pods")
			for _, pod := range returnedPods {
				assert.True(t, crdtest.IsMinCapacityFakePod(pod), "Process() returned pod %s, want only min capacity fake pods", pod.Name)
			}
			nodeInfos, err := snapshot.ListNodeInfos()
			if err != nil {
				t.Fatalf("ListNodeInfos() failed: %v", err)
			}
			for _, nodeInfo := range nodeInfos {
				for _, podInfo := range nodeInfo.Pods() {
					assert.False(t, crdtest.IsMinCapacityFakePod(podInfo.Pod), "min capacity pod %s left on node %s after the pass", podInfo.Name, nodeInfo.Node().Name)
				}
			}
		})
	}
}

func TestProcessCandidatesMaxDisruptionBudgetReservedAcrossPlugins(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	ng1_nodes := buildNodeGroup(provider, "ng1", 0, 3)

	crd1 := crdtest.NewTestCrd(
		crdtest.WithName("test-crd1"),
		crdtest.WithLabel(ccc.CrdType),
		crdtest.WithMaxNodeDisruption(ptrInt32(1)), // BUDGET IS ONLY 1
	)
	testLister := listertest.NewMockCrdListerWithLabel([]crdtest.CRD{crd1}, ccc.CrdType)
	customLister := &testMaxDisruptionLister{
		Lister:  testLister,
		crdName: "test-crd1",
		crd:     crd1,
	}

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	client := fake.NewSimpleClientset()
	for _, node := range ng1_nodes {
		test.SetNodeReadyState(node, true, time.Now())
		node.Spec.ProviderID = fmt.Sprintf("test://%s", node.Name)
		node.Labels = map[string]string{ccc.CrdType: "test-crd1"}
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))
		_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
		assert.NoError(t, err)
	}

	// Two plugins. We expect the first to consume the 1 budget, and the second to be filtered out.
	plugin1 := mockPluginBuilder{
		targetNodeName: ng1_nodes[0].Name,
		mode:           defrag.DeleteBeforeCreate, // atomic
	}.build()
	plugin2 := mockPluginBuilder{
		targetNodeName: ng1_nodes[1].Name,
		mode:           defrag.DeleteBeforeCreate, // atomic
	}.build()

	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Plugins:                 []defrag.Plugin{plugin1, plugin2},
		Config:                  Config{CandidateLimit: 5},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
		CcLister:                customLister,
		Clock:                   &FakePassiveClock{},
	})

	scaleDownActuator := &mockScaleDownActuator{}
	scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
	// Mock start deletion to return success so it won't error out
	scaleDownActuator.On("StartDeletion", mock.Anything, mock.Anything).Return(status.ScaleDownNodeDeleteStarted, []*status.ScaleDownNode{}, nil)

	ctx := &cacontext.AutoscalingContext{
		ClusterSnapshot:     snapshot,
		CloudProvider:       provider,
		ScaleDownActuator:   scaleDownActuator,
		RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
		AutoscalingKubeClients: cacontext.AutoscalingKubeClients{
			ClientSet: client,
		},
	}

	// Process will loop through plugins until it finds a picked candidate or exhausts CandidateLimit.
	// Since node 1 has no pods, processCandidateAtomic will succeed and NOT return unschedulable pods.
	// So it won't be "picked", and the loop will continue to try plugin 2.
	_, err := processor.Process(context.TODO(), ctx, nil)
	assert.NoError(t, err)

	// We expect candidateInfos to have ONLY 1 candidate, because plugin2's candidate
	// should be rejected by filterNodesViolatingMaxDisruption since plugin1 reserved the budget.
	assert.Equal(t, 1, len(processor.candidateInfos))
	if len(processor.candidateInfos) > 0 {
		assert.Equal(t, []string{ng1_nodes[0].Name}, processor.candidateInfos[0].candidate.Nodes)
	}
}

func TestProcessCandidatesRecordsBlockReasonsWithoutSearching(t *testing.T) {
	testCases := []struct {
		name string
		// candidateLimit bounds how many candidates a pass processes.
		candidateLimit int
		// blockedNodeCPU sizes the only node the candidate's pod could move to.
		blockedNodeCPU int64
		// recordBlockReasons is the Config knob under test.
		recordBlockReasons bool
		wantPicked         bool
		// wantRecorded is whether the blocked node is expected to have a
		// reason recorded by the end of the pass.
		wantRecorded bool
	}{
		{
			// The pass processes the tracked candidate and stops, never
			// reaching the point where it would look for another one.
			name:               "candidate limit filled by existing candidates",
			candidateLimit:     1,
			blockedNodeCPU:     1000,
			recordBlockReasons: true,
			wantRecorded:       true,
		},
		{
			// The tracked candidate's pod fits nowhere, so the pass picks it
			// for scale-up and stops before looking for another candidate.
			name:               "existing candidate still needs its scale-up",
			candidateLimit:     3,
			blockedNodeCPU:     300,
			recordBlockReasons: true,
			wantPicked:         true,
			wantRecorded:       true,
		},
		{
			// Nothing reads the reasons, so the pass must not pay for the
			// extra search that would record them.
			name:           "recording disabled skips the attribution-only search",
			candidateLimit: 1,
			blockedNodeCPU: 1000,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 10, 2)
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			client := fake.NewClientset()
			candidateNode := buildReadyNode("candidate", 1000, 1000)
			candidatePod := test.SetRSPodSpec(test.BuildScheduledTestPod("p1", 400, 1, candidateNode.Name), "rs")
			blockedNode := buildReadyNode("blocked", tc.blockedNodeCPU, 1000)
			// A pod without a controller cannot be drained, so the node is
			// blocked for as long as it runs.
			barePod := test.BuildScheduledTestPod("bare", 100, 1, blockedNode.Name)
			for node, pods := range map[*apiv1.Node][]*apiv1.Pod{candidateNode: {candidatePod}, blockedNode: {barePod}} {
				provider.AddNode("ng1", node)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
				_, err := client.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
				assert.NoError(t, err)
			}

			plugin := fakePlugin{isAtomic: true, mode: defrag.CreateBeforeDelete, targetNodes: []string{candidateNode.Name}}
			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
					candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
				},
				DeleteOptions:     deleteOpts,
				DrainabilityRules: rules.Default(deleteOpts),
				Plugins:           []defrag.Plugin{plugin},
				// Long enough for the candidate not to be scaled down by the
				// pass under test.
				Config:                  Config{CandidateLimit: tc.candidateLimit, ScaleDownDelay: time.Hour, RecordBlockReasons: tc.recordBlockReasons},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			processor.ctx = &cacontext.AutoscalingContext{
				ClusterSnapshot:        snapshot,
				CloudProvider:          provider,
				ScaleDownActuator:      scaleDownActuator,
				RemainingPdbTracker:    pdb.NewBasicRemainingPdbTracker(),
				AutoscalingKubeClients: cacontext.AutoscalingKubeClients{ClientSet: client},
			}
			processor.candidateInfos = []*candidateInfo{{
				candidate:    &defrag.Candidate{IsAtomic: true, Mode: defrag.CreateBeforeDelete, Nodes: []string{candidateNode.Name}, Plugin: plugin},
				creationTime: time.Now(),
			}}
			nodeFilter, err := processor.nodeFilterFactory.NewDefragNodeFilter(processor.ctx)
			assert.NoError(t, err)

			pods, err := processor.processCandidates(t.Context(), nodeFilter)
			assert.NoError(t, err)
			assert.Equal(t, tc.wantPicked, len(pods) > 0, "unexpected pods returned for scale-up: %v", pods)
			assert.Len(t, processor.candidateInfos, 1, "the attribution-only search must not create a candidate")

			got, ok := nodeFilter.BlockReasons().Reason(blockedNode.Name)
			assert.Equal(t, tc.wantRecorded, ok, "reason recorded for %s: %q", blockedNode.Name, got)
			if tc.wantRecorded {
				assert.Equal(t, observability.BlockingPods, got)
			}
			_, ok = nodeFilter.BlockReasons().Reason(candidateNode.Name)
			assert.False(t, ok, "a candidate node should not be recorded as blocked")
		})
	}
}

func TestProcessPublishesBlockReasonsOnlyWhenRecording(t *testing.T) {
	for _, recording := range []bool{true, false} {
		t.Run(fmt.Sprintf("RecordBlockReasons=%v", recording), func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 10, 1)
			node := buildReadyNode("n1", 1000, 10)
			provider.AddNode("ng1", node)
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))

			deleteOpts := options.NodeDeleteOptions{}
			processor := NewProcessor(Options{
				ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
					candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
				},
				DeleteOptions:           deleteOpts,
				DrainabilityRules:       rules.Default(deleteOpts),
				Config:                  Config{CandidateLimit: 3, RecordBlockReasons: recording},
				MinQuotasTrackerFactory: newTestTrackerFactory(nil),
			})
			scaleDownActuator := &mockScaleDownActuator{}
			scaleDownActuator.On("CheckStatus").Return(&fakeActuationStatus{})
			ctx := &cacontext.AutoscalingContext{
				ClusterSnapshot:     snapshot,
				CloudProvider:       provider,
				ScaleDownActuator:   scaleDownActuator,
				RemainingPdbTracker: pdb.NewBasicRemainingPdbTracker(),
			}

			_, err := processor.Process(context.TODO(), ctx, nil)
			assert.NoError(t, err)
			// A nil result reads as "unknown" to the consumer, which is the
			// right answer when the pass was not asked to record: whatever
			// its filters happened to see is not a complete account.
			if recording {
				assert.NotNil(t, processor.BlockReasons(), "a completed recording pass must publish block reasons")
			} else {
				assert.Nil(t, processor.BlockReasons(), "a pass that does not record must not publish block reasons")
			}
		})
	}
}

func TestProcessDoesNotPublishBlockReasonsWhenThePassFails(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 1)
	node := test.BuildTestNode("n1", 1000, 10)
	provider.AddNode("ng1", node)

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(node)))

	deleteOpts := options.NodeDeleteOptions{}
	processor := NewProcessor(Options{
		ScaleDownNodeProcessor: &mockScaleDownNodeProcessor{
			candidatesFilter: func(nodes []*apiv1.Node) []*apiv1.Node { return nodes },
		},
		DeleteOptions:           deleteOpts,
		DrainabilityRules:       rules.Default(deleteOpts),
		Config:                  Config{MaxDelay: time.Hour, CandidateLimit: 3},
		MinQuotasTrackerFactory: newTestTrackerFactory(nil),
	})

	ctx := &cacontext.AutoscalingContext{
		ClusterSnapshot: snapshot,
		CloudProvider:   provider,
		// Makes cleanUpCandidates fail, which aborts the pass after the node
		// filter, and therefore the registry, has already been created.
		RemainingPdbTracker: unparseablePdbTracker{pdb.NewBasicRemainingPdbTracker()},
	}

	_, err := processor.Process(context.TODO(), ctx, nil)
	assert.Error(t, err, "Process() should fail when the PDB tracker rejects the PDBs")

	// The pass never reached most of its filters, so the registry describes
	// only the handful of nodes it happened to get to. Publishing it would
	// report every node it never looked at as free to migrate, wiping the
	// blocked counters and resetting every debounce streak.
	assert.Nil(t, processor.BlockReasons(), "an aborted pass must not publish block reasons")
}

func TestBlockReasonsIsConsumedByReading(t *testing.T) {
	registry := observability.NewRegistry()
	registry.Record("n1", observability.BlockingPods)
	processor := &Processor{blockReasons: registry}

	assert.Same(t, registry, processor.BlockReasons(), "first read should return the published registry")

	// A loop in which Process did not run must not be served the previous
	// loop's reasons as if they described the current one.
	assert.Nil(t, processor.BlockReasons(), "second read should report that nothing was published")
}

// unparseablePdbTracker hands out a PDB whose selector cannot be parsed, so
// that the processor's own tracker rejects it and the pass aborts.
type unparseablePdbTracker struct{ pdb.RemainingPdbTracker }

func (unparseablePdbTracker) GetPdbs() []*v1.PodDisruptionBudget {
	return []*v1.PodDisruptionBudget{{
		Spec: v1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      "app",
					Operator: "ThisIsNotAValidOperator",
				}},
			},
		},
	}}
}
