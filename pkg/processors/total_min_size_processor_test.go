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
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestCompositeScaleDownSetProcessorGetNodesToRemove(t *testing.T) {
	zones := []string{"us-test1-a", "us-test1-b", "us-test1-c"}
	nodePoolNames := []string{"testNodePoolName", "other-node-pool", "yet-another-pool"}
	var allCandidates []simulator.NodeToBeRemoved
	var allNodeInfos []*framework.NodeInfo
	for _, nodePoolName := range nodePoolNames {
		for _, zone := range zones {
			for i := 0; i < 2; i++ {
				node := test.BuildTestNode(fmt.Sprintf("node%d-%s-%s", i, zone, nodePoolName), 1000, 1000)
				allCandidates = append(allCandidates, simulator.NodeToBeRemoved{
					Node: node,
				})
				allNodeInfos = append(allNodeInfos, framework.NewNodeInfo(node, nil))
			}
		}
	}
	defaultMigIDToCandidatesMap := map[int][]simulator.NodeToBeRemoved{
		0: {allCandidates[0], allCandidates[1]},
		1: {allCandidates[2]},
		2: {allCandidates[4]},
		3: {allCandidates[6]},
		4: {allCandidates[8]},
		5: {allCandidates[10]},
	}

	type args struct {
		migIDToCandidatesMap   map[int][]simulator.NodeToBeRemoved
		unknownCandidates      []simulator.NodeToBeRemoved
		nodePoolTemplates      [][]migTemplate
		getMigsTargetSizeError error
	}
	tests := []struct {
		name      string
		args      args
		wantNodes []simulator.NodeToBeRemoved
	}{
		{
			name: "total size nodepool and zonal size limited nodepool, no nodepool is hitting min size",
			args: args{
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[2],
				allCandidates[4],
				allCandidates[6],
				allCandidates[8],
				allCandidates[10],
			},
		},
		{
			name: "total size nodepool and zonal size limited nodepool, first one hitting total min size",
			args: args{
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName1", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[6],
				allCandidates[8],
				allCandidates[10],
			},
		},
		{
			name: "two total size limited nodepools, both hitting min size",
			args: args{
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName1", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 2, totalMinSize: 6, totalMaxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[6],
				allCandidates[8],
			},
		},
		{
			name: "two total size limited nodepools, where first is in blue green upgrade, both hitting min size",
			args: args{
				migIDToCandidatesMap: map[int][]simulator.NodeToBeRemoved{
					// Nodes from green migs are picked from blue/green nodepool.
					3: {allCandidates[0], allCandidates[1]},
					4: {allCandidates[2]},
					5: {allCandidates[4]},
					6: {allCandidates[6]},
					7: {allCandidates[8]},
					8: {allCandidates[10]},
				},
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[1], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[2], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[0], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[1], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[2], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 2, totalMinSize: 6, totalMaxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[6],
				allCandidates[8],
			},
		},
		{
			name: "two total size limited nodepools, where first is in blue green upgrade, second one hitting min size",
			args: args{
				migIDToCandidatesMap: map[int][]simulator.NodeToBeRemoved{
					// Nodes from blue migs are picked from blue/green nodepool.
					0: {allCandidates[0], allCandidates[1]},
					1: {allCandidates[2]},
					2: {allCandidates[4]},
					6: {allCandidates[6]},
					7: {allCandidates[8]},
					8: {allCandidates[10]},
				},
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[1], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[2], "testMigName1-blue", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[0], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[1], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
						newMigTemplate("test-proj", zones[2], "testMigName1-green", nodePoolNames[0], migSizes{currentSize: 1, totalMinSize: 2, totalMaxSize: 10}, withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, totalMinSize: 6, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 2, totalMinSize: 6, totalMaxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[2],
				allCandidates[4],
				allCandidates[6],
				allCandidates[8],
			},
		},
		{
			name: "nodepool size cannot be accessed",
			args: args{
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
					},
				},
				getMigsTargetSizeError: errors.New("test error1"),
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[6],
				allCandidates[8],
				allCandidates[10],
			},
		},
		{
			name: "no corresponding migs",
			args: args{
				migIDToCandidatesMap: map[int][]simulator.NodeToBeRemoved{},
				unknownCandidates:    []simulator.NodeToBeRemoved{allCandidates[6]},
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName1", nodePoolNames[0], migSizes{currentSize: 2, totalMinSize: 2, totalMaxSize: 10}),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[1], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
						newMigTemplate("test-proj", zones[2], "testMigName2", nodePoolNames[1], migSizes{currentSize: 3, minSize: 2, maxSize: 10}),
					},
				},
			},
			wantNodes: []simulator.NodeToBeRemoved{},
		},
		{
			name: "partial atomic node pools are filtered out",
			args: args{
				migIDToCandidatesMap: map[int][]simulator.NodeToBeRemoved{
					0: {allCandidates[0], allCandidates[1], allCandidates[2]},
					1: {allCandidates[3], allCandidates[4], allCandidates[5]},
				},
				nodePoolTemplates: [][]migTemplate{
					{
						newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolNames[0], migSizes{currentSize: 3, minSize: 0, maxSize: 3}, withTpuMultiHost()),
					},
					{
						newMigTemplate("test-proj", zones[0], "testMigName2", nodePoolNames[1], migSizes{currentSize: 4, minSize: 0, maxSize: 4}, withTpuMultiHost()),
					},
				},
				getMigsTargetSizeError: errors.New("test error1"),
			},
			wantNodes: []simulator.NodeToBeRemoved{
				allCandidates[0],
				allCandidates[1],
				allCandidates[2],
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cloudProvider := &gke.GkeCloudProviderMock{}

			gkeManager := &gke.GkeManagerMock{}
			var allMigs []*gke.GkeMig
			for _, nodepoolTemplate := range tt.args.nodePoolTemplates {
				_, nodePoolGroups := fillMigTemplates(gkeManager, nodepoolTemplate, tt.args.getMigsTargetSizeError)
				allMigs = append(allMigs, nodePoolGroups...)
			}
			gkeManager.On("GetGkeMigs").Return(allMigs)
			gkeManager.On("ScaleDownUnreadyTimeOverride", mock.AnythingOfType("*gke.GkeMig")).Return(time.Duration(0), false).Maybe()

			migIDToCandidatesMap := tt.args.migIDToCandidatesMap
			if migIDToCandidatesMap == nil {
				migIDToCandidatesMap = defaultMigIDToCandidatesMap
			}

			allCandidates := []simulator.NodeToBeRemoved{}
			migIDs := getSortedmigIDs(migIDToCandidatesMap)
			for _, migID := range migIDs {
				candidates := migIDToCandidatesMap[migID]
				for _, candidate := range candidates {
					cloudProvider.On("GkeMigForNode", candidate.Node).Return(allMigs[migID], nil).Once()
					cloudProvider.On("NodeGroupForNode", candidate.Node).Return(allMigs[migID], nil)
				}
				allCandidates = append(allCandidates, candidates...)
			}
			for _, candidate := range tt.args.unknownCandidates {
				var nilMig *gke.GkeMig = nil
				cloudProvider.On("GkeMigForNode", candidate.Node).Return(nilMig, nil).Once()
			}
			allCandidates = append(allCandidates, tt.args.unknownCandidates...)

			s := nodes.NewCompositeScaleDownSetProcessor(
				[]nodes.ScaleDownSetProcessor{
					NewMinSizeProcessor(cloudProvider),
					nodes.NewAtomicResizeFilteringProcessor(),
				},
			)
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			for _, nodeInfo := range allNodeInfos {
				err := snapshot.AddNodeInfo(nodeInfo)
				assert.NoError(t, err)
			}
			gkeManager.On("GetMigNodes", mock.AnythingOfType("*gke.GkeMig")).Return([]gce.GceInstance{}, nil)
			ctx := ca_context.AutoscalingContext{
				CloudProvider:   cloudProvider,
				ClusterSnapshot: snapshot,
			}
			got, _ := s.FilterUnremovableNodes(context.TODO(), &ctx, nodes.NewDefaultScaleDownContext(), allCandidates)
			if !reflect.DeepEqual(got, tt.wantNodes) {
				t.Errorf("TotalMinSizeProcessor.GetNodesToRemove() got:\n%+v\n, want:\n%+v", got, tt.wantNodes)
			}
		})
	}
}

func getSortedmigIDs(m map[int][]simulator.NodeToBeRemoved) []int {
	migIDs := []int{}
	for k := range m {
		migIDs = append(migIDs, k)
	}
	sort.Ints(migIDs)
	return migIDs
}

func TestGetNodesBeingDeletedInNodePool(t *testing.T) {
	a := gke.NewTestGkeMigBuilder().SetId("a").SetExist(true).Build()
	b := gke.NewTestGkeMigBuilder().SetId("b").SetExist(true).Build()
	missing := gke.NewTestGkeMigBuilder().SetId("missing").SetExist(false).Build()
	gke.AddMigsToNodePool("pool", a, b, missing)
	tests := map[string]struct {
		mig       *gke.GkeMig
		deletions map[string]int
		want      int
	}{
		"NilActuationStatus": {mig: a},
		"DeletionsAcrossMIGs": {
			mig:       a,
			deletions: map[string]int{"a": 1, "b": 2, "missing": 4},
			want:      3,
		},
		"NonexistentMIG": {
			mig:       missing,
			deletions: map[string]int{"a": 1},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			scaleDownCtx := &nodes.ScaleDownContext{}
			if tc.deletions != nil {
				scaleDownCtx.ActuationStatus = &fakeActuationStatus{deletionsCountsByGroup: tc.deletions}
			}
			if got := getNodesBeingDeletedInNodePool(scaleDownCtx, tc.mig); got != tc.want {
				t.Errorf("getNodesBeingDeletedInNodePool(%v, %s) = %d, want %d", tc.deletions, tc.mig.Id(), got, tc.want)
			}
		})
	}
}

func TestTotalMinSizeProcessorCrossMigDeletions(t *testing.T) {
	zones := []string{"us-test1-a", "us-test1-b"}
	nodePoolName := "testNodePoolName"
	sizes := migSizes{currentSize: 3, totalMinSize: 4, totalMaxSize: 10}
	blue := withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.BlueMig, Phase: gkeclient.PhaseUnspecified})
	green := withBlueGreenInfo(&gke.MigBlueGreenInfo{Color: gke.GreenMig, Phase: gkeclient.PhaseUnspecified})
	tests := map[string]struct {
		templates           []migTemplate
		candidateMigIndex   int
		deletionsByMigIndex map[int]int
		wantRemovable       int
	}{
		"NoDeletionsInProgress": {
			templates: []migTemplate{
				newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolName, sizes),
				newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolName, sizes),
			},
			candidateMigIndex: 1,
			wantRemovable:     2,
		},
		"DeletionsInOtherMigOfSamePool": {
			templates: []migTemplate{
				newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolName, sizes),
				newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolName, sizes),
			},
			candidateMigIndex:   1,
			deletionsByMigIndex: map[int]int{0: 2},
			wantRemovable:       0,
		},
		"DeletionsInCandidateMig": {
			templates: []migTemplate{
				newMigTemplate("test-proj", zones[0], "testMigName1", nodePoolName, sizes),
				newMigTemplate("test-proj", zones[1], "testMigName1", nodePoolName, sizes),
			},
			candidateMigIndex:   1,
			deletionsByMigIndex: map[int]int{1: 1},
			wantRemovable:       1,
		},
		"DeletionsInOtherColorMig": {
			templates: []migTemplate{
				newMigTemplate("test-proj", zones[0], "testMigName1-blue", nodePoolName, sizes, blue),
				newMigTemplate("test-proj", zones[1], "testMigName1-blue", nodePoolName, sizes, blue),
				newMigTemplate("test-proj", zones[0], "testMigName1-green", nodePoolName, sizes, green),
			},
			candidateMigIndex:   1,
			deletionsByMigIndex: map[int]int{2: 2},
			wantRemovable:       2,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			gkeManager := &gke.GkeManagerMock{}
			_, migs := fillMigTemplates(gkeManager, tc.templates, nil)
			cloudProvider := &gke.GkeCloudProviderMock{}
			var candidates []simulator.NodeToBeRemoved
			for i := 0; i < 2; i++ {
				node := test.BuildTestNode(fmt.Sprintf("node%d", i), 1000, 1000)
				cloudProvider.On("GkeMigForNode", node).Return(migs[tc.candidateMigIndex], nil)
				candidates = append(candidates, simulator.NodeToBeRemoved{Node: node})
			}
			deletions := map[string]int{}
			for i, count := range tc.deletionsByMigIndex {
				deletions[migs[i].Id()] = count
			}
			scaleDownCtx := &nodes.ScaleDownContext{
				ActuationStatus: &fakeActuationStatus{deletionsCountsByGroup: deletions},
			}
			autoscalingCtx := &ca_context.AutoscalingContext{CloudProvider: cloudProvider}

			got, blocked := NewMinSizeProcessor(cloudProvider).FilterUnremovableNodes(t.Context(), autoscalingCtx, scaleDownCtx, candidates)
			assert.Len(t, got, tc.wantRemovable)
			assert.Len(t, blocked, len(candidates)-tc.wantRemovable)
			for _, node := range blocked {
				if node.Reason != simulator.NodeGroupMinSizeReached {
					t.Errorf("FilterUnremovableNodes blocked %s for %v, want NodeGroupMinSizeReached", node.Node.Name, node.Reason)
				}
			}
		})
	}
}

type fakeActuationStatus struct {
	emptyNodesList         []string
	drainedNodesList       []string
	deletionsCountsByGroup map[string]int
	evictedPods            []*apiv1.Pod
}

func (f *fakeActuationStatus) DeletionsInProgress() (empty, drained []string) {
	return f.emptyNodesList, f.drainedNodesList
}

func (f *fakeActuationStatus) DeletionsCount(nodeGroupId string) int {
	return f.deletionsCountsByGroup[nodeGroupId]
}

func (f *fakeActuationStatus) RecentEvictions() (pods []*apiv1.Pod) {
	return f.evictedPods
}
