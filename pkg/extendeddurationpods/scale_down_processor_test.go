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

package extendeddurationpods

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"

	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"

	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"

	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestScaleDownProcessorGetScaleDownCandidates(t *testing.T) {
	n1 := test.BuildTestNode("n1", 100, 100)
	n2 := test.BuildTestNode("n2", 100, 100)
	n3 := test.BuildTestNode("n3", 100, 100)

	// Set very high tGPS on one of the pods to verify that just high tGPS is not enough to block scale-down, the pod has to have the
	// EDP node selector/affinity.
	veryHighTgps := int64(9999999)
	highTgpsButNotEdp := test.BuildTestPod("highTgpsButNotEdp", 1, 1)
	highTgpsButNotEdp.Spec.TerminationGracePeriodSeconds = &veryHighTgps
	regular1 := test.BuildTestPod("regular1", 1, 1)
	regular2 := test.BuildTestPod("regular2", 1, 1)

	edp1 := test.BuildTestPod("edp1", 1, 1)
	edp1.Spec.NodeSelector = map[string]string{gkelabels.ExtendedDurationPodsLabel: "1"}

	edp2 := test.BuildTestPod("edp2", 1, 1)
	edp2.Spec.Affinity = &apiv1.Affinity{
		NodeAffinity: &apiv1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
				NodeSelectorTerms: []apiv1.NodeSelectorTerm{
					{
						MatchExpressions: []apiv1.NodeSelectorRequirement{
							{Key: gkelabels.ExtendedDurationPodsLabel, Operator: apiv1.NodeSelectorOpIn, Values: []string{"1"}},
						},
					},
				},
			},
		},
	}

	edpManagedEk := test.BuildTestPod("edpManagedEk", 1, 1)
	edpManagedEk.Spec.Affinity = &apiv1.Affinity{
		NodeAffinity: &apiv1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
				NodeSelectorTerms: []apiv1.NodeSelectorTerm{
					{
						MatchExpressions: []apiv1.NodeSelectorRequirement{
							{Key: gkelabels.ExtendedDurationPodsLabel, Operator: apiv1.NodeSelectorOpIn, Values: []string{"500m", "X"}},
						},
					},
				},
			},
		},
	}

	managedEkNode := test.BuildTestNode("managedEkNode", 100, 100)
	managedEkNode.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "X",
		gkelabels.ManagedNodeLabel:          "true",
	}
	// A Standard node whose owner labeled it with the EDP label by hand; it
	// does not belong to an Autopilot-managed node pool.
	userLabeledStandardNode := test.BuildTestNode("userLabeledStandardNode", 100, 100)
	userLabeledStandardNode.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "1",
	}

	managedMig := gke.NewTestGkeMigBuilder().SetGceRefName("managed").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{AutopilotManaged: true}).Build()
	unmanagedMig := gke.NewTestGkeMigBuilder().SetGceRefName("unmanaged").SetExist(true).Build()

	// clusterMode selects the cloud provider used by the test case.
	type clusterMode int
	const (
		noProvider clusterMode = iota
		autopilot
		standard
	)

	testCases := map[string]struct {
		snapshot       func() clustersnapshot.ClusterSnapshot
		mode           clusterMode
		migForNode     map[string]*gke.GkeMig
		migForNodeErr  map[string]error
		candidateNodes []*apiv1.Node
		expectedNodes  []*apiv1.Node
	}{
		"no node can be filtered": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, highTgpsButNotEdp))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2, regular1, regular2))
				assert.NoError(t, err)
				return snapshot
			},
			candidateNodes: []*apiv1.Node{n1, n2},
			expectedNodes:  []*apiv1.Node{n1, n2},
		},
		"all nodes can be filtered": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, edp1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2, edp2))
				assert.NoError(t, err)
				return snapshot
			},
			candidateNodes: []*apiv1.Node{n1, n2},
			expectedNodes:  []*apiv1.Node{},
		},
		"some nodes can be filtered": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, edp1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2, edp2))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3, regular2))
				assert.NoError(t, err)

				return snapshot
			},
			candidateNodes: []*apiv1.Node{n1, n2, n3},
			expectedNodes:  []*apiv1.Node{n3},
		},
		"some nodes can be filtered with mixed pods": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, edp1, regular1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3, regular2))
				assert.NoError(t, err)

				return snapshot
			},
			candidateNodes: []*apiv1.Node{n1, n3},
			expectedNodes:  []*apiv1.Node{n3},
		},
		"autopilot cluster: all nodes with edp pods are filtered": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, edp1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2, edp2))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3, regular2))
				assert.NoError(t, err)
				return snapshot
			},
			mode:           autopilot,
			candidateNodes: []*apiv1.Node{n1, n2, n3},
			expectedNodes:  []*apiv1.Node{n3},
		},
		"managed EK node with binpacked X EDP pod is filtered while standard unmanaged node remains candidate": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(managedEkNode, edpManagedEk, regular1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3, regular2))
				assert.NoError(t, err)
				return snapshot
			},
			mode: standard,
			migForNode: map[string]*gke.GkeMig{
				managedEkNode.Name: managedMig,
				n3.Name:            unmanagedMig,
			},
			candidateNodes: []*apiv1.Node{managedEkNode, n3},
			expectedNodes:  []*apiv1.Node{n3},
		},
		"standard cluster: edp pods on a user-labeled unmanaged node do not block scale-down": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(userLabeledStandardNode, edp1))
				assert.NoError(t, err)
				err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(managedEkNode, edpManagedEk))
				assert.NoError(t, err)
				return snapshot
			},
			mode: standard,
			migForNode: map[string]*gke.GkeMig{
				userLabeledStandardNode.Name: unmanagedMig,
				managedEkNode.Name:           managedMig,
			},
			candidateNodes: []*apiv1.Node{userLabeledStandardNode, managedEkNode},
			expectedNodes:  []*apiv1.Node{userLabeledStandardNode},
		},
		"standard cluster: edp pods on a node without a resolvable MIG do not block scale-down": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(userLabeledStandardNode, edp1))
				assert.NoError(t, err)
				return snapshot
			},
			mode:           standard,
			candidateNodes: []*apiv1.Node{userLabeledStandardNode},
			expectedNodes:  []*apiv1.Node{userLabeledStandardNode},
		},
		"standard cluster: edp pods on a node whose MIG lookup fails block scale-down": {
			snapshot: func() clustersnapshot.ClusterSnapshot {
				snapshot := testsnapshot.NewTestSnapshotOrDie(t)
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(managedEkNode, edpManagedEk)))
				assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, regular1)))
				return snapshot
			},
			mode:           standard,
			migForNodeErr:  map[string]error{managedEkNode.Name: errors.New("transient lookup failure")},
			candidateNodes: []*apiv1.Node{managedEkNode, n1},
			expectedNodes:  []*apiv1.Node{n1},
		},
	}
	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			processor := NewScaleDownProcessor()
			ctx := &ca_context.AutoscalingContext{ClusterSnapshot: testCase.snapshot()}
			if testCase.mode != noProvider {
				ctx.CloudProvider = &mockCloudProvider{
					autopilotEnabled: testCase.mode == autopilot,
					migForNode:       testCase.migForNode,
					migForNodeErr:    testCase.migForNodeErr,
				}
			}
			nodes, err := processor.GetScaleDownCandidates(t.Context(), ctx, testCase.candidateNodes)
			assert.NoError(t, err)
			assert.ElementsMatch(t, testCase.expectedNodes, nodes)
		})
	}

	t.Run("standard cluster skips GkeMigForNode when nodes have no EDP pods", func(t *testing.T) {
		snapshot := testsnapshot.NewTestSnapshotOrDie(t)
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1, regular1)))
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2, regular2)))
		provider := &mockCloudProvider{
			autopilotEnabled: false,
			migForNode:       map[string]*gke.GkeMig{n1.Name: managedMig, n2.Name: unmanagedMig},
		}
		ctx := &ca_context.AutoscalingContext{
			ClusterSnapshot: snapshot,
			CloudProvider:   provider,
		}
		candidates, err := NewScaleDownProcessor().GetScaleDownCandidates(t.Context(), ctx, []*apiv1.Node{n1, n2})
		assert.NoError(t, err)
		assert.ElementsMatch(t, []*apiv1.Node{n1, n2}, candidates)
		assert.Zero(t, provider.migForNodeCalls)
	})
}

func TestGetPodDestinationCandidates(t *testing.T) {
	notLabeledHigherVersionNode := test.BuildTestNode("notLabeledHigherVersionNode", 100, 100)
	notLabeledLowerVersionNode := test.BuildTestNode("notLabeledLowerVersionNode", 100, 100)
	labeledHigherVersionNode := test.BuildTestNode("labeledHigherVersionNode", 100, 100)
	labeledLowerVersionNode1 := test.BuildTestNode("labeledLowerVersionNode1", 100, 100)
	labeledLowerVersionNode2 := test.BuildTestNode("labeledLowerVersionNode2", 100, 100)
	managedEkLowerVersionNode := test.BuildTestNode("managedEkLowerVersionNode", 100, 100)
	managedEkHigherVersionNode := test.BuildTestNode("managedEkHigherVersionNode", 100, 100)

	notLabeledHigherVersionNode.Status.NodeInfo.KubeletVersion = "1.26.0"
	labeledHigherVersionNode.Status.NodeInfo.KubeletVersion = "1.26.0"
	managedEkHigherVersionNode.Status.NodeInfo.KubeletVersion = "1.26.0"
	notLabeledLowerVersionNode.Status.NodeInfo.KubeletVersion = "1.24.0"
	labeledLowerVersionNode1.Status.NodeInfo.KubeletVersion = "1.24.0"
	labeledLowerVersionNode2.Status.NodeInfo.KubeletVersion = "1.24.0"
	managedEkLowerVersionNode.Status.NodeInfo.KubeletVersion = "1.24.0"

	labeledHigherVersionNode.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "1000m",
	}
	labeledLowerVersionNode1.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "1000m",
	}
	labeledLowerVersionNode2.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "1000m",
	}
	managedEkLowerVersionNode.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "X",
		gkelabels.ManagedNodeLabel:          "true",
	}
	managedEkHigherVersionNode.Labels = map[string]string{
		gkelabels.ExtendedDurationPodsLabel: "X",
		gkelabels.ManagedNodeLabel:          "true",
	}

	managedMig := gke.NewTestGkeMigBuilder().SetGceRefName("managed").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{AutopilotManaged: true}).Build()
	unmanagedMig := gke.NewTestGkeMigBuilder().SetGceRefName("unmanaged").SetExist(true).Build()

	testCases := map[string]struct {
		standardCluster bool
		migForNode      map[string]*gke.GkeMig
		candidateNodes  []*apiv1.Node
		expectedNodes   []*apiv1.Node
	}{
		"labeled node with lower version": {
			candidateNodes: []*apiv1.Node{labeledLowerVersionNode1},
			expectedNodes:  []*apiv1.Node{},
		},
		"labeled node with higher version": {
			candidateNodes: []*apiv1.Node{labeledHigherVersionNode},
			expectedNodes:  []*apiv1.Node{labeledHigherVersionNode},
		},
		"not labeled node with lower version": {
			candidateNodes: []*apiv1.Node{notLabeledLowerVersionNode},
			expectedNodes:  []*apiv1.Node{notLabeledLowerVersionNode},
		},
		"not labeled node with higher version": {
			candidateNodes: []*apiv1.Node{notLabeledHigherVersionNode},
			expectedNodes:  []*apiv1.Node{notLabeledHigherVersionNode},
		},
		"Some nodes have both the label and a lower node version": {
			candidateNodes: []*apiv1.Node{notLabeledHigherVersionNode, labeledLowerVersionNode1, labeledHigherVersionNode, notLabeledLowerVersionNode, labeledLowerVersionNode2},
			expectedNodes:  []*apiv1.Node{notLabeledHigherVersionNode, labeledHigherVersionNode, notLabeledLowerVersionNode},
		},
		"managed EK EDP node on lower version is filtered while standard lower version and upgraded managed EK nodes remain": {
			candidateNodes: []*apiv1.Node{notLabeledLowerVersionNode, managedEkLowerVersionNode, managedEkHigherVersionNode},
			expectedNodes:  []*apiv1.Node{notLabeledLowerVersionNode, managedEkHigherVersionNode},
		},
		"standard cluster: only lower version EDP nodes on Autopilot-managed pools are filtered": {
			standardCluster: true,
			migForNode: map[string]*gke.GkeMig{
				labeledLowerVersionNode1.Name:   unmanagedMig,
				managedEkLowerVersionNode.Name:  managedMig,
				notLabeledLowerVersionNode.Name: managedMig,
			},
			candidateNodes: []*apiv1.Node{labeledLowerVersionNode1, managedEkLowerVersionNode, notLabeledLowerVersionNode},
			expectedNodes:  []*apiv1.Node{labeledLowerVersionNode1, notLabeledLowerVersionNode},
		},
		"standard cluster: labeled lower version nodes on unmanaged pools remain destinations": {
			standardCluster: true,
			migForNode: map[string]*gke.GkeMig{
				labeledLowerVersionNode1.Name: unmanagedMig,
				labeledLowerVersionNode2.Name: unmanagedMig,
			},
			candidateNodes: []*apiv1.Node{labeledLowerVersionNode1, labeledLowerVersionNode2},
			expectedNodes:  []*apiv1.Node{labeledLowerVersionNode1, labeledLowerVersionNode2},
		},
	}
	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			processor := NewScaleDownProcessor()
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			ctx := ca_context.AutoscalingContext{
				ClusterSnapshot: snapshot,
				CloudProvider: &mockCloudProvider{
					clusterVersion:   "1.25.0",
					autopilotEnabled: !testCase.standardCluster,
					migForNode:       testCase.migForNode,
				},
			}
			err := snapshot.SetClusterState(context.TODO(), testCase.candidateNodes, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot())
			assert.NoError(t, err)
			nodes, err := processor.GetPodDestinationCandidates(&ctx, testCase.candidateNodes)
			assert.NoError(t, err)
			assert.EqualValues(t, testCase.expectedNodes, nodes)
		})
	}
}
