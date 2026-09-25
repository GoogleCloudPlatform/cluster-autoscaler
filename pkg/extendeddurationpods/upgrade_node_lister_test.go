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
	"testing"

	"github.com/stretchr/testify/assert"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"

	v1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"

	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"

	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestEligibleNodes checks in the integration of the pipeline
func TestEligibleNodes(t *testing.T) {
	n1 := setVersion(setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	n2 := setVersion(setLabel(test.BuildTestNode("node2", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.1")
	n3 := setVersion(test.BuildTestNode("node3", 100, 0), "1.24.0")
	n4 := setVersion(test.BuildTestNode("node4", 100, 0), "1.24.1")
	n5 := setVersion(setLabel(test.BuildTestNode("node5", 100, 0), labels.ExtendedDurationPodsLabel), "1.34.9-gke.1655001")
	n6 := setVersion(setLabel(test.BuildTestNode("node6", 100, 0), labels.ExtendedDurationPodsLabel), "1.33.9-gke.1000000")
	aboveTargetNode := setVersion(
		setLabel(test.BuildTestNode("node7", 100, 0), labels.ExtendedDurationPodsLabel),
		"1.35.6-gke.1250000",
	)
	emulatedMinorLowerPatchNode := setVersion(
		setLabel(test.BuildTestNode("node8", 100, 0), labels.ExtendedDurationPodsLabel),
		"1.34.8-gke.1000000",
	)
	unmanagedEdpNode := setVersion(setLabel(test.BuildTestNode("unmanaged-edp-node", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	belowTargetNode := setVersion(setLabel(test.BuildTestNode("below-target-node", 100, 0), labels.ExtendedDurationPodsLabel), "1.23.9")

	managedMig := gke.NewTestGkeMigBuilder().SetGceRefName("managed").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{AutopilotManaged: true}).Build()
	unmanagedMig := gke.NewTestGkeMigBuilder().SetGceRefName("unmanaged").SetExist(true).Build()

	testCases := map[string]struct {
		nodes                  []*v1.Node
		cloudProviderNil       bool
		standardCluster        bool
		migForNode             map[string]*gke.GkeMig
		clusterVersion         string
		emulatedClusterVersion string
		targetNodeVersion      string
		expected               int
	}{
		"nil cloud provider": {
			nodes:            []*v1.Node{n1},
			cloudProviderNil: true,
			clusterVersion:   "1.24.1",
			expected:         0,
		},
		"no nodes in the snapshot": {
			nodes:    nil,
			expected: 0,
		},
		"no nodes on lower version": {
			nodes:          []*v1.Node{n2, n4},
			expected:       0,
			clusterVersion: "1.24.1",
		},
		"no extended duration nodes": {
			nodes:          []*v1.Node{n3, n4},
			expected:       0,
			clusterVersion: "1.24.1",
		},
		"some eligible node": {
			nodes:          []*v1.Node{n1, n2, n3, n4},
			expected:       1,
			clusterVersion: "1.24.1",
		},
		"rollback-safe upgrade: node at emulated minor is not eligible": {
			nodes:                  []*v1.Node{n5},
			expected:               0,
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
		},
		"rollback-safe upgrade: node below emulated minor is eligible": {
			nodes:                  []*v1.Node{n5, n6},
			expected:               1,
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
		},
		"target node version set: node at target node version is not eligible": {
			nodes:             []*v1.Node{n5},
			expected:          0,
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
		},
		"target node version set: node below target node version is eligible": {
			nodes:             []*v1.Node{n5, n6},
			expected:          1,
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
		},
		"target node version set: node above target node version is eligible": {
			nodes:             []*v1.Node{n5, aboveTargetNode},
			expected:          1,
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
		},
		"target node version and emulated version set: node at target below emulated minor is not eligible": {
			nodes:                  []*v1.Node{n6},
			expected:               0,
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.33.9-gke.1000000",
		},
		"target node version and emulated version set: node at emulated minor above target is eligible": {
			nodes:                  []*v1.Node{n5, n6},
			expected:               1,
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.33.9-gke.1000000",
		},
		"target node version and emulated version set: node at emulated minor below target patch is eligible": {
			nodes:                  []*v1.Node{n5, emulatedMinorLowerPatchNode},
			expected:               1,
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.34.9-gke.1655001",
		},
		"standard cluster: only nodes from Autopilot-managed pools are eligible": {
			nodes:           []*v1.Node{n1, n2, n3, n4, unmanagedEdpNode},
			standardCluster: true,
			migForNode: map[string]*gke.GkeMig{
				n1.Name:               managedMig,
				n2.Name:               managedMig,
				n3.Name:               managedMig,
				unmanagedEdpNode.Name: unmanagedMig,
			},
			expected:       1,
			clusterVersion: "1.24.1",
		},
		"standard cluster: labeled nodes on unmanaged pools are not eligible": {
			nodes:           []*v1.Node{n1, unmanagedEdpNode},
			standardCluster: true,
			migForNode: map[string]*gke.GkeMig{
				n1.Name:               unmanagedMig,
				unmanagedEdpNode.Name: unmanagedMig,
			},
			expected:       0,
			clusterVersion: "1.24.1",
		},
		"standard cluster: labeled nodes without a resolvable MIG are not eligible": {
			nodes:           []*v1.Node{n1},
			standardCluster: true,
			expected:        0,
			clusterVersion:  "1.24.1",
		},
		"standard cluster with targetNodeVersion below CP: node at target is not eligible, older node is eligible": {
			nodes:           []*v1.Node{n1, belowTargetNode},
			standardCluster: true,
			migForNode: map[string]*gke.GkeMig{
				n1.Name:              managedMig,
				belowTargetNode.Name: managedMig,
			},
			clusterVersion:    "1.24.1",
			targetNodeVersion: "1.24.0",
			expected:          1,
		},
	}

	for tn, tc := range testCases {
		t.Run(tn, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: snapshot,
			}
			if !tc.cloudProviderNil {
				ctx.CloudProvider = &mockCloudProvider{
					clusterVersion:         tc.clusterVersion,
					emulatedClusterVersion: tc.emulatedClusterVersion,
					targetNodeVersion:      tc.targetNodeVersion,
					autopilotEnabled:       !tc.standardCluster,
					migForNode:             tc.migForNode,
				}
			}
			if tc.nodes != nil {
				err := snapshot.SetClusterState(context.TODO(), tc.nodes, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot())
				assert.NoError(t, err)
			}
			actual := UpgradeEligibleEdpNodes(ctx)
			assert.Equal(t, tc.expected, len(actual))
		})
	}
}

func TestIsNodeEligibleForUpgrade(t *testing.T) {

	testCases := map[string]struct {
		node           *v1.Node
		clusterVersion string
		kubeletVersion string
		expected       bool
	}{
		"nil node should not be eligible": {
			node:           nil,
			clusterVersion: "1.24.0",
			expected:       false,
		},
		"no edp label set": {
			node:           test.BuildTestNode("node1", 100, 0),
			clusterVersion: "1.24.0",
			kubeletVersion: "1.23.0",
			expected:       false,
		},
		"un real node should not be eligible": {
			node:           setAnnotation(setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel), annotations.NodeUpcomingAnnotation),
			clusterVersion: "1.24.0",
			kubeletVersion: "1.23.0",
			expected:       false,
		},
		"in-correct cluster version": {
			node:           setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel),
			clusterVersion: "1.240-abc",
			expected:       false,
		},
		"in-correct node version": {
			node:           setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel),
			clusterVersion: "1.24.0",
			kubeletVersion: "123-abe",
			expected:       false,
		},
		"cluster and node version is same": {
			node:           setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel),
			clusterVersion: "1.24.1",
			kubeletVersion: "1.24.1",
			expected:       false,
		},
		"cluster is smaller than node version": { // in practice this case shouldn't be possible
			node:           setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel),
			clusterVersion: "1.24.0",
			kubeletVersion: "1.24.1",
			expected:       false,
		},
		"cluster is greater than node version": {
			node:           setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel),
			clusterVersion: "1.24.1",
			kubeletVersion: "1.24.0",
			expected:       true,
		},
	}

	for tn, tc := range testCases {
		t.Run(tn, func(t *testing.T) {
			nodeInfo := framework.NewTestNodeInfo(nil)
			if tc.node != nil {
				setVersion(tc.node, tc.kubeletVersion)
				nodeInfo.SetNode(tc.node)
			}
			isEligible := IsNodeEligibleForUpgrade(nodeInfo, tc.clusterVersion, "", "")
			assert.Equal(t, tc.expected, isEligible)
		})
	}
}

func setAnnotation(node *v1.Node, annotationKey string) *v1.Node {
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations[annotationKey] = ""
	return node
}

func setLabel(node *v1.Node, labelKey string) *v1.Node {
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}
	node.Labels[labelKey] = ""
	return node
}

func setVersion(node *v1.Node, version string) *v1.Node {
	node.Status.NodeInfo.KubeletVersion = version
	return node
}
