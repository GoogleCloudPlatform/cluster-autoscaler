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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kube_client "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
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

func TestNewUpgradeNodeTaintingProcessor(t *testing.T) {
	n1 := framework.NewTestNodeInfo(setTaint(test.BuildTestNode("node1", 100, 0), notTargetGkeVersionTaint))
	n2 := framework.NewTestNodeInfo(setTaint(test.BuildTestNode("node2", 100, 0), notTargetGkeVersionTaint))
	n3 := framework.NewTestNodeInfo(test.BuildTestNode("node3", 100, 0))
	n4 := framework.NewTestNodeInfo(test.BuildTestNode("node4", 100, 0))

	testCases := map[string]struct {
		nodes    []*framework.NodeInfo
		maxCount int
		expected int
	}{
		"No nodes": {
			nodes:    nil,
			maxCount: 1,
			expected: 0,
		},
		"all node with taint already existing": {
			nodes:    []*framework.NodeInfo{n1, n2},
			maxCount: 1,
			expected: 0,
		},
		"eligible nodes less than max count": {
			nodes:    []*framework.NodeInfo{n1, n2, n3},
			maxCount: 2,
			expected: 1,
		},
		"eligible nodes more than max count": {
			nodes:    []*framework.NodeInfo{n1, n2, n3, n4},
			maxCount: 1,
			expected: 1,
		},
	}
	for tn, tc := range testCases {
		t.Run(tn, func(t *testing.T) {
			processor := NewUpgradeNodeTaintingProcessor(tc.maxCount)
			actual := processor.getFilteredNodes(tc.nodes)
			assert.Equal(t, tc.expected, len(actual))
		})
	}
}

func TestUpgradeNodeTaintingProcessor_Process(t *testing.T) {
	n1 := setVersion(setLabel(test.BuildTestNode("node1", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	n2 := setVersion(setLabel(test.BuildTestNode("node2", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.1")
	nStandardLowerVersion := setVersion(test.BuildTestNode("node-standard-lower-version", 100, 0), "1.24.0")

	fakeClient := buildFakeClient(t, n2, n1, nStandardLowerVersion)

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	cp := &gke.GkeCloudProviderMock{}
	ctx := &ca_context.AutoscalingContext{
		ClusterSnapshot: snapshot,
		CloudProvider:   cp,
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			ClientSet: fakeClient,
		},
	}

	assert.NoError(t, snapshot.SetClusterState(t.Context(), []*v1.Node{n1, n2, nStandardLowerVersion}, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot()))
	cp.On("GetClusterVersion").Return("1.24.1")
	cp.On("GetEmulatedClusterVersion").Return("")
	cp.On("GetTargetNodeVersion").Return("")
	cp.On("IsAutopilotEnabled").Return(true)
	edpProcessor := NewUpgradeNodeTaintingProcessor(10)
	err := edpProcessor.Process(t.Context(), ctx, nil, time.Now())
	assert.NoError(t, err)

	assert.Equal(t, 1, len(getNode(t, fakeClient, "node1").Spec.Taints))
	assert.Equal(t, *notTargetGkeVersionTaint, getNode(t, fakeClient, "node1").Spec.Taints[0])
	assert.Equal(t, 0, len(getNode(t, fakeClient, "node2").Spec.Taints))
	assert.Equal(t, 0, len(getNode(t, fakeClient, "node-standard-lower-version").Spec.Taints))
}

func TestUpgradeNodeTaintingProcessor_ProcessStandardCluster(t *testing.T) {
	// Both nodes carry the EDP label and are on a lower version, but only
	// nManaged belongs to an Autopilot-managed node pool.
	nManaged := setVersion(setLabel(test.BuildTestNode("node-managed", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	nUnmanaged := setVersion(setLabel(test.BuildTestNode("node-unmanaged", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	managedMig := gke.NewTestGkeMigBuilder().SetGceRefName("managed").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{AutopilotManaged: true}).Build()
	unmanagedMig := gke.NewTestGkeMigBuilder().SetGceRefName("unmanaged").SetExist(true).Build()

	fakeClient := buildFakeClient(t, nManaged, nUnmanaged)

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	cp := &gke.GkeCloudProviderMock{}
	ctx := &ca_context.AutoscalingContext{
		ClusterSnapshot: snapshot,
		CloudProvider:   cp,
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			ClientSet: fakeClient,
		},
	}

	assert.NoError(t, snapshot.SetClusterState(t.Context(), []*v1.Node{nManaged, nUnmanaged}, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot()))
	cp.On("GetClusterVersion").Return("1.24.1")
	cp.On("GetEmulatedClusterVersion").Return("")
	cp.On("GetTargetNodeVersion").Return("")
	cp.On("IsAutopilotEnabled").Return(false)
	cp.On("GkeMigForNode", mock.MatchedBy(func(n *v1.Node) bool { return n.Name == nManaged.Name })).Return(managedMig, nil)
	cp.On("GkeMigForNode", mock.MatchedBy(func(n *v1.Node) bool { return n.Name == nUnmanaged.Name })).Return(unmanagedMig, nil)
	edpProcessor := NewUpgradeNodeTaintingProcessor(10)
	err := edpProcessor.Process(t.Context(), ctx, nil, time.Now())
	assert.NoError(t, err)

	assert.Equal(t, 1, len(getNode(t, fakeClient, "node-managed").Spec.Taints))
	assert.Equal(t, *notTargetGkeVersionTaint, getNode(t, fakeClient, "node-managed").Spec.Taints[0])
	assert.Equal(t, 0, len(getNode(t, fakeClient, "node-unmanaged").Spec.Taints))
}

func TestUpgradeNodeTaintingProcessor_TargetNodeVersion(t *testing.T) {
	nAtTarget := setVersion(setLabel(test.BuildTestNode("node-at-target", 100, 0), labels.ExtendedDurationPodsLabel), "1.24.0")
	nBelowTarget := setVersion(setLabel(test.BuildTestNode("node-below-target", 100, 0), labels.ExtendedDurationPodsLabel), "1.23.9")
	managedMig := gke.NewTestGkeMigBuilder().SetGceRefName("managed").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{AutopilotManaged: true}).Build()

	fakeClient := buildFakeClient(t, nAtTarget, nBelowTarget)

	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	cp := &gke.GkeCloudProviderMock{}
	ctx := &ca_context.AutoscalingContext{
		ClusterSnapshot: snapshot,
		CloudProvider:   cp,
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			ClientSet: fakeClient,
		},
	}

	assert.NoError(t, snapshot.SetClusterState(t.Context(), []*v1.Node{nAtTarget, nBelowTarget}, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot()))
	cp.On("GetClusterVersion").Return("1.24.1")
	cp.On("GetEmulatedClusterVersion").Return("")
	cp.On("GetTargetNodeVersion").Return("1.24.0")
	cp.On("IsAutopilotEnabled").Return(false)
	cp.On("GkeMigForNode", mock.MatchedBy(func(n *v1.Node) bool { return n.Name == nBelowTarget.Name })).Return(managedMig, nil)

	edpProcessor := NewUpgradeNodeTaintingProcessor(10)
	err := edpProcessor.Process(t.Context(), ctx, nil, time.Now())
	assert.NoError(t, err)

	assert.Empty(t, getNode(t, fakeClient, "node-at-target").Spec.Taints)
	assert.Equal(t, []v1.Taint{*notTargetGkeVersionTaint}, getNode(t, fakeClient, "node-below-target").Spec.Taints)
}

func setTaint(node *v1.Node, taint *v1.Taint) *v1.Node {
	node.Spec.Taints = append(node.Spec.Taints, *taint)
	return node
}

func buildFakeClient(t *testing.T, nodes ...*v1.Node) *fake.Clientset {
	t.Helper()
	fakeClient := fake.NewSimpleClientset()

	for _, node := range nodes {
		_, err := fakeClient.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
		assert.NoError(t, err)
	}

	return fakeClient
}

func getNode(t *testing.T, client kube_client.Interface, name string) *v1.Node {
	t.Helper()
	node, err := client.CoreV1().Nodes().Get(context.TODO(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Failed to retrieve node %v: %v", name, err)
	}
	return node
}
