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

package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestHasRunningCustomerPods(t *testing.T) {
	const nodeName = "node-1"
	classifier := systempods.NewClassifier([]string{metav1.NamespaceSystem, "gmp-system"})
	boundTo := func(pod *v1.Pod, nodeName string) *v1.Pod {
		pod.Spec.NodeName = nodeName
		return pod
	}
	userPod := func(name string) *v1.Pod {
		return test.BuildTestPod(name, 100, 100)
	}
	systemPod := func(name, namespace string) *v1.Pod {
		return test.BuildTestPod(name, 100, 100, test.WithNamespace(namespace))
	}
	dsPod := func(name string) *v1.Pod {
		return test.BuildTestPod(name, 100, 100, test.WithDSController())
	}
	lookaheadPod := func(name string) *v1.Pod {
		return lookaheadbuffer.BuildTestLookaheadPod("", 100, 100, machinetypes.EK.Name(), lookaheadbuffer.WithName(name))
	}
	testCases := []struct {
		name     string
		pods     []*v1.Pod
		expected bool
	}{
		{
			name:     "no pods",
			pods:     []*v1.Pod{},
			expected: false,
		},
		{
			name: "lookahead pod only",
			pods: []*v1.Pod{
				lookaheadPod("la-pod-1"),
			},
			expected: false,
		},
		{
			name: "lookahead pod bound to the node",
			pods: []*v1.Pod{
				boundTo(lookaheadPod("la-pod-1"), nodeName),
			},
			expected: false,
		},
		{
			name: "kube-system pod bound to the node",
			pods: []*v1.Pod{
				boundTo(systemPod("sys-pod-1", metav1.NamespaceSystem), nodeName),
			},
			expected: false,
		},
		{
			name: "configured_system_namespace_pod_bound_to_node",
			pods: []*v1.Pod{
				boundTo(systemPod("gmp-pod-1", "gmp-system"), nodeName),
			},
			expected: false,
		},
		{
			name: "daemonset_pod_bound_to_node",
			pods: []*v1.Pod{
				boundTo(dsPod("ds-pod-1"), nodeName),
			},
			expected: false,
		},
		{
			name: "user pod bound to the node",
			pods: []*v1.Pod{
				boundTo(userPod("pod-1"), nodeName),
			},
			expected: true,
		},
		{
			name: "user pod placed only by simulation",
			pods: []*v1.Pod{
				userPod("pod-1"),
			},
			expected: false,
		},
		{
			name: "user pod bound to a different node",
			pods: []*v1.Pod{
				boundTo(userPod("pod-1"), "other-node"),
			},
			expected: false,
		},
		{
			name: "lookahead pod and simulated user pod",
			pods: []*v1.Pod{
				lookaheadPod("la-pod-1"),
				userPod("pod-1"),
			},
			expected: false,
		},
		{
			name: "lookahead pod and bound user pod",
			pods: []*v1.Pod{
				lookaheadPod("la-pod-1"),
				boundTo(userPod("pod-1"), nodeName),
			},
			expected: true,
		},
		{
			name: "simulated and bound user pods",
			pods: []*v1.Pod{
				userPod("pod-1"),
				boundTo(userPod("pod-2"), nodeName),
			},
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			node := test.BuildTestNode(nodeName, 1000, 1000)
			nodeInfo := framework.NewTestNodeInfo(node, tc.pods...)

			actual := HasRunningCustomerPods(nodeInfo, classifier)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestHasRunningCustomerPodsWithoutNode(t *testing.T) {
	classifier := systempods.NewClassifier([]string{metav1.NamespaceSystem})
	assert.False(t, HasRunningCustomerPods(nil, classifier), "nil node info")
	assert.False(t, HasRunningCustomerPods(framework.NewNodeInfo(nil, nil), classifier), "node info without node")
}
