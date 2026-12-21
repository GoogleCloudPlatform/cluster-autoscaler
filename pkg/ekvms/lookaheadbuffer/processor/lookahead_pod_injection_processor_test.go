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
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	appsv1 "k8s.io/api/apps/v1"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apilabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	v1 "k8s.io/client-go/listers/apps/v1"

	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	lookaheadbuffer_strategy "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size/calculator"

	calculator_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size/calculator/test"

	ekvms_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"

	schedulermetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	taintutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestPodRequestsPerWorkloadID(t *testing.T) {
	allFamilies := map[string]bool{
		machinetypes.EK.Name():  true,
		machinetypes.E4A.Name(): true,
		machinetypes.E4.Name():  true,
	}

	testCases := []struct {
		desc                         string
		nodeInfos                    []*framework.NodeInfo
		ignoredTaints                []string
		crds                         []crd.CRD
		machineFamiliesWithLAEnabled map[string]bool
		expectedResourcesPerWID      map[string]map[string]apiv1.ResourceList
	}{
		{
			desc:                         "No nodes",
			nodeInfos:                    []*framework.NodeInfo{},
			machineFamiliesWithLAEnabled: allFamilies,
			expectedResourcesPerWID:      map[string]map[string]apiv1.ResourceList{},
		},
		{
			desc: "Pods on non-resizable nodes are ignored",
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.EkNode32("node-1", 1000, 1000),
					test.BuildTestPod("pod-1", 1000, 1*size.GiB),
				),
				framework.NewTestNodeInfo(
					test.BuildTestNode("node-2", 2000, 2000),
					test.BuildTestPod("pod-1", 1000, 1*size.GiB),
				),
				framework.NewTestNodeInfo(
					node32WithWorkloadSeparation(machinetypes.EK.Name(), "node-3", 1000, 1000),
					test.BuildTestPod("pod-1", 1000, 1*size.GiB),
				),
			},
			machineFamiliesWithLAEnabled: allFamilies,
			expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
				machinetypes.EK.Name(): {
					"": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
					},
					"NoSchedule:workload-separation:yes": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
					},
				},
			},
		},
		{
			desc: "System pods are not considered",
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.EkNode32("node-1", 1000, 1000),
					lookaheadbuffer.BuildTestLookaheadPod("la-pod-1", 1000, 1*size.GiB, machinetypes.EK.Name()),
					test.BuildTestPod("system-pod-1", 1000, 1*size.GiB, func(p *apiv1.Pod) { p.Namespace = metav1.NamespaceSystem }),
				),
			},
			machineFamiliesWithLAEnabled: allFamilies,
			expectedResourcesPerWID:      map[string]map[string]apiv1.ResourceList{},
		},
		{
			desc: "Multiple nodes with different machine families",
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.EkNode32("ek-node-1", 1000, 1000),
					test.BuildTestPod("pod-1", 1000, 1*size.GiB),
				),
				framework.NewTestNodeInfo(
					node32WithWorkloadSeparation(machinetypes.EK.Name(), "ek-node-2", 2000, 2000),
					test.BuildTestPod("pod-2", 2000, 2*size.GiB),
				),
				framework.NewTestNodeInfo(
					ekvms_test.E4aNode32("e4a-node-1", 1000, 1000),
					test.BuildTestPod("pod-3", 1000, 1*size.GiB),
				),
				framework.NewTestNodeInfo(
					ekvms_test.E4Node32("e4-node-1", 4000, 4000),
					test.BuildTestPod("pod-4", 4000, 4*size.GiB),
				),
			},
			machineFamiliesWithLAEnabled: allFamilies,
			expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
				machinetypes.EK.Name(): {
					"": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
					},
					"NoSchedule:workload-separation:yes": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(2000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(2*size.GiB, resource.DecimalSI),
					},
				},
				machinetypes.E4A.Name(): {
					"": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
					},
				},
				machinetypes.E4.Name(): {
					"": {
						apiv1.ResourceCPU:    *resource.NewMilliQuantity(4000, resource.DecimalSI),
						apiv1.ResourceMemory: *resource.NewQuantity(4*size.GiB, resource.DecimalSI),
					},
				},
			},
		},
	}

	for _, family := range []string{machinetypes.EK.Name(), machinetypes.E4A.Name(), machinetypes.E4.Name()} {
		testCases = append(testCases, []struct {
			desc                         string
			nodeInfos                    []*framework.NodeInfo
			ignoredTaints                []string
			crds                         []crd.CRD
			machineFamiliesWithLAEnabled map[string]bool
			expectedResourcesPerWID      map[string]map[string]apiv1.ResourceList
		}{
			{
				desc: fmt.Sprintf("%s: One default workload ID node", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
						test.BuildTestPod("pod-2", 2000, 2*size.GiB),
					),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(3000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(3*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: One default workload ID node with custom taint - skipped", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 1000, 1000)).WithTaint(apiv1.Taint{
							Key:    "user-taint",
							Value:  "true",
							Effect: apiv1.TaintEffectNoSchedule,
						}).Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
						test.BuildTestPod("pod-2", 2000, 2*size.GiB),
					),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID:      map[string]map[string]apiv1.ResourceList{},
			},
			{
				desc: fmt.Sprintf("%s: One default workload ID node with ignored taint", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 1000, 1000)).WithTaint(apiv1.Taint{
							Key:    "status-taint",
							Value:  "true",
							Effect: apiv1.TaintEffectNoSchedule,
						}).Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
				},
				ignoredTaints:                []string{"status-taint"},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: One workload separated node", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB)),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"NoSchedule:workload-separation:yes": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: Multiple nodes", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-1", 2000, 2000),
						test.BuildTestPod("pod-2", 2000, 2*size.GiB),
					),
					framework.NewTestNodeInfo(
						node8(family, "node-2", 4000, 4000),
						test.BuildTestPod("pod-1", 4000, 4*size.GiB),
					),
					framework.NewTestNodeInfo(
						node8WithWorkloadSeparation(family, "node-1", 8000, 8000),
						test.BuildTestPod("pod-1", 8000, 8*size.GiB),
					),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(5000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(5*size.GiB, resource.DecimalSI),
						},
						"NoSchedule:workload-separation:yes": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(10000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(10*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: Autopilot compute class nodes", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 2000, 2000)).WithTaint(apiv1.Taint{
						Key:    gkelabels.ComputeClassLabel,
						Value:  "autopilot",
						Effect: apiv1.TaintEffectNoSchedule,
					}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 2000, 2*size.GiB),
					),
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node8(family, "node-2", 1000, 1000)).WithTaint(apiv1.Taint{
						Key:    gkelabels.ComputeClassLabel,
						Value:  "autopilot-spot", // Pods on autopilot-spot Compute Class aren't eligible for lookahead.
						Effect: apiv1.TaintEffectNoSchedule,
					}).WithLabel(gkelabels.ComputeClassLabel, "autopilot-spot").Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
				},
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
					crd.NewTestCrd(
						crd.WithName("autopilot-spot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose")), rules.WithSpotRule(ptr.To(true))),
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"NoSchedule:cloud.google.com/compute-class:autopilot": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(2000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(2*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: Autopilot-arm compute class nodes", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 2000, 2000)).WithTaint(apiv1.Taint{
						Key:    gkelabels.ComputeClassLabel,
						Value:  "autopilot-arm",
						Effect: apiv1.TaintEffectNoSchedule,
					}).WithLabel(gkelabels.ComputeClassLabel, "autopilot-arm").Build(),
						test.BuildTestPod("pod-1", 2000, 2*size.GiB),
					),
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node8(family, "node-2", 1000, 1000)).WithTaint(apiv1.Taint{
						Key:    gkelabels.ComputeClassLabel,
						Value:  "autopilot-arm-spot", // Pods on autopilot-spot Compute Class aren't eligible for lookahead.
						Effect: apiv1.TaintEffectNoSchedule,
					}).WithLabel(gkelabels.ComputeClassLabel, "autopilot-arm-spot").Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
				},
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot-arm"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose-arm"))),
						})),
					crd.NewTestCrd(
						crd.WithName("autopilot-arm-spot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose-arm")), rules.WithSpotRule(ptr.To(true))),
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose-arm"))),
						})),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"NoSchedule:cloud.google.com/compute-class:autopilot-arm": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(2000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(2*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: Can combine workload separation and CCC", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 1000, 1000)).
						WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).
						WithLabel(gkelabels.ComputeClassLabel, "autopilot").
						WithTaint(apiv1.Taint{
							Key:    "workload-separation",
							Value:  "yes",
							Effect: apiv1.TaintEffectNoSchedule,
						}).
						WithLabel("workload-separation", "yes").Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
				},
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"NoSchedule:cloud.google.com/compute-class:autopilot,NoSchedule:workload-separation:yes": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: autopilot managed node taint doesn't prevent lookahead", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(ekvms_test.NewNodeBuilderFromNode(node32(family, "node-1", 1000, 1000)).
						WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).
						WithLabel(gkelabels.ComputeClassLabel, "autopilot").
						WithTaint(apiv1.Taint{
							Key:    "cloud.google.com/autopilot-managed-node",
							Value:  "true",
							Effect: apiv1.TaintEffectNoSchedule,
						}).
						WithLabel("cloud.google.com/autopilot-managed-node", "true").Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
					),
				},
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID: map[string]map[string]apiv1.ResourceList{
					family: {
						"NoSchedule:cloud.google.com/autopilot-managed-node:true,NoSchedule:cloud.google.com/compute-class:autopilot": {
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(1*size.GiB, resource.DecimalSI),
						},
					},
				},
			},
			{
				desc: fmt.Sprintf("%s: spot node - skipped", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "spot", 32000, 128*size.GiB)).
							WithLabel(gkelabels.SpotLabel, gkelabels.PreemptionValue).Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
						test.BuildTestPod("pod-2", 2000, 2*size.GiB),
					),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID:      map[string]map[string]apiv1.ResourceList{},
			},
			{
				desc: fmt.Sprintf("%s: preemptible node - skipped", family),
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "spot", 32000, 128*size.GiB)).
							WithLabel(gkelabels.PreemptibleLabel, gkelabels.PreemptionValue).Build(),
						test.BuildTestPod("pod-1", 1000, 1*size.GiB),
						test.BuildTestPod("pod-2", 2000, 2*size.GiB),
					),
				},
				machineFamiliesWithLAEnabled: map[string]bool{family: true},
				expectedResourcesPerWID:      map[string]map[string]apiv1.ResourceList{},
			},
		}...)
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			cccLister := lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
			mcp := machinetypes.NewMachineConfigProvider(nil)
			cp := &fakeCloudProvider{mcp: mcp}
			p := NewLookaheadPodInjectionProcessor(PodInjectionConfig{
				Limiter:              &mockWorkloadSeparationLimiter{limit: 10},
				CloudProvider:        cp,
				SystemPodsClassifier: systempods.NewClassifier([]string{"kube-system"}),
				CCCLister:            cccLister,
				Calculator:           calculator_test.NewWithProvider(mcp),
			})
			callsAfterInit := cp.calls
			taintsConfig := newTaintsConfig(tc.ignoredTaints)
			enabledStrategies := make(map[string]lookaheadbuffer_strategy.LookaheadPodStrategy, len(tc.machineFamiliesWithLAEnabled))
			for family, enabled := range tc.machineFamiliesWithLAEnabled {
				if enabled {
					enabledStrategies[family] = lookaheadbuffer_strategy.LookaheadPodStrategy{Status: lookaheadbuffer_strategy.Enabled}
				}
			}
			cxWorkloadRequest := p.podRequestsPerMachineFamilyPerWorkloadID(tc.nodeInfos, &taintsConfig, enabledStrategies)
			assert.Equal(t, tc.expectedResourcesPerWID, cxWorkloadRequest)
			assert.Greater(t, cp.calls, callsAfterInit)
		})
	}
}

func TestSumUserPodRequests(t *testing.T) {
	classifier := systempods.NewClassifier([]string{"kube-system"})
	tests := []struct {
		name     string
		nodeInfo *framework.NodeInfo
		want     apiv1.ResourceList
	}{
		{
			name:     "no pods",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000)),
			want:     apiv1.ResourceList{},
		},
		{
			name: "only system pods",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000, func(p *apiv1.Pod) { p.Namespace = "kube-system" })),
			want: apiv1.ResourceList{},
		},
		{
			name: "default namespace pods",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000)),
			want: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(1000, resource.DecimalSI),
			},
		},
		{
			name: "non-system custom namespace",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000, func(p *apiv1.Pod) { p.Namespace = "custom-namespace" })),
			want: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(1000, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(1000, resource.DecimalSI),
			},
		},
		{
			name: "mixed pods",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000, func(p *apiv1.Pod) { p.Namespace = "kube-system" }),
				test.BuildTestPod("pod-2", 500, 500)),
			want: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(500, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(500, resource.DecimalSI),
			},
		},
		{
			name: "only daemonset pods",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000, test.WithDSController())),
			want: apiv1.ResourceList{},
		},
		{
			name: "daemonset pods are not considered",
			nodeInfo: framework.NewTestNodeInfo(test.BuildTestNode("node-1", 1000, 1000),
				test.BuildTestPod("pod-1", 1000, 1000, test.WithDSController()),
				test.BuildTestPod("pod-2", 500, 500)),
			want: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(500, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(500, resource.DecimalSI),
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := sumUserPodRequests(tc.nodeInfo, classifier)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCreateLookaheadPodsForWorkloadID(t *testing.T) {
	// Under fakeCalculator, ToAllocatable returns 3/4 of max resizable VM capacity:
	// ek-standard-32 / e4a-standard-32 / e4-standard-32 (32 vCPU, 128 GiB) -> 24000m CPU, 96 GiB memory.
	onePodReq := apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI)}
	twoPodReq := apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewMilliQuantity(64000, resource.DecimalSI)}

	tests := []struct {
		name              string
		machineFamily     string
		workloadID        string
		requests          apiv1.ResourceList
		dsClampingEnabled bool
		podRequests       apiv1.ResourceList
		daemonsets        []*appsv1.DaemonSet
		dsListErr         error
		want              []*apiv1.Pod
		wantErr           bool
	}{
		{
			name:       "no lookahead pods",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(0, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{},
			want:       []*apiv1.Pod{},
		},
		{
			name:       "no lookahead pods - daemonsets are not listed",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(0, resource.DecimalSI),
			},
			dsListErr: errors.New("error listing daemonsets"),
			want:      []*apiv1.Pod{},
		},
		{
			name:       "lookahead pod",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, machinetypes.EK.Name()),
			},
		},
		{
			name:       "daemonset requests subtracted from lookahead pod",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 1, 100, 100, nil),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 900, 900, machinetypes.EK.Name()),
			},
		},
		{
			name:       "daemonset requests greater than lookahead pod",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 1, 2000, 2000, nil), // Greater than lookahead.
			},
			want: []*apiv1.Pod{},
		},
		{
			name:       "daemonset with multiple containers",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 2, 100, 100, nil),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 800, 800, machinetypes.EK.Name()),
			},
		},
		{
			name:       "multiple daemonsets",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 1, 100, 100, nil),
				newDaemonSet("ds-2", 1, 200, 200, nil),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 700, 700, machinetypes.EK.Name()),
			},
		},
		{
			name:       "error listing daemonsets",
			workloadID: "",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{},
			dsListErr:  errors.New("error listing daemonsets"),
			wantErr:    true,
		},
		{
			name:       "daemonset doesn't apply to workload separated lookahead",
			workloadID: "NoSchedule:workload-separation:yes",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 1, 100, 100, nil),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, machinetypes.EK.Name()),
			},
		},
		{
			name:       "daemonset with wildcard toleration",
			workloadID: "NoSchedule:workload-separation:yes",
			requests: apiv1.ResourceList{
				apiv1.ResourceCPU: *resource.NewMilliQuantity(32000, resource.DecimalSI),
			},
			daemonsets: []*appsv1.DaemonSet{
				withToleration(newDaemonSet("ds-1", 1, 100, 100, nil), apiv1.Toleration{Operator: apiv1.TolerationOpExists, Effect: apiv1.TaintEffectNoSchedule}),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 900, 900, machinetypes.EK.Name()),
			},
		},
		{
			name:              "clamping: daemonset within headroom preserves full lookahead pod",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("6000m"), apiv1.ResourceMemory: resource.MustParse("24Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 2000, 4*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 6000, 24*size.GiB, machinetypes.EK.Name())},
		},
		{
			name:              "clamping: daemonset larger than small lookahead pod preserves full lookahead pod",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2000m"), apiv1.ResourceMemory: resource.MustParse("8Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 4000, 12*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 2000, 8*size.GiB, machinetypes.EK.Name())},
		},
		{
			name:              "clamping: clamps CPU only when CPU exceeds remaining headroom",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("22000m"), apiv1.ResourceMemory: resource.MustParse("40Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 4000, 10*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 20000, 40*size.GiB, machinetypes.EK.Name())},
		},
		{
			name:              "clamping: clamps memory only when memory exceeds remaining headroom",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("10000m"), apiv1.ResourceMemory: resource.MustParse("90Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 2000, 16*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 10000, 80*size.GiB, machinetypes.EK.Name())},
		},
		{
			name:              "clamping: clamps both CPU and memory across multiple lookahead pods",
			requests:          twoPodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("22000m"), apiv1.ResourceMemory: resource.MustParse("90Gi")},
			daemonsets: []*appsv1.DaemonSet{
				newDaemonSet("ds-1", 2, 1500, 5*size.GiB, nil),
				newDaemonSet("ds-2", 1, 1000, 6*size.GiB, nil),
			},
			want: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 20000, 80*size.GiB, machinetypes.EK.Name(), lookaheadbuffer.WithPosition(0)),
				lookaheadbuffer.BuildTestLookaheadPod("", 20000, 80*size.GiB, machinetypes.EK.Name(), lookaheadbuffer.WithPosition(1)),
			},
		},
		{
			name:              "clamping: skips lookahead pods when daemonsets exhaust allocatable CPU",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2000m"), apiv1.ResourceMemory: resource.MustParse("8Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 24000, 4*size.GiB, nil)},
			want:              []*apiv1.Pod{},
		},
		{
			name:              "clamping: skips lookahead pods when daemonsets exceed allocatable memory",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2000m"), apiv1.ResourceMemory: resource.MustParse("8Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 2000, 100*size.GiB, nil)},
			want:              []*apiv1.Pod{},
		},
		{
			name:              "clamping: CPU-only lookahead pod clamps CPU without dropping pod",
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("22000m")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 4000, 8*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 20000, 0, machinetypes.EK.Name())},
		},
		{
			name:              "clamping: clamps E4A lookahead against E4A max node allocatable",
			machineFamily:     machinetypes.E4A.Name(),
			requests:          onePodReq,
			dsClampingEnabled: true,
			podRequests:       apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("22000m"), apiv1.ResourceMemory: resource.MustParse("90Gi")},
			daemonsets:        []*appsv1.DaemonSet{newDaemonSet("ds-1", 1, 4000, 16*size.GiB, nil)},
			want:              []*apiv1.Pod{lookaheadbuffer.BuildTestLookaheadPod("", 20000, 80*size.GiB, machinetypes.E4A.Name())},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			family := tt.machineFamily
			if family == "" {
				family = machinetypes.EK.Name()
			}
			daemonSetLister := &mockDSLister{}
			daemonSetLister.On("List", apilabels.Everything()).Return(tt.daemonsets, tt.dsListErr)
			ctx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					ListerRegistry: kubernetes.NewListerRegistry(nil, nil, nil, nil, daemonSetLister, nil, nil, nil, nil),
				},
			}

			var optionsTracker *tracking.OptionsTracker
			if tt.dsClampingEnabled {
				optionsTracker = tracking.StaticOptionsTracker(options.AutoscalingOptions{
					InternalOptions: options.InternalOptions{LookaheadDaemonSetClampingEnabled: true},
				})
			}

			mcp := machinetypes.NewMachineConfigProvider(nil)
			calculator := calculator_test.NewWithProvider(mcp)
			p := NewLookaheadPodInjectionProcessor(PodInjectionConfig{
				PodProvider:    &fakeLookaheadPodProvider{podRequests: tt.podRequests},
				CloudProvider:  &fakeCloudProvider{mcp: mcp},
				Calculator:     calculator,
				OptionsTracker: optionsTracker,
			})
			got, err := p.createLookaheadPodsForWorkloadID(ctx, podOptions{
				workloadID:    tt.workloadID,
				requests:      tt.requests,
				machineFamily: family,
				multiplier:    1.0,
			})
			if tt.wantErr {
				assert.Error(t, err)
				return
			} else {
				assert.NoError(t, err)
			}

			assert.ElementsMatch(t, got, tt.want)
		})
	}
}

func TestProcess(t *testing.T) {
	schedulermetrics.Register()

	testCases := []struct {
		desc                    string
		launchStatus            lookaheadbuffer_strategy.Status
		launchStatusByFamily    map[string]lookaheadbuffer_strategy.Status
		activityAwareConfig     *lookaheadbuffer_strategy.ActivityAwareConfig
		dsClampingEnabled       bool
		maxWorkloadSeparations  int
		crds                    []crd.CRD
		nodeInfos               []*framework.NodeInfo
		unschedulablePods       []*apiv1.Pod
		daemonSets              []*appsv1.DaemonSet
		fetchingDaemonSetsErr   error
		lookaheadChurnTracker   lookaheadChurnTracker
		emptyClusterEligibility EmptyClusterEligibility
		wantActivityCalls       []map[string]map[string]apiv1.ResourceList
		wantDecay               *decayExpectation
		expectedPods            []*apiv1.Pod
		expectedErr             bool
	}{
		{
			desc:                   "No nodes",
			launchStatus:           lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations: 10,
			nodeInfos:              []*framework.NodeInfo{},
			unschedulablePods:      []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			wantActivityCalls:      []map[string]map[string]apiv1.ResourceList{{}},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			// Zero maxWorkloadSeparations (CLI default) verifies default-workload ("") passes the limiter while non-empty workload IDs obey it.
			desc:                    "Empty cluster - eligible default workload passes limit 0",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations:  0,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{ok: true},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			wantActivityCalls: []map[string]map[string]apiv1.ResourceList{
				{machinetypes.EK.Name(): {"": {}}},
			},
			expectedPods: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, machinetypes.EK.Name()),
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                    "Empty cluster - eligible non-default workload within limit",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations:  1,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{workloadID: autopilotManagedNodeWorkloadID, ok: true},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod(autopilotManagedNodeWorkloadID, 1000, 1000, machinetypes.EK.Name()),
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                    "Empty cluster - eligible non-default workload exceeds limit 0",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations:  0,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{workloadID: autopilotManagedNodeWorkloadID, ok: true},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                    "Empty cluster - ineligible",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{ok: false},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                    "Empty cluster - backed off by churn tracker",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{ok: true},
			lookaheadChurnTracker:   &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{machinetypes.EK.Name(): {"": true}}},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                    "Empty cluster - existing user requests skip empty cluster injection",
			launchStatus:            lookaheadbuffer_strategy.Enabled,
			emptyClusterEligibility: &fakeEmptyClusterEligibility{ok: true},
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					node32WithWorkloadSeparation(machinetypes.EK.Name(), "node-1", 1000, 1000),
					test.BuildTestPod("user-pod", 100, 100),
				),
			},
			unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:         "Empty cluster - EK lookahead disabled while E4 enabled",
			launchStatus: lookaheadbuffer_strategy.Disabled,
			launchStatusByFamily: map[string]lookaheadbuffer_strategy.Status{
				machinetypes.E4.Name(): lookaheadbuffer_strategy.Enabled,
			},
			emptyClusterEligibility: &fakeEmptyClusterEligibility{ok: true},
			unschedulablePods:       []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                   "Non-resizable nodes",
			launchStatus:           lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations: 10,
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					test.BuildTestNode("node-1", 2000, 2000),
					test.BuildTestPod("pod-1", 2000, 100)),
				framework.NewTestNodeInfo(
					test.BuildTestNode("node-2", 2000, 2000),
					test.BuildTestPod("pod-1", 2000, 100)),
			},
			unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                   "Multiple machine families - EK in default workload ID and E4A with workload separation",
			launchStatus:           lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations: 10,
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					node32(machinetypes.EK.Name(), "node-1", 1000, 1000),
					test.BuildTestPod("pod-1", 32000, 100)),
				framework.NewTestNodeInfo(
					node32WithWorkloadSeparation(machinetypes.E4A.Name(), "node-2", 1000, 1000),
					test.BuildTestPod("pod-2", 32000, 100)),
			},
			unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, machinetypes.EK.Name()),
				lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, machinetypes.E4A.Name()),
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                   "Multiple machine families - EK, E4A, E4 with CCC, workload separation, and non-resizable nodes",
			launchStatus:           lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations: 10,
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("autopilot"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithAutopilotManaged(),
					crd.WithRules([]rules.Rule{
						rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
					})),
			},
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					node32(machinetypes.EK.Name(), "node-1", 1000, 1000),
					test.BuildTestPod("pod-1", 32000, 100)),
				framework.NewTestNodeInfo(
					node32WithWorkloadSeparation(machinetypes.E4A.Name(), "node-2", 1000, 1000),
					test.BuildTestPod("pod-2", 32000, 100)),
				framework.NewTestNodeInfo(
					ekvms_test.NewNodeBuilderFromNode(node32(machinetypes.E4.Name(), "node-3", 1000, 1000)).WithTaint(apiv1.Taint{
						Key:    gkelabels.ComputeClassLabel,
						Value:  "autopilot",
						Effect: apiv1.TaintEffectNoSchedule,
					}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
					test.BuildTestPod("pod-3", 32000, 100)),
				framework.NewTestNodeInfo(
					test.BuildTestNode("node-4", 2000, 2000),
					test.BuildTestPod("pod-4", 2000, 100)),
			},
			unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, machinetypes.EK.Name()),
				lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, machinetypes.E4A.Name()),
				lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, machinetypes.E4.Name()),
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
		{
			desc:                   "Multiple machine families - not enough requests on one family",
			launchStatus:           lookaheadbuffer_strategy.Enabled,
			maxWorkloadSeparations: 10,
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					node32(machinetypes.EK.Name(), "node-1", 1000, 1000),
					test.BuildTestPod("pod-1", 32000, 100)),
				framework.NewTestNodeInfo(
					node8(machinetypes.E4A.Name(), "node-2", 1000, 1000),
					test.BuildTestPod("pod-2", 8000, 100)),
			},
			unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
			expectedPods: []*apiv1.Pod{
				lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, machinetypes.EK.Name()),
				test.BuildTestPod("pod-1", 100, 100),
			},
		},
	}

	for _, family := range []string{machinetypes.EK.Name(), machinetypes.E4A.Name(), machinetypes.E4.Name()} {
		testCases = append(testCases, []struct {
			desc                    string
			launchStatus            lookaheadbuffer_strategy.Status
			launchStatusByFamily    map[string]lookaheadbuffer_strategy.Status
			activityAwareConfig     *lookaheadbuffer_strategy.ActivityAwareConfig
			dsClampingEnabled       bool
			maxWorkloadSeparations  int
			crds                    []crd.CRD
			nodeInfos               []*framework.NodeInfo
			unschedulablePods       []*apiv1.Pod
			daemonSets              []*appsv1.DaemonSet
			fetchingDaemonSetsErr   error
			lookaheadChurnTracker   lookaheadChurnTracker
			emptyClusterEligibility EmptyClusterEligibility
			wantActivityCalls       []map[string]map[string]apiv1.ResourceList
			wantDecay               *decayExpectation
			expectedPods            []*apiv1.Pod
			expectedErr             bool
		}{
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - Not enough %s pod requests for lookahead pods", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node8(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						test.BuildTestNode("node-2", 2000, 2000),
						test.BuildTestPod("pod-1", 8000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in two workload IDs - 32 %s CPUs per workload ID", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in two workload IDs - 32 %s CPUs per workload ID - only default chosen due to maxWorkloadSeparations limit", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 0,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in three workload IDs - limited to default and 1 extra workload separation", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 1,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-4", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(0)),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(1)),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				// The backed off workload separations are filtered out after the limiter, so the backed off top extra
				// workload separation is not backfilled by the next one.
				desc:                   fmt.Sprintf("%ss in three workload IDs - limited to default and 1 extra workload separation - backed off top workload separation is not backfilled", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 1,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				// three workload separations: default, "workload-separation", compute-class:autopilot
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-4", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{family: {"NoSchedule:cloud.google.com/compute-class:autopilot": true}}},
				activityAwareConfig:   &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true},
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				wantActivityCalls: []map[string]map[string]apiv1.ResourceList{
					{
						family: {
							"": {
								apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
								apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
							},
							"NoSchedule:workload-separation:yes": {
								apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
								apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
							},
							"NoSchedule:cloud.google.com/compute-class:autopilot": {
								apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
								apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
							},
						},
					},
				},
				wantDecay: &decayExpectation{
					multiplier: 0.67,
					wantLoadCalls: []map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
						{
							machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
						},
					},
					wantMultiplierCalls: []decayMultiplierCall{
						{
							machineFamily: family,
							strategy: lookaheadbuffer_strategy.LookaheadPodStrategy{
								Status:              lookaheadbuffer_strategy.Enabled,
								ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true},
							},
						},
					},
					wantPodMultipliers: map[string]float64{"": 0.67},
					wantReconcileCalls: []decayReconcileCall{
						{
							activeRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:workload-separation:yes": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							limitedRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							enabledStrategies: map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
								machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
								machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
								machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							},
						},
					},
				},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in two non-default workload IDs - limited to 1 and top is backed off - no lookahead pods injected while Reconcile gets active and limited requests", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 1,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				// Two non-default workload separations: "workload-separation" (32 CPU, dropped by limiter)
				// and compute-class:autopilot (64 CPU, kept by limiter then filtered out by churn backoff).
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-2", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{family: {"NoSchedule:cloud.google.com/compute-class:autopilot": true}}},
				activityAwareConfig:   &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true},
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				wantDecay: &decayExpectation{
					multiplier: 0.67,
					wantLoadCalls: []map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
						{
							machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
						},
					},
					wantReconcileCalls: []decayReconcileCall{
						{
							activeRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"NoSchedule:workload-separation:yes": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							limitedRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							enabledStrategies: map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
								machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
								machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
								machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled, ActivityAwareConfig: &lookaheadbuffer_strategy.ActivityAwareConfig{Enabled: true}},
							},
						},
					},
				},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in three workload IDs - limited to default and 1 extra workload separation - backed off workload separation dropped by the limiter has no effect", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 1,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				// three workload separations: default, "workload-separation", compute-class:autopilot
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-4", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{family: {"NoSchedule:workload-separation:yes": true}}},
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				wantDecay: &decayExpectation{
					multiplier: 1.0,
					wantLoadCalls: []map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
						{
							machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled},
							machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled},
							machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled},
						},
					},
					wantMultiplierCalls: []decayMultiplierCall{
						{
							machineFamily: family,
							strategy:      lookaheadbuffer_strategy.LookaheadPodStrategy{Status: lookaheadbuffer_strategy.Enabled},
						},
						{
							machineFamily: family,
							workloadID:    "NoSchedule:cloud.google.com/compute-class:autopilot",
							strategy:      lookaheadbuffer_strategy.LookaheadPodStrategy{Status: lookaheadbuffer_strategy.Enabled},
						},
					},
					wantPodMultipliers: map[string]float64{
						"": 1.0,
						"NoSchedule:cloud.google.com/compute-class:autopilot": 1.0,
					},
					// ActivityAwareConfig is nil (V2 strategy); Reconcile receives enabledStrategies so it prunes any stale decay state.
					wantReconcileCalls: []decayReconcileCall{
						{
							activeRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:workload-separation:yes": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							limitedRequests: map[string]map[string]apiv1.ResourceList{
								family: {
									"": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(32000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(100, resource.DecimalSI),
									},
									"NoSchedule:cloud.google.com/compute-class:autopilot": {
										apiv1.ResourceCPU:    *resource.NewMilliQuantity(64000, resource.DecimalSI),
										apiv1.ResourceMemory: *resource.NewQuantity(200, resource.DecimalSI),
									},
								},
							},
							enabledStrategies: map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{
								machinetypes.EK.Name():  {Status: lookaheadbuffer_strategy.Enabled},
								machinetypes.E4A.Name(): {Status: lookaheadbuffer_strategy.Enabled},
								machinetypes.E4.Name():  {Status: lookaheadbuffer_strategy.Enabled},
							},
						},
					},
				},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(0)),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(1)),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in three workload IDs - backed off default workload separation", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-4", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{family: {"": true}}},
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, family),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(0)),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:cloud.google.com/compute-class:autopilot", 1000, 1000, family, lookaheadbuffer.WithPosition(1)),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in three workload IDs - all workload separations backed off - no lookahead pods", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				crds: []crd.CRD{
					crd.NewTestCrd(
						crd.WithName("autopilot"),
						crd.WithLabel(gkelabels.ComputeClassLabel),
						crd.WithAutopilotManaged(),
						crd.WithRules([]rules.Rule{
							rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
						})),
				},
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-3", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						ekvms_test.NewNodeBuilderFromNode(node32(family, "node-4", 32000, 128*giBToKiB*size.KiB)).WithTaint(apiv1.Taint{
							Key:    gkelabels.ComputeClassLabel,
							Value:  "autopilot",
							Effect: apiv1.TaintEffectNoSchedule,
						}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{family: {"": true, "NoSchedule:workload-separation:yes": true, "NoSchedule:cloud.google.com/compute-class:autopilot": true}}},
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 %s CPUs per workload ID - Lookahead disabled", family, family),
				launchStatus:           lookaheadbuffer_strategy.Disabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				wantActivityCalls: []map[string]map[string]apiv1.ResourceList{{}},
				wantDecay: &decayExpectation{
					multiplier:         0.67,
					wantReconcileCalls: []decayReconcileCall{{}},
				},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 %s CPUs per workload ID - Status Unspecified", family, family),
				launchStatus:           lookaheadbuffer_strategy.Unspecified,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in two workload IDs - 32 %s CPUs per workload ID - DS with 2 containers each 200 mCPU 200 bytes", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				daemonSets: []*appsv1.DaemonSet{
					newDaemonSet("ds-1", 2, 200, 200, nil),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 600, 600, family),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 %s CPUs per workload ID - DS with 0 containers", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				daemonSets: []*appsv1.DaemonSet{
					newDaemonSet("ds-1", 0, 250, 200, nil),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 default %s CPUs - DS bigger than lookahead pod - no error", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				daemonSets: []*appsv1.DaemonSet{
					newDaemonSet("ds-1", 1, 2000, 2000, nil),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 default %s CPUs - DS bigger than lookahead pod with clamping enabled preserves lookahead pod", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				dsClampingEnabled:      true,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				daemonSets: []*appsv1.DaemonSet{
					newDaemonSet("ds-1", 1, 2000, 2000, nil),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss in one workload ID - 32 default %s CPUs - error during fetching daemonSets", family, family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
				},
				fetchingDaemonSetsErr: errors.New("error fetching daemonSets"),
				unschedulablePods:     []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
			{
				desc:                   fmt.Sprintf("%ss: Mixed nodes - 64 default CPUs", family),
				launchStatus:           lookaheadbuffer_strategy.Enabled,
				maxWorkloadSeparations: 10,
				nodeInfos: []*framework.NodeInfo{
					framework.NewTestNodeInfo(
						node32(family, "node-1", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node8(family, "node-2", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						node8(family, "node-3", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						node8(family, "node-4", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						node8(family, "node-5", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						node32WithWorkloadSeparation(family, "node-6", 1000, 1000),
						test.BuildTestPod("pod-1", 32000, 100)),
					framework.NewTestNodeInfo(
						node8WithWorkloadSeparation(family, "node-7", 1000, 1000),
						test.BuildTestPod("pod-1", 8000, 100)),
					framework.NewTestNodeInfo(
						test.BuildTestNode("node-8", 2000, 2000),
						test.BuildTestPod("pod-1", 2000, 100)),
				},
				unschedulablePods: []*apiv1.Pod{test.BuildTestPod("pod-1", 100, 100)},
				expectedPods: []*apiv1.Pod{
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family, lookaheadbuffer.WithPosition(0)),
					lookaheadbuffer.BuildTestLookaheadPod("", 1000, 1000, family, lookaheadbuffer.WithPosition(1)),
					lookaheadbuffer.BuildTestLookaheadPod("NoSchedule:workload-separation:yes", 1000, 1000, family),
					test.BuildTestPod("pod-1", 100, 100),
				},
			},
		}...)
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			snapshot, _, err := testsnapshot.NewTestSnapshotAndHandle()
			assert.NoError(t, err)
			if tc.nodeInfos != nil {
				for _, nodeInfo := range tc.nodeInfos {
					err := snapshot.AddNodeInfo(nodeInfo)
					if err != nil {
						t.Errorf("Failed to add NodeInfos to snapshot: %v", err)
					}
				}
			}

			daemonSetLister := &mockDSLister{}
			daemonSetLister.On("List", apilabels.Everything()).Return(tc.daemonSets, tc.fetchingDaemonSetsErr)
			ctx := &ca_context.AutoscalingContext{
				ClusterSnapshot: snapshot,
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					ListerRegistry: kubernetes.NewListerRegistry(nil, nil, nil, nil, daemonSetLister, nil, nil, nil, nil),
				},
			}

			laPodProvider := fakeLookaheadPodProvider{newClusterPods: 1}
			strategyProvider := &mockStrategyProvider{}
			for family, status := range tc.launchStatusByFamily {
				strategyProvider.On("Strategy", family).Return(lookaheadbuffer_strategy.LookaheadPodStrategy{
					Status:              status,
					ActivityAwareConfig: tc.activityAwareConfig,
				}, nil)
			}
			strategyProvider.On("Strategy", mock.Anything).Return(lookaheadbuffer_strategy.LookaheadPodStrategy{
				Status:              tc.launchStatus,
				ActivityAwareConfig: tc.activityAwareConfig,
			}, nil)

			metrics := &mockMetrics{}
			metrics.On("UpdateLookaheadPodsCount", mock.Anything).Once()

			cccLister := lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
			mcp := machinetypes.NewMachineConfigProvider(nil)
			cp := &fakeCloudProvider{mcp: mcp}
			optionsTracker := tracking.StaticOptionsTracker(options.AutoscalingOptions{
				InternalOptions: options.InternalOptions{LookaheadDaemonSetClampingEnabled: tc.dsClampingEnabled},
			})
			cfg := PodInjectionConfig{
				PodProvider:             &laPodProvider,
				StrategyProvider:        strategyProvider,
				Limiter:                 &mockWorkloadSeparationLimiter{limit: tc.maxWorkloadSeparations},
				CloudProvider:           cp,
				SystemPodsClassifier:    systempods.NewClassifier([]string{"kube-system"}),
				CCCLister:               cccLister,
				Calculator:              calculator_test.NewWithProvider(mcp),
				Metrics:                 metrics,
				ChurnTracker:            tc.lookaheadChurnTracker,
				EmptyClusterEligibility: tc.emptyClusterEligibility,
				OptionsTracker:          optionsTracker,
			}
			var tracker *fakeActivityTracker
			if tc.wantActivityCalls != nil {
				tracker = &fakeActivityTracker{}
				cfg.ActivityTracker = tracker
			}
			var decayCtrl *fakeDecayController
			if tc.wantDecay != nil {
				decayCtrl = &fakeDecayController{multiplier: tc.wantDecay.multiplier}
				cfg.DecayController = decayCtrl
			}
			p := NewLookaheadPodInjectionProcessor(cfg)

			callsAfterInit := cp.calls
			actualPods, actualErr := p.Process(context.TODO(), ctx, tc.unschedulablePods)
			if tc.expectedErr {
				assert.Error(t, actualErr)
			} else {
				assert.NoError(t, actualErr)
			}

			assert.ElementsMatch(t, actualPods, tc.expectedPods)
			assert.Greater(t, cp.calls, callsAfterInit)
			metrics.AssertExpectations(t)
			if tracker != nil {
				diff := cmp.Diff(tc.wantActivityCalls, tracker.calls, cmpopts.EquateEmpty())
				assert.Emptyf(t, diff, "p.Process(%q) RecordRequestedCPU calls diff (-want +got):\n%s", tc.desc, diff)
			}
			if decayCtrl != nil {
				diff := cmp.Diff(tc.wantDecay.wantLoadCalls, decayCtrl.loadCalls, cmpopts.EquateEmpty())
				assert.Emptyf(t, diff, "p.Process(%q) Load calls diff (-want +got):\n%s", tc.desc, diff)
				assert.ElementsMatch(t, tc.wantDecay.wantMultiplierCalls, decayCtrl.multiplierCalls)
				diff = cmp.Diff(tc.wantDecay.wantPodMultipliers, laPodProvider.multipliers, cmpopts.EquateEmpty())
				assert.Emptyf(t, diff, "p.Process(%q) PodProvider multipliers diff (-want +got):\n%s", tc.desc, diff)
				diff = cmp.Diff(tc.wantDecay.wantReconcileCalls, decayCtrl.reconcileCalls, cmp.AllowUnexported(decayReconcileCall{}))
				assert.Emptyf(t, diff, "p.Process(%q) Reconcile calls diff (-want +got):\n%s", tc.desc, diff)
			} else {
				for workloadID, mult := range laPodProvider.multipliers {
					assert.Equal(t, 1.0, mult, "p.Process(%q) workloadID %q multiplier without DecayController", tc.desc, workloadID)
				}
			}
		})
	}
}

func TestProcessMetricsOnErrors(t *testing.T) {
	testCases := []struct {
		desc             string
		launchStatus     lookaheadbuffer_strategy.Status
		calculatorErr    error
		listNodeInfosErr error
		expectedErr      string
	}{
		{
			desc:         "Processor Disabled - emits empty metric",
			launchStatus: lookaheadbuffer_strategy.Disabled,
		},
		{
			desc:          "Nil sampleNode - emits empty metric and returns error",
			launchStatus:  lookaheadbuffer_strategy.Enabled,
			calculatorErr: errors.New("calculator error"),
			expectedErr:   "sample node is nil",
		},
		{
			desc:             "ListNodeInfos error - emits empty metric and returns error",
			launchStatus:     lookaheadbuffer_strategy.Enabled,
			listNodeInfosErr: errors.New("snapshot error"),
			expectedErr:      "failed to list nodeInfos",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			strategyProvider := &mockStrategyProvider{}
			strategyProvider.On("Strategy", mock.Anything).Return(lookaheadbuffer_strategy.LookaheadPodStrategy{Status: tc.launchStatus}, nil)

			metrics := &mockMetrics{}
			// Expect nil for empty map from UpdateLookaheadPodsCount
			metrics.On("UpdateLookaheadPodsCount", map[size.Allocatable]int{}).Once()

			mcp := machinetypes.NewMachineConfigProvider(nil)
			mockCalc := &mockCalculator{
				Calculator:               calculator_test.NewWithProvider(mcp),
				getMaxResizableVmSizeErr: tc.calculatorErr,
			}
			p := NewLookaheadPodInjectionProcessor(PodInjectionConfig{
				StrategyProvider: strategyProvider,
				CloudProvider:    &fakeCloudProvider{mcp: mcp},
				Calculator:       mockCalc,
				Metrics:          metrics,
			})

			ctx := &ca_context.AutoscalingContext{}
			if tc.listNodeInfosErr != nil {
				ctx.ClusterSnapshot = &mockSnapshot{listNodeInfosErr: tc.listNodeInfosErr}
			} else {
				snapshot, _, _ := testsnapshot.NewTestSnapshotAndHandle()
				ctx.ClusterSnapshot = snapshot
			}

			_, err := p.Process(context.TODO(), ctx, nil)
			if tc.expectedErr != "" {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tc.expectedErr)
			} else {
				assert.NoError(t, err)
			}
			metrics.AssertExpectations(t)
		})
	}
}

func TestEmitLookaheadPodsCountMetric(t *testing.T) {
	testCases := []struct {
		desc                 string
		pods                 []*apiv1.Pod
		expectedEmittedCount map[size.Allocatable]int
	}{
		{
			desc:                 "No pods",
			pods:                 []*apiv1.Pod{},
			expectedEmittedCount: map[size.Allocatable]int{},
		},
		{
			desc: "One pod",
			pods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 2000, 4*size.GiB),
			},
			expectedEmittedCount: map[size.Allocatable]int{
				{MilliCpus: 2000, KBytes: 4 * giBToKiB}: 1,
			},
		},
		{
			desc: "Multiple pods with same size",
			pods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 2000, 4*size.GiB),
				test.BuildTestPod("pod-2", 2000, 4*size.GiB),
				test.BuildTestPod("pod-3", 2000, 4*size.GiB),
			},
			expectedEmittedCount: map[size.Allocatable]int{
				{MilliCpus: 2000, KBytes: 4 * giBToKiB}: 3,
			},
		},
		{
			desc: "Multiple pods with different sizes",
			pods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 2000, 4*size.GiB),
				test.BuildTestPod("pod-2", 2500, 4.5*size.GiB),
				test.BuildTestPod("pod-3", 3000, 5*size.GiB),
				test.BuildTestPod("pod-4", 4000, 6*size.GiB),
			},
			expectedEmittedCount: map[size.Allocatable]int{
				{MilliCpus: 2000, KBytes: 4 * giBToKiB}: 1,
				{MilliCpus: 3000, KBytes: 8 * giBToKiB}: 2,
				{MilliCpus: 4000, KBytes: 8 * giBToKiB}: 1,
			},
		},
		{
			desc: "One pod with requests requiring rounding up",
			pods: []*apiv1.Pod{
				test.BuildTestPod("pod-1", 1200, 3*size.GiB),
			},
			expectedEmittedCount: map[size.Allocatable]int{
				{MilliCpus: 2000, KBytes: 4 * giBToKiB}: 1,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			metricsMock := &mockMetrics{}
			p := &LookaheadPodInjectionProcessor{
				metrics: metricsMock,
			}
			metricsMock.On("UpdateLookaheadPodsCount", tc.expectedEmittedCount).Once()
			p.emitLookaheadPodsCountMetric(tc.pods)
			metricsMock.AssertExpectations(t)
		})
	}
}

func TestDaemonSetRequests(t *testing.T) {
	testCases := []struct {
		desc             string
		daemonSet        *appsv1.DaemonSet
		expectedMilliCpu int64
		expectedMemBytes int64
	}{
		{
			desc:             "DaemonSet with no containers",
			daemonSet:        newDaemonSet("ds-no-resources", 0, 0, 0, nil),
			expectedMilliCpu: 0,
			expectedMemBytes: 0,
		},
		{
			desc:             "DaemonSet with one container",
			daemonSet:        newDaemonSet("ds-one-container", 1, 250, 200, nil),
			expectedMilliCpu: 250,
			expectedMemBytes: 200,
		},
		{
			desc:             "DaemonSet with two containers",
			daemonSet:        newDaemonSet("ds-two-containers", 2, 250, 200, nil),
			expectedMilliCpu: 500,
			expectedMemBytes: 400,
		},
		{
			desc:             "DaemonSet with init container with higher requests",
			daemonSet:        withInitContainers(newDaemonSet("ds-init-container-higher", 1, 100, 100, nil), 300, 400),
			expectedMilliCpu: 300,
			expectedMemBytes: 400,
		},
		{
			desc:             "DaemonSet with init container with lower requests",
			daemonSet:        withInitContainers(newDaemonSet("ds-init-container-lower", 1, 300, 400, nil), 100, 100),
			expectedMilliCpu: 300,
			expectedMemBytes: 400,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			resourceList := daemonSetRequests(tc.daemonSet)
			cpu := resourceList[apiv1.ResourceCPU]
			memory := resourceList[apiv1.ResourceMemory]
			assert.Equal(t, tc.expectedMilliCpu, cpu.MilliValue())
			assert.Equal(t, tc.expectedMemBytes, memory.Value())
		})
	}
}

func TestStringifyResourceList(t *testing.T) {
	testCases := []struct {
		name     string
		input    apiv1.ResourceList
		expected string
	}{
		{
			name:     "empty resource list",
			input:    apiv1.ResourceList{},
			expected: "map[]",
		},
		{
			name: "multiple resources",
			input: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(800, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(1024*1024*1024, resource.BinarySI),
			},
			expected: "map[cpu:800m memory:1Gi]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			actual := stringifyResourceList(tc.input)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

type fakeLookaheadPodProvider struct {
	// newClusterPods is the number of lookahead pods for 0 CPUs, like a new-cluster tier can define for empty clusters.
	newClusterPods int
	// podRequests overrides the default 1000m / 1000B lookahead pod size when non-nil.
	podRequests apiv1.ResourceList
	// multipliers records the multiplier passed per workloadID in GetLookaheadPods calls.
	multipliers map[string]float64
}

// GetLookaheadPods returns lookahead pods number equal to floor(cpus/32), or newClusterPods for 0 CPUs.
func (s *fakeLookaheadPodProvider) GetLookaheadPods(cpus int, workloadID, machineFamily string, _ lookaheadbuffer_strategy.LookaheadPodStrategy, multiplier float64) []*apiv1.Pod {
	if s.multipliers == nil {
		s.multipliers = map[string]float64{}
	}
	s.multipliers[workloadID] = multiplier
	laNum := cpus / 32
	if cpus == 0 {
		laNum = s.newClusterPods
	}
	cpu := *resource.NewMilliQuantity(1000, resource.DecimalSI)
	mem := *resource.NewQuantity(1000, resource.BinarySI)
	if s.podRequests != nil {
		cpu = *resource.NewMilliQuantity(s.podRequests.Cpu().MilliValue(), resource.DecimalSI)
		mem = *resource.NewQuantity(s.podRequests.Memory().Value(), resource.BinarySI)
	}
	return lookaheadbuffer.GenerateLookaheadPods(laNum, cpu, mem, workloadID, machineFamily)
}

func node32(family, name string, milliCpu, bytes int64) *apiv1.Node {
	switch family {
	case machinetypes.EK.Name():
		return ekvms_test.EkNode32(name, milliCpu, bytes)
	case machinetypes.E4A.Name():
		return ekvms_test.E4aNode32(name, milliCpu, bytes)
	case machinetypes.E4.Name():
		return ekvms_test.E4Node32(name, milliCpu, bytes)
	default:
		panic("unknown machine family: " + family)
	}
}

func node8(family, name string, milliCpu, bytes int64) *apiv1.Node {
	switch family {
	case machinetypes.EK.Name():
		return ekvms_test.EkNode8(name, milliCpu, bytes)
	case machinetypes.E4A.Name():
		return ekvms_test.E4aNode8(name, milliCpu, bytes)
	case machinetypes.E4.Name():
		return ekvms_test.E4Node8(name, milliCpu, bytes)
	default:
		panic("unknown machine family: " + family)
	}
}

func node32WithWorkloadSeparation(family, name string, milliCpu, bytes int64) *apiv1.Node {
	return ekvms_test.NewNodeBuilderFromNode(node32(family, name, milliCpu, bytes)).WithTaint(apiv1.Taint{
		Key:    "workload-separation",
		Value:  "yes",
		Effect: apiv1.TaintEffectNoSchedule,
	}).WithLabel("workload-separation", "yes").Build()
}

func node8WithWorkloadSeparation(family, name string, milliCpu, bytes int64) *apiv1.Node {
	return ekvms_test.NewNodeBuilderFromNode(node8(family, name, milliCpu, bytes)).WithTaint(apiv1.Taint{
		Key:    "workload-separation",
		Value:  "yes",
		Effect: apiv1.TaintEffectNoSchedule,
	}).WithLabel("workload-separation", "yes").Build()
}

func newTaintsConfig(taintKeys []string) taintutils.TaintConfig {
	return taintutils.NewTaintConfig(config.AutoscalingOptions{
		StartupTaints: taintKeys,
	})
}

func newDaemonSet(name string, containersNum int, milliCPUPerContainer, memBytesPerContainer int64, selector map[string]string) *appsv1.DaemonSet {
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: metav1.NamespaceDefault,
			UID:       types.UID(name),
		},
		Spec: appsv1.DaemonSetSpec{
			Template: apiv1.PodTemplateSpec{
				Spec: apiv1.PodSpec{
					NodeSelector: selector,
				},
			},
		},
	}
	for i := range containersNum {
		ds.Spec.Template.Spec.Containers = append(ds.Spec.Template.Spec.Containers, apiv1.Container{
			Name: fmt.Sprintf("container-%d", i),
			Resources: apiv1.ResourceRequirements{
				Requests: apiv1.ResourceList{
					apiv1.ResourceCPU:    *resource.NewMilliQuantity(milliCPUPerContainer, resource.DecimalSI),
					apiv1.ResourceMemory: *resource.NewQuantity(memBytesPerContainer, resource.BinarySI),
				},
			},
		})
	}
	return ds
}

func withInitContainers(ds *appsv1.DaemonSet, milliCPUPerContainer, memBytesPerContainer int64) *appsv1.DaemonSet {
	ds.Spec.Template.Spec.InitContainers = []apiv1.Container{{
		Name: "init-container",
		Resources: apiv1.ResourceRequirements{
			Requests: apiv1.ResourceList{
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(milliCPUPerContainer, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(memBytesPerContainer, resource.BinarySI),
			},
		},
	}}
	return ds
}

func withToleration(ds *appsv1.DaemonSet, toleration apiv1.Toleration) *appsv1.DaemonSet {
	ds.Spec.Template.Spec.Tolerations = append(ds.Spec.Template.Spec.Tolerations, toleration)
	return ds
}

type mockDSLister struct {
	mock.Mock
}

func (m *mockDSLister) List(selector apilabels.Selector) (ret []*appsv1.DaemonSet, err error) {
	args := m.Called(selector)
	return args.Get(0).([]*appsv1.DaemonSet), args.Error(1)
}

func (m *mockDSLister) DaemonSets(namespace string) v1.DaemonSetNamespaceLister {
	args := m.Called(namespace)
	return args.Get(0).(v1.DaemonSetNamespaceLister)
}

func (m *mockDSLister) GetPodDaemonSets(pod *apiv1.Pod) ([]*appsv1.DaemonSet, error) {
	args := m.Called(pod)
	return args.Get(0).([]*appsv1.DaemonSet), args.Error(1)
}

func (m *mockDSLister) GetHistoryDaemonSets(history *appsv1.ControllerRevision) ([]*appsv1.DaemonSet, error) {
	args := m.Called(history)
	return args.Get(0).([]*appsv1.DaemonSet), args.Error(1)
}

// mockStrategyProvider is a mock implementation of strategyProvider.
type mockStrategyProvider struct {
	mock.Mock
}

func (m *mockStrategyProvider) Strategy(machineFamily string) (lookaheadbuffer_strategy.LookaheadPodStrategy, error) {
	args := m.Called(machineFamily)
	return args.Get(0).(lookaheadbuffer_strategy.LookaheadPodStrategy), args.Error(1)
}

type mockWorkloadSeparationLimiter struct {
	limit int
}

func (m *mockWorkloadSeparationLimiter) Limit(requestsByFamily map[string]map[string]apiv1.ResourceList) map[string]map[string]apiv1.ResourceList {
	limited := map[string]map[string]apiv1.ResourceList{}
	for family, requests := range requestsByFamily {
		limited[family] = limitRequestsForFamily(requests, m.limit)
	}
	return limited
}

type mockCalculator struct {
	calculator.Calculator
	getMaxResizableVmSizeErr error
}

func (m *mockCalculator) GetMaxResizableVmSizeByMachineType(machineType string) (size.VmSize, error) {
	if m.getMaxResizableVmSizeErr != nil {
		return size.VmSize{}, m.getMaxResizableVmSizeErr
	}
	return m.Calculator.GetMaxResizableVmSizeByMachineType(machineType)
}

type mockSnapshot struct {
	clustersnapshot.ClusterSnapshot
	listNodeInfosErr error
}

func (m *mockSnapshot) ListNodeInfos() ([]*framework.NodeInfo, error) {
	return nil, m.listNodeInfosErr
}

type mockMetrics struct {
	mock.Mock
}

func (m *mockMetrics) UpdateLookaheadPodsCount(laPodsCount map[size.Allocatable]int) {
	m.MethodCalled("UpdateLookaheadPodsCount", laPodsCount)
}

func TestFilterBackedOffWorkloads(t *testing.T) {
	ekFamily := machinetypes.EK.Name()
	e4aFamily := machinetypes.E4A.Name()
	const separatedWorkloadID = "NoSchedule:group:one"
	requests := apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("1")}

	for _, tc := range []struct {
		desc                  string
		lookaheadChurnTracker lookaheadChurnTracker
		requests              map[string]map[string]apiv1.ResourceList
		wantRequests          map[string]map[string]apiv1.ResourceList
	}{
		{
			desc:                  "nil backoff checker keeps all requests",
			lookaheadChurnTracker: nil,
			requests:              map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}},
			wantRequests:          map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}},
		},
		{
			desc:                  "no backed off workload separations keeps all requests",
			lookaheadChurnTracker: &fakeLookaheadChurnTracker{},
			requests:              map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}},
			wantRequests:          map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}},
		},
		{
			desc:                  "backed off workload separation is removed, other workload separations are kept",
			lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{ekFamily: {separatedWorkloadID: true}}},
			requests:              map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}},
			wantRequests:          map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests}},
		},
		{
			desc:                  "backoff is per machine family",
			lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{ekFamily: {separatedWorkloadID: true}}},
			requests:              map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests, separatedWorkloadID: requests}, e4aFamily: {separatedWorkloadID: requests}},
			wantRequests:          map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests}, e4aFamily: {separatedWorkloadID: requests}},
		},
		{
			desc:                  "machine family without requests left is removed",
			lookaheadChurnTracker: &fakeLookaheadChurnTracker{backedOff: map[string]map[string]bool{e4aFamily: {separatedWorkloadID: true}}},
			requests:              map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests}, e4aFamily: {separatedWorkloadID: requests}},
			wantRequests:          map[string]map[string]apiv1.ResourceList{ekFamily: {"": requests}},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			requestsCopy := make(map[string]map[string]apiv1.ResourceList, len(tc.requests))
			for family, byWorkload := range tc.requests {
				requestsCopy[family] = maps.Clone(byWorkload)
			}
			p := &LookaheadPodInjectionProcessor{lookaheadChurnTracker: tc.lookaheadChurnTracker}
			assert.Equal(t, tc.wantRequests, p.filterBackedOffWorkloads(tc.requests))
			assert.Equal(t, requestsCopy, tc.requests, "filterBackedOffWorkloads must not mutate input map")
		})
	}
}

// fakeLookaheadChurnTracker reports the workload separations in backedOff per machine family as backed off.
type fakeLookaheadChurnTracker struct {
	backedOff map[string]map[string]bool
}

func (f *fakeLookaheadChurnTracker) IsBackedOff(machineFamily, workloadID string) bool {
	return f.backedOff[machineFamily][workloadID]
}

type fakeEmptyClusterEligibility struct {
	workloadID string
	ok         bool
}

func (f *fakeEmptyClusterEligibility) EligibleWorkloadID(_ []*framework.NodeInfo, _ *taintutils.TaintConfig) (string, bool) {
	return f.workloadID, f.ok
}

type fakeCloudProvider struct {
	mcp   *machinetypes.MachineConfigProvider
	calls int
}

func (f *fakeCloudProvider) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	f.calls++
	return f.mcp
}

// fakeActivityTracker records calls to RecordRequestedCPU for testing.
type fakeActivityTracker struct {
	calls []map[string]map[string]apiv1.ResourceList
}

func (f *fakeActivityTracker) RecordRequestedCPU(requestsByFamily map[string]map[string]apiv1.ResourceList) {
	copied := make(map[string]map[string]apiv1.ResourceList, len(requestsByFamily))
	for family, byWorkload := range requestsByFamily {
		copied[family] = make(map[string]apiv1.ResourceList, len(byWorkload))
		for workloadID, res := range byWorkload {
			copied[family][workloadID] = res.DeepCopy()
		}
	}
	f.calls = append(f.calls, copied)
}

type decayExpectation struct {
	multiplier          float64
	wantLoadCalls       []map[string]lookaheadbuffer_strategy.LookaheadPodStrategy
	wantMultiplierCalls []decayMultiplierCall
	wantPodMultipliers  map[string]float64
	wantReconcileCalls  []decayReconcileCall
}

type decayMultiplierCall struct {
	machineFamily string
	workloadID    string
	strategy      lookaheadbuffer_strategy.LookaheadPodStrategy
}

type decayReconcileCall struct {
	activeRequests    map[string]map[string]apiv1.ResourceList
	limitedRequests   map[string]map[string]apiv1.ResourceList
	enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy
}

type fakeDecayController struct {
	multiplier      float64
	loadCalls       []map[string]lookaheadbuffer_strategy.LookaheadPodStrategy
	multiplierCalls []decayMultiplierCall
	reconcileCalls  []decayReconcileCall
}

func (f *fakeDecayController) Load(_ context.Context, enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy) {
	f.loadCalls = append(f.loadCalls, maps.Clone(enabledStrategies))
}

func (f *fakeDecayController) Multiplier(machineFamily, workloadID string, laStrategy lookaheadbuffer_strategy.LookaheadPodStrategy) float64 {
	f.multiplierCalls = append(f.multiplierCalls, decayMultiplierCall{
		machineFamily: machineFamily,
		workloadID:    workloadID,
		strategy:      laStrategy,
	})
	return f.multiplier
}

func (f *fakeDecayController) Reconcile(_ context.Context, activeRequests, limitedRequests map[string]map[string]apiv1.ResourceList, enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy) {
	f.reconcileCalls = append(f.reconcileCalls, decayReconcileCall{
		activeRequests:    cloneRequestsByFamily(activeRequests),
		limitedRequests:   cloneRequestsByFamily(limitedRequests),
		enabledStrategies: maps.Clone(enabledStrategies),
	})
}

func cloneRequestsByFamily(in map[string]map[string]apiv1.ResourceList) map[string]map[string]apiv1.ResourceList {
	if in == nil {
		return nil
	}
	copied := make(map[string]map[string]apiv1.ResourceList, len(in))
	for family, byWorkload := range in {
		copied[family] = make(map[string]apiv1.ResourceList, len(byWorkload))
		for workloadID, res := range byWorkload {
			copied[family][workloadID] = res.DeepCopy()
		}
	}
	return copied
}
