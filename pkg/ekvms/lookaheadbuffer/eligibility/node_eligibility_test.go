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

package eligibility

import (
	"testing"

	apiv1 "k8s.io/api/core/v1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	ekvms_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/test"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestIsNodeSupported(t *testing.T) {
	mcp := machinetypes.NewMachineConfigProvider(nil)
	autopilotCRD := crd.NewTestCrd(
		crd.WithName("autopilot"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAutopilotManaged(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
		}),
	)
	spotCRD := crd.NewTestCrd(
		crd.WithName("autopilot-spot"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAutopilotManaged(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose")), rules.WithSpotRule(ptr.To(true))),
		}),
	)

	for _, tc := range []struct {
		name          string
		node          *apiv1.Node
		ignoredTaints []string
		crds          []crd.CRD
		nilCCCLister  bool
		want          bool
	}{
		{
			name: "eligible on-demand EK node",
			node: ekvms_test.EkNode32("node-1", 1000, 1000),
			want: true,
		},
		{
			name: "non-resizable node is ineligible",
			node: test.BuildTestNode("node-1", 1000, 1000),
			want: false,
		},
		{
			name: "spot or preemptible EK node is unsupported",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithLabel(gkelabels.PreemptibleLabel, "true").Build(),
			want: false,
		},
		{
			name: "EK node with eligible compute class is eligible",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "autopilot").
				WithTaint(apiv1.Taint{
					Key:    gkelabels.ComputeClassLabel,
					Value:  "autopilot",
					Effect: apiv1.TaintEffectNoSchedule,
				}).Build(),
			crds: []crd.CRD{autopilotCRD},
			want: true,
		},
		{
			name: "EK node with ineligible spot compute class is ineligible",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "autopilot-spot").
				WithTaint(apiv1.Taint{
					Key:    gkelabels.ComputeClassLabel,
					Value:  "autopilot-spot",
					Effect: apiv1.TaintEffectNoSchedule,
				}).Build(),
			crds: []crd.CRD{spotCRD},
			want: false,
		},
		{
			name: "EK node with compute class and nil CCC lister is ineligible",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
			nilCCCLister: true,
			want:         false,
		},
		{
			name: "EK node with unsupported taint is ineligible",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithTaint(apiv1.Taint{
					Key:    "custom-taint",
					Value:  "true",
					Effect: apiv1.TaintEffectNoSchedule,
				}).Build(),
			want: false,
		},
		{
			name: "EK node with ignored startup taint is eligible",
			node: ekvms_test.NewNodeBuilderFromNode(ekvms_test.EkNode32("node-1", 1000, 1000)).
				WithTaint(apiv1.Taint{
					Key:    "startup-taint",
					Value:  "true",
					Effect: apiv1.TaintEffectNoSchedule,
				}).Build(),
			ignoredTaints: []string{"startup-taint"},
			want:          true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taintConfig := taints.NewTaintConfig(config.AutoscalingOptions{
				StartupTaints: tc.ignoredTaints,
			})
			var cccLister lister.Lister
			if !tc.nilCCCLister {
				cccLister = lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
			}
			if got := IsNodeSupported(tc.node, &taintConfig, mcp, cccLister); got != tc.want {
				t.Errorf("IsNodeSupported(%q) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestIsComputeClassSupportedNilCRD(t *testing.T) {
	if got := IsComputeClassSupported(nil); got {
		t.Errorf("IsComputeClassSupported(nil) = %v, want false", got)
	}
}

func TestHasSupportedComputeClass(t *testing.T) {
	tests := []struct {
		name string
		node *apiv1.Node
		crds []crd.CRD
		want bool
	}{
		{
			name: "no compute class",
			node: test.BuildTestNode("node-1", 1000, 1000),
			crds: []crd.CRD{},
			want: true,
		},
		{
			name: "ineligible compute class - not autopilot managed",
			node: ekvms_test.NewNodeBuilderFromNode(test.BuildTestNode("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "custom").Build(),
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("custom"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]rules.Rule{
						rules.NewRule(rules.WithMachineFamilyRule(ptr.To("ek"))),
					})),
			},
			want: false,
		},
		{
			name: "ineligible compute class - no rules",
			node: ekvms_test.NewNodeBuilderFromNode(test.BuildTestNode("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "custom").Build(),
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("custom"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithAutopilotManaged(),
					crd.WithRules([]rules.Rule{})),
			},
			want: false,
		},
		{
			name: "ineligible compute class - lookahead not allowed for spot autopilot class",
			node: ekvms_test.NewNodeBuilderFromNode(test.BuildTestNode("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "autopilot-spot").Build(),
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("autopilot-spot"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithAutopilotManaged(),
					crd.WithRules([]rules.Rule{
						rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose")), rules.WithSpotRule(ptr.To(true))),
						rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
					})),
			},
			want: false,
		},
		{
			name: "ineligible compute class - unsupported pod family",
			node: ekvms_test.NewNodeBuilderFromNode(test.BuildTestNode("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "custom").Build(),
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("custom"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithAutopilotManaged(),
					crd.WithRules([]rules.Rule{
						rules.NewRule(rules.WithPodFamilyRule(ptr.To("unsupported"))),
					}),
				),
			},
			want: false,
		},
		{
			name: "eligible compute class",
			node: ekvms_test.NewNodeBuilderFromNode(test.BuildTestNode("node-1", 1000, 1000)).
				WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("autopilot"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithAutopilotManaged(),
					crd.WithRules([]rules.Rule{
						rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
					}),
				),
			},
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cccLister := lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
			if got := hasSupportedComputeClass(tc.node, cccLister); got != tc.want {
				t.Errorf("hasSupportedComputeClass(%q) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestHasSupportedTaints(t *testing.T) {
	testCases := []struct {
		name          string
		node          *apiv1.Node
		ignoredTaints []string

		want bool
	}{
		{
			name:          "no taints",
			node:          test.BuildTestNode("node-1", 1000, 1000),
			ignoredTaints: []string{},
			want:          true,
		},
		{
			name: "tainted node",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    "taint-key",
				Value:  "taint-value",
				Effect: apiv1.TaintEffectNoSchedule,
			}).Build(),
			ignoredTaints: []string{},
			want:          false,
		},
		{
			name: "node with ignored taint",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    "status-taint",
				Value:  "true",
				Effect: apiv1.TaintEffectNoSchedule,
			}).Build(),
			ignoredTaints: []string{"status-taint"},
			want:          true,
		},
		{
			name: "workload separation",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    "workload-separation",
				Value:  "yes",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithLabel("workload-separation", "yes").Build(),
			ignoredTaints: []string{},
			want:          true,
		},
		{
			name: "workload separation with ignored taint",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    "workload-separation",
				Value:  "yes",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithTaint(apiv1.Taint{
				Key:    "status-taint",
				Value:  "true",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithLabel("workload-separation", "yes").Build(),
			ignoredTaints: []string{"status-taint"},
			want:          true,
		},
		{
			name: "workload separation with extra taint",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    "workload-separation",
				Value:  "yes",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithTaint(apiv1.Taint{
				Key:    "taint-key",
				Value:  "taint-value",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
			ignoredTaints: []string{},
			want:          false,
		},
		{
			name: "ccc is a type of workload separation",
			node: ekvms_test.NewNodeBuilder("node-1", 1000, 1000).WithTaint(apiv1.Taint{
				Key:    gkelabels.ComputeClassLabel,
				Value:  "autopilot",
				Effect: apiv1.TaintEffectNoSchedule,
			}).WithLabel(gkelabels.ComputeClassLabel, "autopilot").Build(),
			ignoredTaints: []string{},
			want:          true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			taintsConfig := taints.NewTaintConfig(config.AutoscalingOptions{
				StartupTaints: tc.ignoredTaints,
			})
			if got := hasSupportedTaints(tc.node, &taintsConfig); got != tc.want {
				t.Errorf("hasSupportedTaints(%q) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}
