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
	"testing"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/machineselection"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	ekvms_test "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestEmptyClusterEligibilityCheckerEligibleWorkloadID(t *testing.T) {
	ek := machinetypes.EK.Name()
	// ekProvider builds a single-tenant Autopilot cluster where NAP creates EK nodes for pods without a ComputeClass.
	ekProvider := func() *gke.TestAutoprovisioningCloudProviderBuilder {
		return gke.NewTestAutoprovisioningCloudProviderBuilder().
			WithAutopilotEnabled(true).
			WithAutoprovisioningEnabled(true).
			WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
			WithAutoprovisioningDefaultFamily(machinetypes.E2).
			WithResizableVmInAutopilotEnabled(ek, true).
			WithResizableVmWithinPodFamilyEnabled(ek, true)
	}
	// standardEKProvider builds a single-tenant Standard cluster where EK on Autopilot-managed nodes is enabled.
	standardEKProvider := func() *gke.TestAutoprovisioningCloudProviderBuilder {
		return gke.NewTestAutoprovisioningCloudProviderBuilder().
			WithAutoprovisioningEnabled(true).
			WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
			WithAutoprovisioningDefaultFamily(machinetypes.E2).
			WithResizableVmWithinPodFamilyEnabled(ek, true)
	}
	gpRule := func(opts ...rules.RuleOption) []rules.Rule {
		return []rules.Rule{rules.NewRule(append([]rules.RuleOption{rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily))}, opts...)...)}
	}
	defaultLister := func(crds ...crd.CRD) lister.Lister {
		l := lister.NewMockCrdListerWithLabel(crds, labels.ComputeClassLabel)
		l.SetDefaultCrdName(labels.DefaultCCCName)
		return l
	}
	defaultAutopilotCC := func(opts ...crd.TestCrdOption) crd.CRD {
		base := []crd.TestCrdOption{
			crd.WithName(labels.DefaultCCCName), crd.WithLabel(labels.ComputeClassLabel),
			crd.WithAutopilotManaged(), crd.WithAutoprovisioningEnabled(), crd.WithRules(gpRule()),
		}
		return crd.NewTestCrd(append(base, opts...)...)
	}
	defaultAutopilotLister := defaultLister(defaultAutopilotCC())
	customTaint := []apiv1.Taint{{Key: "custom", Value: "true", Effect: apiv1.TaintEffectNoSchedule}}
	managedNodeTaint := apiv1.Taint{Key: labels.ManagedNodeLabel, Value: "true", Effect: apiv1.TaintEffectNoSchedule}
	managedNodeWorkloadID := podrequirements.TaintsToWorkloadID([]apiv1.Taint{managedNodeTaint})

	for _, tc := range []struct {
		name string
		// provider is used to select the machine families of the first workload.
		provider            *gke.TestAutoprovisioningCloudProviderBuilder
		multitenancyEnabled bool
		cccLister           lister.Lister
		nodeInfos           []*framework.NodeInfo
		wantWorkloadID      string
		wantOK              bool
	}{
		{
			name:     "no_nodes",
			provider: ekProvider(),
			wantOK:   true,
		},
		{
			name:     "only_system_and_daemonset_pods",
			provider: ekProvider(),
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					node32(ek, "node-1", 1000, 1000),
					test.BuildTestPod("system-pod", 100, 100, func(p *apiv1.Pod) { p.Namespace = metav1.NamespaceSystem }),
					test.BuildTestPod("ds-pod", 100, 100, test.WithDSController()),
				),
			},
			wantOK: true,
		},
		{
			name:      "user_pod_scheduled",
			provider:  ekProvider(),
			nodeInfos: []*framework.NodeInfo{framework.NewTestNodeInfo(node32(ek, "node-1", 1000, 1000), test.BuildTestPod("user-pod", -1, -1))},
			wantOK:    false,
		},
		{
			name:     "non_ek_node_exists",
			provider: ekProvider(),
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(node32(ek, "node-1", 1000, 1000)),
				framework.NewTestNodeInfo(node32(machinetypes.E4.Name(), "node-2", 1000, 1000)),
			},
			wantOK: false,
		},
		{
			name:     "ineligible_ek_node_exists",
			provider: ekProvider(),
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.NewNodeBuilderFromNode(node32(ek, "node-1", 1000, 1000)).
						WithTaint(apiv1.Taint{Key: "cloud.google.com/gke-quick-remove", Value: "true", Effect: apiv1.TaintEffectNoSchedule}).Build(),
				),
			},
			wantOK: false,
		},
		{
			name:      "workload_separated_ek_node_exists",
			provider:  ekProvider(),
			nodeInfos: []*framework.NodeInfo{framework.NewTestNodeInfo(node32WithWorkloadSeparation(ek, "node-1", 1000, 1000))},
			wantOK:    false,
		},
		{
			name:                "multitenant_cluster",
			provider:            ekProvider(),
			multitenancyEnabled: true,
			wantOK:              false,
		},
		{
			name:     "standard_cluster",
			provider: ekProvider().WithAutopilotEnabled(false),
			wantOK:   false,
		},
		{
			name:      "pods_without_compute_class_owned_by_other_autoscaler",
			provider:  ekProvider(),
			cccLister: lister.NewFilteredCccLister(lister.NewMockCrdListerWithLabel(nil, labels.ComputeClassLabel), []string{"other-autoscaler"}),
			wantOK:    false,
		},
		{
			name:     "autopilot_nap_disabled",
			provider: ekProvider().WithAutoprovisioningEnabled(false),
			wantOK:   false,
		},
		{
			name:      "autopilot_default_autopilot_cc",
			provider:  ekProvider(),
			cccLister: defaultAutopilotLister,
			wantOK:    true,
		},
		{
			name:      "autopilot_non_autopilot_default_cc",
			provider:  ekProvider(),
			cccLister: defaultLister(crd.NewTestCrd(crd.WithName(labels.DefaultCCCName), crd.WithLabel(labels.ComputeClassLabel), crd.WithAutoprovisioningEnabled(), crd.WithRules(gpRule()))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_crd_user_taints",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithUserDefinedTaints(customTaint))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_top_rule_user_taints",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithRules(gpRule(rules.WithTaintsRule(customTaint))))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_gvisor_sandbox",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithSelfServiceMetadata(map[string]string{labels.SandboxLabelKey: "gvisor"}))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_microvm_sandbox",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithSelfServiceMetadata(map[string]string{labels.SandboxLabelKey: "microvm"}))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_confidential_nodes",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithSelfServiceMetadata(map[string]string{labels.GkeConfidentialNodeType: labels.SEVConfidentialNodeTypeValue}))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_unspecified_confidential_node_type",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithSelfServiceMetadata(map[string]string{labels.GkeConfidentialNodeType: labels.UnspecifiedConfidentialNodeTypeValue}))),
			wantOK:    true,
		},
		{
			name:      "autopilot_default_cc_top_rule_nested_virtualization",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithRules(gpRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"}))))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_ek_on_managed_nodes_disabled",
			provider:  ekProvider().WithResizableVmWithinPodFamilyEnabled(ek, false),
			cccLister: defaultAutopilotLister,
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_e4_prioritized",
			provider:  ekProvider().WithResizableVmWithinPodFamilyEnabled(machinetypes.E4.Name(), true),
			cccLister: defaultAutopilotLister,
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_custom_families_prioritizing_e2",
			provider:  ekProvider(),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithRules([]rules.Rule{rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily), machinetypes.E2, machinetypes.EK))}))),
			wantOK:    false,
		},
		{
			name:      "autopilot_default_cc_custom_families_prioritizing_ek_over_e4",
			provider:  ekProvider().WithResizableVmWithinPodFamilyEnabled(machinetypes.E4.Name(), true),
			cccLister: defaultLister(defaultAutopilotCC(crd.WithRules([]rules.Rule{rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily), machinetypes.EK, machinetypes.E4))}))),
			wantOK:    true,
		},
		{
			name:     "ek_disabled",
			provider: ekProvider().WithResizableVmInAutopilotEnabled(ek, false),
			wantOK:   false,
		},
		{
			name: "nap_default_fallback_lists_e4_before_ek",
			provider: ekProvider().
				WithResizableVmInAutopilotEnabled(machinetypes.E4.Name(), true).
				WithAutopilotNapDefaultFallbackEnabled(true).
				WithGeneralPurposeMachineFamilies([]string{machinetypes.E4.Name(), ek, machinetypes.E2.Name()}),
			wantOK: true,
		},
		{
			name: "nap_default_fallback_excludes_ek",
			provider: ekProvider().
				WithAutopilotNapDefaultFallbackEnabled(true).
				WithGeneralPurposeMachineFamilies([]string{machinetypes.E2.Name()}),
			wantOK: false,
		},
		{
			name:           "standard_default_autopilot_cc_no_nodes",
			provider:       standardEKProvider(),
			cccLister:      defaultAutopilotLister,
			wantWorkloadID: managedNodeWorkloadID,
			wantOK:         true,
		},
		{
			name:      "standard_default_autopilot_cc_empty_managed_ek_node",
			provider:  standardEKProvider(),
			cccLister: defaultAutopilotLister,
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.NewNodeBuilderFromNode(node32(ek, "node-1", 1000, 1000)).
						WithLabel(labels.ComputeClassLabel, labels.DefaultCCCName).
						WithLabel(labels.ManagedNodeLabel, "true").
						WithTaint(managedNodeTaint).Build(),
					test.BuildTestPod("system-pod", 100, 100, func(p *apiv1.Pod) { p.Namespace = metav1.NamespaceSystem }),
					test.BuildTestPod("ds-pod", 100, 100, test.WithDSController()),
				),
			},
			wantWorkloadID: managedNodeWorkloadID,
			wantOK:         true,
		},
		{
			name:      "standard_non_autopilot_default_cc",
			provider:  standardEKProvider(),
			cccLister: defaultLister(crd.NewTestCrd(crd.WithName(labels.DefaultCCCName), crd.WithLabel(labels.ComputeClassLabel), crd.WithAutoprovisioningEnabled(), crd.WithRules(gpRule()))),
			wantOK:    false,
		},
		{
			name:      "standard_default_autopilot_cc_unmanaged_ek_node",
			provider:  standardEKProvider(),
			cccLister: defaultAutopilotLister,
			nodeInfos: []*framework.NodeInfo{framework.NewTestNodeInfo(node32(ek, "node-1", 1000, 1000))},
			wantOK:    false,
		},
		{
			name:      "standard_default_autopilot_cc_other_cc_managed_ek_node",
			provider:  standardEKProvider(),
			cccLister: defaultLister(defaultAutopilotCC(), defaultAutopilotCC(crd.WithName("other-cc"))),
			nodeInfos: []*framework.NodeInfo{
				framework.NewTestNodeInfo(
					ekvms_test.NewNodeBuilderFromNode(node32(ek, "node-1", 1000, 1000)).
						WithLabel(labels.ComputeClassLabel, "other-cc").
						WithLabel(labels.ManagedNodeLabel, "true").
						WithTaint(managedNodeTaint).
						WithTaint(apiv1.Taint{Key: labels.ComputeClassLabel, Value: "other-cc", Effect: apiv1.TaintEffectNoSchedule}).Build(),
				),
			},
			wantOK: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cccLister := tc.cccLister
			if cccLister == nil {
				cccLister = lister.NewMockCrdListerWithLabel(nil, labels.ComputeClassLabel)
			}
			checker := NewEmptyClusterEligibilityChecker(
				machineselection.Selector{CloudProvider: tc.provider.Build()},
				systempods.NewClassifier([]string{metav1.NamespaceSystem}),
				cccLister,
				tc.multitenancyEnabled,
			)
			gotWorkloadID, gotOK := checker.EligibleWorkloadID(tc.nodeInfos, &taints.TaintConfig{})
			if gotWorkloadID != tc.wantWorkloadID || gotOK != tc.wantOK {
				t.Errorf("EligibleWorkloadID(%s) = (%q, %v), want (%q, %v)", tc.name, gotWorkloadID, gotOK, tc.wantWorkloadID, tc.wantOK)
			}
		})
	}
}
