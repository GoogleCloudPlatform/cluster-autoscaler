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
	"slices"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/machineselection"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

var autopilotManagedNodeWorkloadID = podrequirements.TaintsToWorkloadID([]apiv1.Taint{{
	Key:    labels.ManagedNodeLabel,
	Value:  "true",
	Effect: apiv1.TaintEffectNoSchedule,
}})

// EmptyClusterEligibilityChecker checks whether a cluster without scheduled
// user pods is eligible for EK lookahead pods.
type EmptyClusterEligibilityChecker struct {
	machineSelector      machineselection.Selector
	systemPodsClassifier systempods.Classifier
	cccLister            lister.Lister
	multitenancyEnabled  bool
}

// NewEmptyClusterEligibilityChecker returns an EmptyClusterEligibilityChecker.
func NewEmptyClusterEligibilityChecker(machineSelector machineselection.Selector, systemPodsClassifier systempods.Classifier, cccLister lister.Lister, multitenancyEnabled bool) *EmptyClusterEligibilityChecker {
	return &EmptyClusterEligibilityChecker{
		machineSelector:      machineSelector,
		systemPodsClassifier: systemPodsClassifier,
		cccLister:            cccLister,
		multitenancyEnabled:  multitenancyEnabled,
	}
}

// EligibleWorkloadID returns the workload ID for empty-cluster EK lookahead if
// EK lookahead pods can be injected into a cluster without scheduled user pods,
// so that the first workload on a new Autopilot cluster or a Standard cluster
// with an eligible cluster-default Autopilot ComputeClass lands on lookahead
// capacity.
func (c *EmptyClusterEligibilityChecker) EligibleWorkloadID(nodeInfos []*framework.NodeInfo, taintConfig *taints.TaintConfig) (string, bool) {
	if c.multitenancyEnabled {
		return "", false
	}
	var id string
	if !c.machineSelector.CloudProvider.IsAutopilotEnabled() {
		id = autopilotManagedNodeWorkloadID
	}
	if !c.hasOnlyEmptyEKNodes(nodeInfos, taintConfig, id) {
		return "", false
	}
	if !c.isEKSelectedForFirstWorkload() {
		return "", false
	}
	return id, true
}

func (c *EmptyClusterEligibilityChecker) hasOnlyEmptyEKNodes(nodeInfos []*framework.NodeInfo, taintConfig *taints.TaintConfig, expectedWorkloadID string) bool {
	mcp := c.machineSelector.CloudProvider.MachineConfigProvider()
	for _, ni := range nodeInfos {
		node := ni.Node()
		// Reject clusters with nodes that aren't eligible EK nodes matching expectedWorkloadID (including quick-remove
		// default-pool nodes, which are non-EK or carry the unsupported gke-quick-remove taint) so empty-cluster
		// lookahead doesn't hold unrelated nodes from scaling to 0 or add EK nodes alongside them.
		machineFamily, err := utils.GetMachineFamilyName(node)
		if err != nil || machineFamily != machinetypes.EK.Name() {
			return false
		}
		if !isEligibleForLookahead(node, taintConfig, mcp, c.cccLister) || podrequirements.ExtractWorkloadID(node) != expectedWorkloadID {
			return false
		}
		// Pending user pods don't count: they haven't created nodes yet.
		for _, podInfo := range ni.Pods() {
			if systempods.IsUserWorkload(podInfo.Pod, c.systemPodsClassifier) {
				return false
			}
		}
	}
	return true
}

// isEKSelectedForFirstWorkload reports whether NAP can create EK nodes for an
// ordinary first workload: a stateless pod without a ComputeClass selector that
// this autoscaler owns.
func (c *EmptyClusterEligibilityChecker) isEKSelectedForFirstWorkload() bool {
	pod := &apiv1.Pod{}
	if !c.cccLister.IsPodOwned(pod) {
		return false
	}
	req := podrequirements.GetRequirements(pod)
	if !c.machineSelector.CloudProvider.UseAutoprovisioningFeaturesForPodRequirements(req) {
		return false
	}
	defaultCC, _, err := c.cccLister.PodReqCrd(req)
	if err != nil {
		klog.Warningf("Skipping lookahead pods for an empty cluster, failed to get default ComputeClass: %v", err)
		return false
	}
	if !c.machineSelector.CloudProvider.IsAutopilotEnabled() && defaultCC == nil {
		return false
	}
	var rule rules.Rule
	if defaultCC != nil {
		if !isEligibleDefaultComputeClass(defaultCC) {
			return false
		}
		rule = defaultCC.Rules()[0]
	}
	return c.selectsEKFirst(req.LabelReq, rule)
}

func isEligibleDefaultComputeClass(c crd.CRD) bool {
	if !isEligibleComputeClass(c) {
		return false
	}
	topRule := c.Rules()[0]
	// Empty-cluster lookahead pods don't tolerate custom or sandbox taints,
	// and Selector.Select doesn't filter out CCC-level confidential nodes or
	// nested-virtualization rules (which EK doesn't support).
	if len(c.UserDefinedTaints()) > 0 || len(topRule.UserDefinedTaints()) > 0 {
		return false
	}
	ccMetadata := c.SelfServiceMetadata()
	if ccMetadata[labels.SandboxLabelKey] != "" {
		return false
	}
	if v := ccMetadata[labels.GkeConfidentialNodeType]; v != "" && v != labels.UnspecifiedConfidentialNodeTypeValue {
		return false
	}
	if topRule.SelfServiceMetadata()[selfservice.NestedVirtualizationMetadataKey] == "true" {
		return false
	}
	return true
}

func (c *EmptyClusterEligibilityChecker) selectsEKFirst(labelReq podrequirements.LabelRequirements, rule rules.Rule) bool {
	var bootDiskType string
	if rule != nil {
		bootDiskType = rule.BootDiskType()
	}
	// The pod has no GPU, TPU, Spot or reservation requirements.
	spec, _, err := c.machineSelector.Select(labelReq, "", "", bootDiskType, rule, false, "",
		c.machineSelector.CloudProvider.IsAutopilotEnabled(), rule != nil /* autopilotManaged */, true /* isStateless */)
	if err != nil {
		klog.Warningf("Skipping lookahead pods for an empty cluster, failed to select machine families for its first workload: %v", err)
		return false
	}
	if rule != nil {
		for _, family := range computeclass.PrioritizedFamiliesForRule(rule, c.machineSelector.CloudProvider) {
			if slices.ContainsFunc(spec.Families, func(f machinetypes.MachineFamily) bool {
				return f.Name() == family.Name()
			}) {
				return family.Name() == machinetypes.EK.Name()
			}
		}
		return false
	}
	// Without a default ComputeClass, the organizer prioritizes EK first even when NAP default fallback lists E4 first.
	return slices.ContainsFunc(spec.Families, func(f machinetypes.MachineFamily) bool {
		return f.Name() == machinetypes.EK.Name()
	})
}
