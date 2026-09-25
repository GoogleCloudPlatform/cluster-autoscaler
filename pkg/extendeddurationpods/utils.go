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
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/klog/v2"

	ekvmtypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	ekvms_utils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
)

// GetExtendedDurationValueFromReq extracts the extended duration value from pod requirements.
// It prioritizes a numeric value over the placeholder "X".
// If only "X" is found, "X" is returned.
// If the label is not present or has no usable values, it returns an empty string.
func GetExtendedDurationValueFromReq(req *podrequirements.Requirements) string {
	if req == nil {
		return ""
	}
	return getExtendedDurationValueFromLabelReq(req.LabelReq)
}

func getExtendedDurationValueFromLabelReq(labelReq podrequirements.LabelRequirements) string {
	values, found := labelReq.GetValues(labels.ExtendedDurationPodsLabel)
	if !found {
		return ""
	}

	valMap := values.Get()
	if len(valMap) == 0 {
		return ""
	}

	for v := range valMap {
		if v != ekvmtypes.ExtendedDurationLabelX {
			return v
		}
	}
	if _, ok := valMap[ekvmtypes.ExtendedDurationLabelX]; ok {
		klog.Warningf("No specific numeric CPU value found for extended duration pod.")
		return ekvmtypes.ExtendedDurationLabelX
	}
	return ""
}

// EdpSelector returns the string value specified in node selector or required
// node affinity of the given pod.
func EdpSelector(pod *apiv1.Pod) string {
	if pod == nil {
		return ""
	}
	// Fast path: skip GetLabelRequirementsForKey, which allocates, for pods
	// without an EDP selector or required affinity.
	_, hasNodeSelector := pod.Spec.NodeSelector[labels.ExtendedDurationPodsLabel]
	if !hasNodeSelector && !hasRequiredEdpAffinity(pod) {
		return ""
	}
	return getExtendedDurationValueFromLabelReq(
		podrequirements.GetLabelRequirementsForKey(pod, labels.ExtendedDurationPodsLabel),
	)
}

func hasRequiredEdpAffinity(pod *apiv1.Pod) bool {
	if pod.Spec.Affinity == nil ||
		pod.Spec.Affinity.NodeAffinity == nil ||
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == labels.ExtendedDurationPodsLabel {
				return true
			}
		}
	}
	return false
}

func EdpOnePodPerNode(node *apiv1.Node, provider *machinetypes.MachineConfigProvider) bool {
	edpValue, found := node.Labels[labels.ExtendedDurationPodsLabel]
	if !found || edpValue == "" || edpValue == labels.ExtendedDurationPackedPodsValue {
		return false
	}

	isResizable, err := ekvms_utils.IsResizableNode(node, provider)
	if err != nil {
		klog.Errorf("Failed to check if node is resizable: %v", err)
		return true
	}
	return !isResizable
}
