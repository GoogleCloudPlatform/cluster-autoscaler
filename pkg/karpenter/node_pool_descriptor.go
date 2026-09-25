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

package karpenter

import (
	"fmt"
	"slices"
	"strings"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

// nodePoolDescriptor identifies the NodePool-level properties that node groups
// must share to be bucketed into the same ProspectiveNodePool:
//   - taints, because Karpenter defines taints at the NodePool level;
//   - ComputeClass and priority group, because a ComputeClass tries its
//     priorities in order, and Karpenter can express such an order only
//     between NodePools, by their weight.
//
// All fields are comparable so nodePoolDescriptor can be used directly as a
// map key.
type nodePoolDescriptor struct {
	// taints is the canonical key of the node group's taints (see taintsKey).
	taints string
	// computeClass is the name of the node group's ComputeClass, or "" if it
	// has none.
	computeClass string
	// priority is the index of the ComputeClass priority group that the node
	// group satisfies, valid only when hasPriority is true (and 0 otherwise).
	priority    int
	hasPriority bool
}

// newNodePoolDescriptor returns the nodePoolDescriptor of offering.
func newNodePoolDescriptor(offering ProspectiveOffering) nodePoolDescriptor {
	descriptor := nodePoolDescriptor{
		taints:       taintsKey(offering.nodeInfo.Node().Spec.Taints),
		computeClass: offering.computeClass,
	}
	if offering.priority != nil {
		descriptor.priority = *offering.priority
		descriptor.hasPriority = true
	}
	return descriptor
}

// taintsKey returns a string that identifies taints as a set of (key, value, effect)
// triples, ignoring their order, duplicates and TimeAdded. Fields are quoted so that
// the key stays unambiguous regardless of their contents.
func taintsKey(taints []apiv1.Taint) string {
	parts := make([]string, 0, len(taints))
	for _, taint := range taints {
		parts = append(parts, fmt.Sprintf("%q=%q:%q", taint.Key, taint.Value, taint.Effect))
	}
	slices.Sort(parts)
	return strings.Join(slices.Compact(parts), ",")
}

// computeClassPriority returns the name of the ComputeClass of nodeGroup, or ""
// if it has none, and the index of the priority group of that ComputeClass that
// nodeGroup satisfies, or nil if it satisfies none.
//
// The index is that of the first rule group that matches nodeGroup, so that
// priorities with the same priorityScore, which a ComputeClass prefers equally,
// have the same index.
func (b *NodeGroupBucketer) computeClassPriority(nodeGroup cloudprovider.NodeGroup) (string, *int) {
	computeClass, name, err := b.computeClassLister.NodeGroupCrd(nodeGroup)
	if err != nil {
		klog.Warningf("Failed to get ComputeClass %q of node group %s, treating the node group as satisfying none of its priorities: %v", name, nodeGroup.Id(), err)
		return name, nil
	}
	if computeClass == nil {
		return name, nil
	}
	if found, index, _ := b.computeClassMatcher.FirstMatchedRuleGroup(nodeGroup, computeClass); found {
		return name, &index
	}
	return name, nil
}
