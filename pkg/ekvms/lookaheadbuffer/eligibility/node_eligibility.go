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

// Package eligibility checks whether nodes and ComputeClasses qualify for the lookahead buffer.
package eligibility

import (
	"context"
	"slices"
	"strings"

	apiv1 "k8s.io/api/core/v1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

// IsNodeSupported reports whether n is an eligible on-demand resizable node whose pods and
// workload separation qualify for the lookahead buffer.
func IsNodeSupported(n *apiv1.Node, taintConfig *taints.TaintConfig, mcp *machinetypes.MachineConfigProvider, cccLister lister.Lister) bool {
	isResizable, err := utils.IsResizableNode(n, mcp)
	if err != nil || !isResizable {
		return false
	}

	if _, usesCC := n.Labels[gkelabels.ComputeClassLabel]; usesCC && !hasSupportedComputeClass(n, cccLister) {
		return false
	}

	// Lookahead buffer is only supported on on-demand nodes.
	// NAP creates a workload separation for spot VMs without compute class,
	// which would pass hasSupportedTaints check.
	if utils.IsPreemptible(n) {
		return false
	}

	return hasSupportedTaints(n, taintConfig)
}

// IsComputeClassSupported reports whether the given ComputeClass CRD supports the lookahead buffer.
func IsComputeClassSupported(c crd.CRD) bool {
	if c == nil || !c.AutopilotManaged() || len(c.Rules()) == 0 {
		return false
	}
	/*
		We only support lookahead if the highest priority is a non-spot resizable node.
		* It makes little sense to support lookahead for any but the highest priority.
		* Spot VMs don't warrant the same latency requirements.
	*/
	topRule := c.Rules()[0]
	return rules.IsPodFamily(topRule.PodFamilyName()) && !topRule.Spot()
}

// hasSupportedComputeClass checks if the compute class associated with this node
// supports lookahead buffer. No compute class results in true.
//
// Currently, resizable VM nodes are only consumable through following compute classes:
// `autopilot`, `autopilot-spot`, `autopilot-arm`, `autopilot-arm-spot`.
// Since lookahead buffer is a latency optimization,
// we decided to only support lookahead on pod-billed compute classes where on-demand
// resizable VM nodes are the highest priority.
func hasSupportedComputeClass(node *apiv1.Node, cccLister lister.Lister) bool {
	if cccLister == nil {
		return false
	}
	c, _, err := cccLister.NodeCrd(node)
	if err != nil {
		klog.Errorf("Unexpected error while listing CCC CRD for node %q: %v", node.Name, err)
		return false
	}
	if c == nil {
		return true
	}
	return IsComputeClassSupported(c)
}

// hasSupportedTaints checks if the node only has taints either ignored by the taint config or those belonging to its
// workload separation or custom compute class.
func hasSupportedTaints(node *apiv1.Node, taintConfig *taints.TaintConfig) bool {
	if node == nil {
		return false
	}
	if taintConfig == nil {
		klog.Error("taintConfig is nil, this should not happen")
		return false
	}

	workloadIDTaints := podrequirements.ExtractWorkloadIDTaints(node)
	sanitizedTaints := taints.SanitizeTaints(context.TODO(), node.Spec.Taints, *taintConfig)

	if len(workloadIDTaints) != len(sanitizedTaints) {
		return false
	}
	// Set equality check.
	slices.SortFunc(workloadIDTaints, func(a, b apiv1.Taint) int {
		return strings.Compare(a.Key, b.Key)
	})
	slices.SortFunc(sanitizedTaints, func(a, b apiv1.Taint) int {
		return strings.Compare(a.Key, b.Key)
	})
	return slices.Equal(workloadIDTaints, sanitizedTaints)
}
