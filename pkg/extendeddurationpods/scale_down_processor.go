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

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/observability"
	"k8s.io/klog/v2"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
)

// ScaleDownProcessor is used to process EDP nodes passed to scale-down logic.
type ScaleDownProcessor struct {
}

// ExclusionReason implements scaledown.ExclusionReasonProvider.
//
// Nodes are removed here because an extended duration pod is scheduled on them,
// which is a pod the autoscaler is not allowed to evict.
func (d *ScaleDownProcessor) ExclusionReason() observability.BlockReason {
	return observability.BlockingPods
}

// GetPodDestinationCandidates filters out all nodes containing labels.ExtendedDurationPodsLabel label
// and Kubernetes version of the node less than Kubernetes version of the master node
func (d *ScaleDownProcessor) GetPodDestinationCandidates(context *ca_context.AutoscalingContext, nodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	filteredNodes := []*apiv1.Node{}
	nodesToFilterOut := UpgradeEligibleEdpNodes(context)
	nodesToFilterOutSet := make(map[string]bool)
	for _, node := range nodesToFilterOut {
		nodesToFilterOutSet[node.Node().Name] = true
	}
	for _, node := range nodes {
		if !nodesToFilterOutSet[node.Name] {
			filteredNodes = append(filteredNodes, node)
		}
	}
	return filteredNodes, nil
}

// GetScaleDownCandidates filters out nodes where pods with the EDP node
// selector are scheduled. These could either be pods with safe-to-evict=false,
// or pods with terminationGracePeriodSeconds>600 - we want to block scale-down
// for both kinds. We'd get the blocking for free with safe-to-evict=false, but
// it's easiest to just look at the node selector and cut both kinds from the
// candidates here. More details: go/extended-duration-pod-design.
// In Standard clusters only nodes from Autopilot-managed node pools are
// filtered out, see isEdpSupportedNode.
func (d *ScaleDownProcessor) GetScaleDownCandidates(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	var possibleCandidates = make([]*apiv1.Node, 0, len(nodes))
	// If the cloud provider is unknown, fall back to the conservative
	// behaviour of filtering out every node hosting EDP pods.
	provider, hasProvider := autoscalingCtx.CloudProvider.(CloudProvider)

	for _, node := range nodes {
		if nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(node.Name); err == nil && nodeInfo != nil {
			// Check hasEdpScheduled before checkEdpSupportedNode so
			// GkeMigForNode is skipped when no EDP pods run here.
			if !hasEdpScheduled(nodeInfo) {
				possibleCandidates = append(possibleCandidates, node)
				continue
			}
			if !hasProvider {
				continue
			}
			supported, err := checkEdpSupportedNode(provider, node)
			if err != nil {
				klog.V(4).Infof("Unable to resolve MIG for node %s with EDP pods, excluding from scale-down: %v", node.Name, err)
				continue
			}
			if !supported {
				possibleCandidates = append(possibleCandidates, node)
			}
		}
	}

	return possibleCandidates, nil
}

// hasEdpScheduled determines if there is a pod with the EDP node selector/affinity scheduled on the node.
func hasEdpScheduled(nodeInfo *framework.NodeInfo) bool {
	for _, podInfo := range nodeInfo.Pods() {
		if edpValue := EdpSelector(podInfo.Pod); edpValue != "" {
			return true
		}
	}
	return false
}

// CleanUp - No-op required
func (d *ScaleDownProcessor) CleanUp() {
}

// NewScaleDownProcessor instantiates a new object of the processor
func NewScaleDownProcessor() *ScaleDownProcessor {
	return &ScaleDownProcessor{}
}
