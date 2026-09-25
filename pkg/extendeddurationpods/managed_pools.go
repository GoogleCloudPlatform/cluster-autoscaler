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
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

// isEdpSupportedMig returns whether EDP semantics (upgrade scale-up blocking,
// upgrade tainting and scale-down exclusion) apply to the given MIG.
//
// Extended Duration Pods are only supported in Autopilot clusters and, in
// Standard clusters, on node pools managed by Autopilot
// (NodePool.AutopilotConfig.Enabled). In Standard clusters the EDP node label
// and node pool field alone are not sufficient proof: users can set the label
// on an unmanaged node pool and, without this gate, the EDP processors would
// taint such nodes, exclude them from scale-down and block their scale-up
// during upgrades. This mirrors the GCW/KCP-side IsEDPEnabled(cluster,
// nodePool) check. See go/edp-on-gke-managed-nodes.
func isEdpSupportedMig(provider CloudProvider, mig *gke.GkeMig) bool {
	return IsSupportedNodeGroup(provider.IsAutopilotEnabled(), mig)
}

// IsSupportedNodeGroup returns whether EDP semantics apply to the node group,
// see isEdpSupportedMig. In Standard clusters only Autopilot-managed GKE MIGs
// qualify.
func IsSupportedNodeGroup(autopilotCluster bool, nodeGroup cloudprovider.NodeGroup) bool {
	if autopilotCluster {
		return true
	}
	mig, ok := nodeGroup.(*gke.GkeMig)
	return ok && mig != nil && mig.AutopilotManaged()
}

// checkEdpSupportedNode returns whether EDP semantics apply to the given node,
// along with any GkeMigForNode lookup error so callers can choose whether to
// fail open or fail closed when MIG resolution fails.
func checkEdpSupportedNode(provider CloudProvider, node *apiv1.Node) (bool, error) {
	if provider.IsAutopilotEnabled() {
		return true, nil
	}
	if node == nil {
		return false, nil
	}
	mig, err := provider.GkeMigForNode(node)
	if err != nil {
		return false, err
	}
	return mig != nil && mig.AutopilotManaged(), nil
}

// isEdpSupportedNode returns whether EDP semantics apply to the given node, see
// isEdpSupportedMig. Nodes whose MIG cannot be resolved (e.g. not autoscaled)
// are not considered supported.
func isEdpSupportedNode(provider CloudProvider, node *apiv1.Node) bool {
	supported, err := checkEdpSupportedNode(provider, node)
	if err != nil {
		klog.V(4).Infof("Unable to resolve MIG for node %s, not treating it as an EDP node: %v", node.Name, err)
		return false
	}
	return supported
}
