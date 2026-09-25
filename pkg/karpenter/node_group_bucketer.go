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
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

// ProspectiveNodePool is a candidate Karpenter NodePool built from node groups
// that share NodePool-level properties such as taints and ComputeClass priority.
type ProspectiveNodePool struct {
	// priority is the index of the ComputeClass priority group that the node
	// groups of the pool satisfy, or nil if they satisfy none. Priorities with
	// the same priorityScore make up a group, and a priority without a
	// priorityScore is a group of its own. A ComputeClass prefers its groups
	// with lower indexes.
	priority                 *int
	prospectiveInstanceTypes []ProspectiveInstanceType
}

// ProspectiveInstanceType is a candidate Karpenter InstanceType and the
// offerings it is available in.
type ProspectiveInstanceType struct {
	prospectiveOfferings []ProspectiveOffering
}

// ProspectiveOffering is a candidate Karpenter Offering backed by a single
// node group.
type ProspectiveOffering struct {
	nodeGroup cloudprovider.NodeGroup
	// nodeInfo is the sanitized template NodeInfo of nodeGroup.
	nodeInfo *framework.NodeInfo
	// computeClass is the name of the ComputeClass of nodeGroup, or "" if it
	// has none.
	computeClass string
	// priority is the index of the priority group of computeClass that
	// nodeGroup satisfies, or nil if it satisfies none. See
	// ProspectiveNodePool.priority.
	priority *int
}

// instanceTypeBucketer regroups the offerings of the instance types of a single
// prospective node pool into a new list of instance types.
type instanceTypeBucketer func([]ProspectiveInstanceType) []ProspectiveInstanceType

// NodeGroupBucketer buckets node groups into prospective Karpenter NodePools.
type NodeGroupBucketer struct {
	// computeClassLister and computeClassMatcher tell which ComputeClass
	// priority a node group satisfies.
	computeClassLister  lister.Lister
	computeClassMatcher computeclass.Matcher
	// instanceTypeBucketers are applied in order to the instance types of each
	// prospective node pool separately.
	instanceTypeBucketers []instanceTypeBucketer
}

// NewNodeGroupBucketer returns a new NodeGroupBucketer. It gets the ComputeClass
// priorities of node groups from computeClassLister and computeClassMatcher.
func NewNodeGroupBucketer(computeClassLister lister.Lister, computeClassMatcher computeclass.Matcher) *NodeGroupBucketer {
	return &NodeGroupBucketer{
		computeClassLister:  computeClassLister,
		computeClassMatcher: computeClassMatcher,
		// Empty for now: each instance type holds a single offering.
		instanceTypeBucketers: []instanceTypeBucketer{},
	}
}

// BucketNodeGroups groups nodeGroups into prospective Karpenter NodePools.
// Each node group becomes an offering carrying its template from nodeInfos,
// which is keyed by node group ID. Node groups without a template are skipped.
//
// Offerings with the same nodePoolDescriptor share a pool, each as an instance
// type of its own, which the instance type bucketers then regroup within the pool.
// The order of the returned pools is unspecified.
func (b *NodeGroupBucketer) BucketNodeGroups(nodeGroups []cloudprovider.NodeGroup, nodeInfos map[string]*framework.NodeInfo) []ProspectiveNodePool {
	poolsByDescriptor := make(map[nodePoolDescriptor]*ProspectiveNodePool)
	for _, ng := range nodeGroups {
		nodeInfo, found := nodeInfos[ng.Id()]
		if !found || nodeInfo == nil || nodeInfo.Node() == nil {
			klog.Errorf("No node info for node group %s", ng.Id())
			continue
		}
		offering := ProspectiveOffering{nodeGroup: ng, nodeInfo: nodeInfo}
		offering.computeClass, offering.priority = b.computeClassPriority(ng)
		descriptor := newNodePoolDescriptor(offering)
		pool, ok := poolsByDescriptor[descriptor]
		if !ok {
			pool = &ProspectiveNodePool{priority: offering.priority}
			poolsByDescriptor[descriptor] = pool
		}
		pool.prospectiveInstanceTypes = append(pool.prospectiveInstanceTypes, ProspectiveInstanceType{
			prospectiveOfferings: []ProspectiveOffering{offering},
		})
	}
	prospectiveNodePools := make([]ProspectiveNodePool, 0, len(poolsByDescriptor))
	for _, pool := range poolsByDescriptor {
		for _, bucketer := range b.instanceTypeBucketers {
			pool.prospectiveInstanceTypes = bucketer(pool.prospectiveInstanceTypes)
		}
		prospectiveNodePools = append(prospectiveNodePools, *pool)
	}
	return prospectiveNodePools
}
