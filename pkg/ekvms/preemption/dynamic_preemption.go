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

package preemption

import (
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/component-helpers/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	ekvmsutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/api/v1/pod"
)

// resizeGracePeriod waits after a resize operation before enabling preemption
// so kubelet can actuate deferred resizes and UAS recommendations can catch up
// after an upsize.
const resizeGracePeriod = 30 * time.Second

type resizableNodesProvider interface {
	FilteredNodesSnapshot(forceRefresh bool, mode operationtracker.SnapshotFilterMode) operationtracker.ResizableNodesSnapshot
	IsNodeResizingOrPending(nodeName string) bool
}

// dynamicEvaluator evaluates whether CA should temporarily allow IPPR
// scheduler preemption on resizable nodes running deferred pod resizes.
type dynamicEvaluator struct {
	nodeLister        corelisters.NodeLister
	podLister         corelisters.PodLister
	podInformerSynced cache.InformerSynced
	provider          resizingProvider
	resizableNodes    resizableNodesProvider
}

// newDynamicEvaluator returns a dynamicEvaluator, or nil if resizableNodes is nil.
func newDynamicEvaluator(
	nodeLister corelisters.NodeLister,
	informerFactory informers.SharedInformerFactory,
	provider resizingProvider,
	resizableNodes resizableNodesProvider,
) *dynamicEvaluator {
	if resizableNodes == nil {
		return nil
	}
	podInformer := informerFactory.Core().V1().Pods()
	return &dynamicEvaluator{
		nodeLister:        nodeLister,
		podLister:         podInformer.Lister(),
		podInformerSynced: podInformer.Informer().HasSynced,
		provider:          provider,
		resizableNodes:    resizableNodes,
	}
}

// preemptibleNodes returns a map of node names to the reason CA should allow
// IPPR preemption for deferred pod resizes.
func (d *dynamicEvaluator) preemptibleNodes(now time.Time) (map[string]metrics.IpprPreemptionReason, error) {
	pods, err := d.podLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	demands := deferredNodesDemands(pods)
	for nodeName := range demands {
		node, err := d.nodeLister.Get(nodeName)
		if err != nil {
			delete(demands, nodeName)
			continue
		}
		family, err := ekvmsutils.GetMachineFamilyName(node)
		if err != nil || !isFamilyResizable(d.provider, family) {
			delete(demands, nodeName)
			continue
		}
		// Check IsNodeResizingOrPending before taking snapshots so a resize
		// completing concurrently cannot pair IsNodeResizingOrPending == false
		// with a stale pre-completion LastOperationTime from allNodes.
		if d.resizableNodes.IsNodeResizingOrPending(nodeName) {
			delete(demands, nodeName)
		}
	}
	if len(demands) == 0 {
		return nil, nil
	}
	// Force-refresh once on AllNodes so newly added nodes (whose
	// ReachableMaxSize and LastOperationTime start zeroed until a recommender
	// refresh) are populated without forcing a second refresh on ResizableOnly.
	// TODO(b/508192360): fetch resizability and node snapshots in a single
	// operationtracker call to avoid straddling refreshes and cloning m.nodes twice.
	snapshots := nodeSnapshots{
		all:       d.resizableNodes.FilteredNodesSnapshot(true, operationtracker.AllNodes),
		resizable: d.resizableNodes.FilteredNodesSnapshot(false, operationtracker.ResizableOnly),
	}
	preemptible := make(map[string]metrics.IpprPreemptionReason)
	for nodeName, demand := range demands {
		if reason, ok := ipprReason(nodeName, demand, snapshots, now); ok {
			preemptible[nodeName] = reason
		}
	}
	return preemptible, nil
}

type nodeSnapshots struct {
	all, resizable operationtracker.ResizableNodesSnapshot
}

type deferredNodeDemand struct {
	total    size.Allocatable
	deferred []size.Allocatable
}

// deferredNodesDemands returns total requests of active non-balloon pods and
// individual deferred-pod requests for each node with a deferred resize.
func deferredNodesDemands(pods []*apiv1.Pod) map[string]deferredNodeDemand {
	demands := make(map[string]deferredNodeDemand)
	for _, p := range pods {
		if p.Spec.NodeName != "" && isActiveNonBalloonPod(p) && resource.IsPodResizeDeferred(p) {
			d := demands[p.Spec.NodeName]
			d.deferred = append(d.deferred, ekvmsutils.PodRequestsAsSize(p))
			demands[p.Spec.NodeName] = d
		}
	}
	if len(demands) == 0 {
		return nil
	}
	// Deferred resizes are rare, so only sum requests on nodes that have them.
	for _, p := range pods {
		if d, ok := demands[p.Spec.NodeName]; ok && isActiveNonBalloonPod(p) {
			d.total.Add(ekvmsutils.PodRequestsAsSize(p))
			demands[p.Spec.NodeName] = d
		}
	}
	return demands
}

// ipprReason returns the reason CA should allow IPPR preemption on the node
// when CA cannot upsize it further to fit total requests and at least one
// deferred pod can fit after eviction.
func ipprReason(nodeName string, demand deferredNodeDemand, snapshots nodeSnapshots, now time.Time) (metrics.IpprPreemptionReason, bool) {
	// Prefer the fresher resizable snapshot entry so a resizable node is
	// evaluated from one consistent snapshot if a TTL refresh or setNodeSize
	// runs between the two calls.
	node, isResizable := snapshots.resizable[nodeName]
	tracked := isResizable
	if !tracked {
		node, tracked = snapshots.all[nodeName]
	}
	// Wait until CA tracks the node and its last resize settles.
	if !tracked || now.Before(node.LastOperationTime.Add(resizeGracePeriod)) {
		return "", false
	}
	desired := node.DesiredSize
	// Eviction cannot free space held by the system-node-critical balloon pod,
	// so preemption can only help a deferred pod that fits within DesiredSize
	// (either when CA cannot upsize the node, or once it can no longer grow any
	// unfulfilled dimension toward ReachableMaxSize).
	if !anyFits(demand.deferred, desired) {
		klog.V(4).Infof("Keeping disableResizePreemption on node %q: no deferred pod fits within current desired size %v", nodeName, desired)
		return "", false
	}
	// Node is unhealthy, backed off, or currently non-resizable (e.g. no size recommendation).
	if !isResizable {
		klog.V(4).Infof("Allowing IPPR preemption on node %q: node is not resizable", nodeName)
		return metrics.IpprPreemptionReasonNotResizable, true
	}
	reachableMax := node.ReachableMaxSize
	if !desired.IsLessOrEqual(reachableMax) {
		klog.V(4).Infof("Allowing IPPR preemption on node %q: desired size %v exceeds reachable max size %v", nodeName, desired, reachableMax)
		return metrics.IpprPreemptionReasonDesiredAboveMax, true
	}
	// If everything fits within reachableMax, CA can upsize without preemption.
	if demand.total.IsLessOrEqual(reachableMax) {
		return "", false
	}
	// Requests exceed reachableMax: wait if CA can still grow CPU or memory
	// toward what pods ask for; otherwise allow preemption.
	canGrowCPU := demand.total.MilliCpus > desired.MilliCpus && desired.MilliCpus < reachableMax.MilliCpus
	canGrowMem := demand.total.KBytes > desired.KBytes && desired.KBytes < reachableMax.KBytes
	if canGrowCPU || canGrowMem {
		return "", false
	}
	klog.V(4).Infof("Allowing IPPR preemption on node %q: node cannot grow further (desired=%v, reachableMax=%v, requested=%v)", nodeName, desired, reachableMax, demand.total)
	return metrics.IpprPreemptionReasonMaxSizeReached, true
}

func anyFits(requests []size.Allocatable, maxSize size.Allocatable) bool {
	for _, req := range requests {
		if req.IsLessOrEqual(maxSize) {
			return true
		}
	}
	return false
}

// isActiveNonBalloonPod reports whether the pod isn't a balloon pod and isn't
// terminating or completed.
func isActiveNonBalloonPod(p *apiv1.Pod) bool {
	return p.DeletionTimestamp == nil && !pod.IsPodTerminal(p) && !operationtracker.IsBalloonPod(p)
}
