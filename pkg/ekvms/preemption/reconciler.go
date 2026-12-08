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

// Package preemption reconciles
// node.spec.podPreemptionPolicy.disableResizePreemption on resizable nodes so
// IPPR scheduler preemption does not disrupt pods where CA upsizes VMs.
package preemption

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	ekvmsutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

const (
	// DisableResizePreemptionOwner is the owner entry CA manages in
	// node.spec.podPreemptionPolicy.disableResizePreemption.
	DisableResizePreemptionOwner = "gke-autoscaling.k8s.io/cluster-autoscaler"

	// reconcileInterval bounds how often CA reconciles nodes; new nodes are
	// patched as soon as they carry an instance-type label (before Ready).
	reconcileInterval = 30 * time.Second

	// unsupportedBackoff pauses reconciliation after the API server rejects
	// or drops spec.podPreemptionPolicy, avoiding error spam while
	// recovering promptly once a control-plane upgrade enables the gate.
	unsupportedBackoff = 1 * time.Minute

	// maxPatchesPerPass rate-limits node PATCH calls per pass (~1.7 QPS
	// over 30s passes) to avoid API server spikes on large clusters;
	// unrelated to NodePodPreemptionPolicy's maxItems limit. Hard-coded
	// because ~1.7 QPS is safe across cluster sizes.
	maxPatchesPerPass = 50

	patchTimeout = 5 * time.Second
)

// errFieldUnsupported is returned by patchPolicy when the API server
// rejects or silently drops spec.podPreemptionPolicy.
var errFieldUnsupported = errors.New("API server does not support spec.podPreemptionPolicy")

type resizingProvider interface {
	ResizingEnabled(machineFamily string) bool
	MachineConfigProvider() *machinetypes.MachineConfigProvider
}

// Reconciler periodically reconciles
// node.spec.podPreemptionPolicy.disableResizePreemption across cluster nodes.
type Reconciler struct {
	kubeClient         kubernetes.Interface
	nodeLister         corelisters.NodeLister
	nodeInformerSynced cache.InformerSynced
	provider           resizingProvider
	optionsTracker     *tracking.OptionsTracker
	dynamic            *dynamicEvaluator
	clk                clock.PassiveClock

	// unsupportedUntil pauses reconciliation after the API server rejects or
	// drops the field. Once it passes, the first patch of the next pass acts as
	// a probe, since a pass aborts on the first unsupported response.
	unsupportedUntil time.Time
}

// NewReconciler creates a Reconciler that manages CA's
// disableResizePreemption owner entry on nodes.
func NewReconciler(
	kubeClient kubernetes.Interface,
	informerFactory informers.SharedInformerFactory,
	provider resizingProvider,
	optionsTracker *tracking.OptionsTracker,
	resizableNodes resizableNodesProvider,
) *Reconciler {
	nodeInformer := informerFactory.Core().V1().Nodes()
	nodeLister := nodeInformer.Lister()
	return &Reconciler{
		kubeClient:         kubeClient,
		nodeLister:         nodeLister,
		nodeInformerSynced: nodeInformer.Informer().HasSynced,
		provider:           provider,
		optionsTracker:     optionsTracker,
		dynamic:            newDynamicEvaluator(nodeLister, informerFactory, provider, resizableNodes),
		clk:                clock.RealClock{},
	}
}

// Run waits for informer sync and runs reconciliation every reconcileInterval
// until ctx is canceled.
func (r *Reconciler) Run(ctx context.Context) {
	synced := []cache.InformerSynced{r.nodeInformerSynced}
	if r.dynamic != nil {
		synced = append(synced, r.dynamic.podInformerSynced)
	}
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return
	}
	wait.UntilWithContext(ctx, r.reconcileOnce, reconcileInterval)
}

// reconcileOnce runs a single bounded reconciliation pass over cached nodes.
func (r *Reconciler) reconcileOnce(ctx context.Context) {
	if r.clk.Now().Before(r.unsupportedUntil) {
		return
	}

	nodes, preemptible, err := r.nodesToUpdate()
	if err != nil {
		klog.Warningf("Failed to compute disableResizePreemption updates: %v", err)
		return
	}

	r.applyUpdates(ctx, nodes, preemptible)
}

func (r *Reconciler) applyUpdates(ctx context.Context, nodesToUpdate []*apiv1.Node, preemptible map[string]metrics.IpprPreemptionReason) {
	if len(nodesToUpdate) > maxPatchesPerPass {
		klog.V(2).Infof("Truncating disableResizePreemption updates to %d of %d nodes", maxPatchesPerPass, len(nodesToUpdate))
	}
	limit := min(len(nodesToUpdate), maxPatchesPerPass)
	for _, node := range nodesToUpdate[:limit] {
		if ctx.Err() != nil {
			return
		}
		addEntry := !hasCAOwnerEntry(node)
		patched, err := r.patchPolicy(ctx, node, addEntry)
		if errors.Is(err, errFieldUnsupported) {
			r.unsupportedUntil = r.clk.Now().Add(unsupportedBackoff)
			klog.Warningf("Pausing disableResizePreemption reconciliation for %v: %v", unsupportedBackoff, err)
			return
		}
		if err != nil {
			klog.Errorf("Failed to patch disableResizePreemption on node %q (addEntry=%v): %v", node.Name, addEntry, err)
			continue
		}
		if !patched {
			continue
		}
		if reason, ok := preemptible[node.Name]; ok {
			klog.V(2).Infof("Enabled IPPR preemption on node %q by removing disableResizePreemption (reason=%s)", node.Name, reason)
			family, err := ekvmsutils.GetMachineFamilyName(node)
			if err != nil {
				klog.Errorf("Failed to get machine family for node %q after enabling IPPR preemption: %v", node.Name, err)
				continue
			}
			metrics.Metrics.RegisterResizableVmIpprPreemptionEnabled(family, reason)
			continue
		}
		klog.V(4).Infof("Patched disableResizePreemption on node %q (addEntry=%v)", node.Name, addEntry)
	}
}

func (r *Reconciler) nodesToUpdate() ([]*apiv1.Node, map[string]metrics.IpprPreemptionReason, error) {
	nodes, err := r.nodeLister.List(labels.Everything())
	if err != nil {
		return nil, nil, err
	}

	enabled := r.optionsTracker != nil && r.optionsTracker.Options().ResizableVmUpsizeBeforeIpprPreemptionEnabled
	var preemptible map[string]metrics.IpprPreemptionReason
	if enabled && r.dynamic != nil && r.anyResizable(nodes) {
		preemptible, err = r.dynamic.preemptibleNodes(r.clk.Now())
		if err != nil {
			return nil, nil, err
		}
	}
	// Apply preemption removals ahead of additions so deferred resizes are not
	// starved by maxPatchesPerPass on large clusters.
	var removals, additions []*apiv1.Node
	for _, node := range nodes {
		_, isPreemptible := preemptible[node.Name]
		// CA drops its owner entry from nodes that need IPPR preemption.
		if r.needsPolicyUpdate(node, enabled && !isPreemptible) {
			if isPreemptible {
				removals = append(removals, node)
			} else {
				additions = append(additions, node)
			}
		}
	}
	return append(removals, additions...), preemptible, nil
}

func (r *Reconciler) anyResizable(nodes []*apiv1.Node) bool {
	return slices.ContainsFunc(nodes, func(node *apiv1.Node) bool {
		family, err := ekvmsutils.GetMachineFamilyName(node)
		return err == nil && isFamilyResizable(r.provider, family)
	})
}

func (r *Reconciler) needsPolicyUpdate(node *apiv1.Node, enabled bool) bool {
	// Leave deleting or scale-down-tainted nodes untouched to avoid futile
	// patches or entry churn if scale-down is cancelled.
	if node.DeletionTimestamp != nil || taints.HasToBeDeletedTaint(node) {
		return false
	}
	wantEntry := false
	if enabled {
		family, err := ekvmsutils.GetMachineFamilyName(node)
		if err != nil {
			return false
		}
		wantEntry = isFamilyResizable(r.provider, family)
	}
	return wantEntry != hasCAOwnerEntry(node)
}

// patchPolicy patches a single node and reports whether a patch was sent. It
// returns errFieldUnsupported when the API server rejects or drops
// spec.podPreemptionPolicy.
func (r *Reconciler) patchPolicy(ctx context.Context, node *apiv1.Node, addEntry bool) (bool, error) {
	patchCtx, cancel := context.WithTimeout(ctx, patchTimeout)
	defer cancel()

	patchedNode, err := utils.PatchNode(patchCtx, r.kubeClient, node, func(n *apiv1.Node) (bool, error) {
		if addEntry {
			return addCAOwnerEntry(n), nil
		}
		return removeCAOwnerEntry(n), nil
	}, false)
	if err != nil {
		if isUnsupportedFieldError(err) {
			return false, fmt.Errorf("%w: patch of node %q rejected: %v", errFieldUnsupported, node.Name, err)
		}
		return false, err
	}
	if addEntry && patchedNode != nil && !hasCAOwnerEntry(patchedNode) {
		// An API server that doesn't know the field drops it and returns
		// 200 OK.
		return false, fmt.Errorf("%w: field dropped from node %q", errFieldUnsupported, node.Name)
	}
	return patchedNode != nil, nil
}

func isFamilyResizable(provider resizingProvider, family string) bool {
	if provider == nil {
		return false
	}
	mcp := provider.MachineConfigProvider()
	if mcp == nil {
		return false
	}
	mf, err := mcp.ToMachineFamily(family)
	return err == nil && mf.IsResizable() && provider.ResizingEnabled(family)
}

func hasCAOwnerEntry(node *apiv1.Node) bool {
	return node.Spec.PodPreemptionPolicy != nil &&
		slices.Contains(node.Spec.PodPreemptionPolicy.DisableResizePreemption, DisableResizePreemptionOwner)
}

func addCAOwnerEntry(node *apiv1.Node) bool {
	if hasCAOwnerEntry(node) {
		return false
	}
	if node.Spec.PodPreemptionPolicy == nil {
		node.Spec.PodPreemptionPolicy = &apiv1.NodePodPreemptionPolicy{}
	}
	node.Spec.PodPreemptionPolicy.DisableResizePreemption = append(
		node.Spec.PodPreemptionPolicy.DisableResizePreemption,
		DisableResizePreemptionOwner,
	)
	return true
}

func removeCAOwnerEntry(node *apiv1.Node) bool {
	if !hasCAOwnerEntry(node) {
		return false
	}
	p := node.Spec.PodPreemptionPolicy
	p.DisableResizePreemption = slices.DeleteFunc(p.DisableResizePreemption, func(entry string) bool {
		return entry == DisableResizePreemptionOwner
	})
	if len(p.DisableResizePreemption) == 0 {
		node.Spec.PodPreemptionPolicy = nil
	}
	return true
}

// isUnsupportedFieldError reports whether err indicates the API server does not
// recognize spec.podPreemptionPolicy or has its feature gate disabled.
func isUnsupportedFieldError(err error) bool {
	if apierrors.IsBadRequest(err) {
		// Strict field validation rejects an unknown patch field with
		// 400 BadRequest and no field-level StatusDetails causes.
		return true
	}
	if !apierrors.IsInvalid(err) {
		return false
	}

	// +k8s:ifDisabled(InPlacePodVerticalScalingSchedulerPreemption)=+k8s:forbidden
	// returns 422 Invalid with FieldValueForbidden on spec.podPreemptionPolicy.
	var statusErr *apierrors.StatusError
	if !errors.As(err, &statusErr) || statusErr.Status().Details == nil {
		return false
	}

	return slices.ContainsFunc(statusErr.Status().Details.Causes, func(cause metav1.StatusCause) bool {
		return cause.Field == "spec.podPreemptionPolicy" && cause.Type == metav1.CauseTypeForbidden
	})
}
