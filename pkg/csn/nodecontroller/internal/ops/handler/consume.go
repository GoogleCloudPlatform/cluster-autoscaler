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

package handler

import (
	"context"
	"fmt"
	"iter"
	"maps"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/util/taints"
	"k8s.io/utils/set"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	base_backoff "sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
)

const (
	consumeHandlerLogPrefix = "CSN Consume Handler:"
)

// CSNCompositeBackoff handles backoff logic specifically for CSN resumption errors.
type CSNCompositeBackoff interface {
	base_backoff.Backoff
	ReportResumptionError(nodeGroup cloudprovider.NodeGroup, nodeInfo *framework.NodeInfo, errorCode, errorMessage, instanceStatus string)
}

type ConsumeHandler struct {
	stateManager  StateManager
	cloudProvider CloudProvider
	k8sClient     K8sClient
	// nodeLister is the readiness source of the watched nodes. The state manager
	// cannot play that role: patching a node to consumed takes it out of CSN, and
	// from then on the state manager stops refreshing its copy of it.
	nodeLister NodeLister
	backoff    CSNCompositeBackoff
	// experimentsManager says whether waiting for the resumed nodes to become
	// ready and removing the suspended taint and cordon early are turned on. It
	// is read on every operation, so either can be turned off without restarting
	// the autoscaler.
	experimentsManager experiments.Manager
	// resume drives the GCE side of the operation: it tells which instances still
	// need to be resumed, resumes them and polls until they are up.
	resume instanceTransitioner
}

func NewConsumeHandler(sm StateManager, cp CloudProvider, c K8sClient, nl NodeLister, b CSNCompositeBackoff, em experiments.Manager) *ConsumeHandler {
	// Pre-initialize here rather than in init(): /metrics starts serving before
	// leader election, whereas NewConsumeHandler runs only on the elected leader
	// and only when CSN is enabled, avoiding empty series on standby masters and
	// non-CSN clusters.
	initReadinessWaitMetrics()
	return &ConsumeHandler{
		stateManager:       sm,
		cloudProvider:      cp,
		k8sClient:          c,
		nodeLister:         nl,
		backoff:            b,
		experimentsManager: em,
		resume:             newResumeTransitioner(sm, cp),
	}
}

type nodeOutcome struct {
	nodeName string
	err      error
}

// Handle resumes the instances of the operation and marks their nodes as
// consumed, streaming each node as soon as it is consumed. A node that had to
// be resumed is reported as a success once Kubernetes sees it as ready again;
// nodes whose instances were already up are reported as soon as they are
// patched. Waiting for readiness is behind an experiment flag: with it off,
// every node is reported as soon as it is patched.
//
// Failed nodes are reported together once the whole batch is done, so nothing
// in the batch still touches them by the time they are retried.
//
// Nodes progress independently, so the slowest node of a batch never delays
// its peers' successes, only the end of the stream.
func (h *ConsumeHandler) Handle(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error) {
	if op.Type != ops.ConsumeOp {
		return nil, fmt.Errorf("got operation type %s, expected %s", op.Type, ops.ConsumeOp)
	}
	return func(yield func(string, error) bool) {
		batchCtx, cancel := context.WithCancel(ctx)
		// Buffer one outcome per node so workers don't stall on yield's locks.
		outcomes := make(chan nodeOutcome, len(op.NodeNames))
		go func() {
			defer close(outcomes)
			h.consumeBatch(batchCtx, op, func(nodeName string, err error) {
				outcomes <- nodeOutcome{nodeName: nodeName, err: err}
			})
		}()
		// If the caller stops iterating early, cancel the batch. Either way, drain
		// outcomes until consumeBatch closes it, so the stream ends only once
		// consumeBatch has returned and none of its goroutines are left running.
		defer func() {
			cancel()
			for range outcomes {
			}
		}()
		for o := range outcomes {
			if !yield(o.nodeName, o.err) {
				return
			}
		}
	}, nil
}

// consumeBatch runs the GCE resume, Kubernetes patch, and readiness watch for
// op, reporting each node's outcome: successes as soon as a node is consumed,
// and failures once the batch finishes.
func (h *ConsumeHandler) consumeBatch(ctx context.Context, op ops.Operation, report func(nodeName string, err error)) {
	// A node is consumed once both its patch and its readiness are done.
	gate := newReleaseGate(len(op.NodeNames), func(nodeName string) { report(nodeName, nil) })

	result := ops.NewResult()
	categorized := h.resume.categorizeInstances(op.MIG, op.NodeNames, &result)
	// The nodes that are no longer tracked are the only successes so far, and
	// there is nothing left to do for them.
	for nodeName := range result.Success {
		report(nodeName, nil)
	}

	// Readiness is watched alongside the patches, so a node is timed from when its
	// instance came back up, not from when the patches ahead of it finish.
	watchReadiness, waitForReadiness := h.startReadinessWatcher(ctx, len(op.NodeNames), func(nodeName string) {
		gate.done(nodeName, readinessStep)
	})
	// Patching runs on its own goroutine, so slow Kubernetes API calls don't hold
	// up the poll loop below.
	queuePatch, waitForPatches := h.startPatchWorker(ctx, len(op.NodeNames), func(nodeName string, patched bool) {
		steps := patchStep
		if !patched {
			// The node is no longer tracked, so its readiness doesn't matter either.
			steps |= readinessStep
		}
		gate.done(nodeName, steps)
	})

	// Instances that are already up only need the Kubernetes patch: their nodes
	// didn't get suspended, so there is no readiness to wait for.
	for _, ref := range categorized.completed {
		gate.done(ref.Name, readinessStep)
		queuePatch(ref.Name)
	}

	toPoll := h.resume.start(op.MIG, categorized, &result)
	// The nodes whose resumption GCE rejected are left out, as they stay suspended.
	cancelSuspensionConstraintsRemoval := h.startSuspensionSchedulingConstraintsRemoval(ctx, toPoll)
	if len(toPoll) > 0 {
		// Each node is queued for patching as soon as its instance is up, instead of
		// being held hostage to the slowest instance in the batch.
		for ref, nonBlockingErr := range h.resume.pollUntilDone(ctx, op.MIG, toPoll, &result) {
			if nonBlockingErr != nil {
				// GCE keeps retrying the instance, so back off globally and keep waiting.
				h.reportNonBlockingError(ref.Name, nonBlockingErr)
				continue
			}
			queuePatch(ref.Name)
			// This instance went down and came back up, so it needs to report as ready
			// before the node can be counted on.
			watchReadiness(ref.Name)
		}
	}

	// Only the nodes whose patch went out are being consumed, so they are the only
	// ones whose readiness matters.
	consumed := waitForPatches(result.Errs)
	// Every node is now either patched, which removes the taint and cordon too, or
	// failed.
	cancelSuspensionConstraintsRemoval()
	waitForReadiness(result.Errs, consumed)

	for nodeName, err := range result.Errs {
		report(nodeName, err)
	}
}

// startPatchWorker starts a goroutine that patches nodes to the consumed state
// one by one, and returns a function to queue a node for patching and a function
// to wait for the queued nodes to be patched.
//
// queuePatch never blocks: the queue has room for every node of the operation,
// which keeps the poll loop cheap as its contract requires. It must not be
// called once waitForPatches has been called.
//
// onPatched is called on the worker goroutine after each patch that goes out
// (patched), or is skipped because the node is no longer tracked (!patched).
// Failed patches don't call it.
//
// waitForPatches must be called exactly once, and only after every node has been
// queued. It blocks until the worker is done, adds the nodes whose patch failed
// to errs, which must not be read concurrently with it, and returns the nodes
// whose patch actually went out.
func (h *ConsumeHandler) startPatchWorker(ctx context.Context, maxNodes int, onPatched func(nodeName string, patched bool)) (queuePatch func(nodeName string), waitForPatches func(errs map[string]error) (patchedNodes set.Set[string])) {
	nodeNames := make(chan string, maxNodes)
	done := make(chan struct{})
	// Only the worker touches these until it exits, so no synchronization is
	// needed, and keeping them apart from the caller's errors lets the caller keep
	// recording its own while the worker runs.
	patchErrs := make(map[string]error)
	patchedNodes := set.New[string]()
	go func() {
		defer close(done)
		for nodeName := range nodeNames {
			patched, err := h.patchNodeToConsumed(ctx, nodeName)
			if err != nil {
				patchErrs[nodeName] = err
				continue
			}
			if patched {
				patchedNodes.Insert(nodeName)
			}
			onPatched(nodeName, patched)
		}
	}()

	queuePatch = func(nodeName string) {
		nodeNames <- nodeName
	}
	waitForPatches = func(errs map[string]error) set.Set[string] {
		close(nodeNames)
		<-done
		maps.Copy(errs, patchErrs)
		return patchedNodes
	}
	return queuePatch, waitForPatches
}

// startReadinessWatcher returns a function to start watching a node for
// readiness and a function to collect the outcome. Resuming an instance is only
// half of the job: the node is of no use until it is ready, as unready nodes
// are not available for scheduling pods.
//
// watchReadiness hands a node to the watcher, which polls it from then on and
// calls onDone once it is ready or deleted. It must not be called once
// waitForReadiness has been.
//
// waitForReadiness must be called exactly once, and only after the last watch
// has been started. It drops the nodes outside consumed, which need their retry
// now rather than after the timeout, waits for the rest, and adds the nodes that
// never came back to errs, which must not be read concurrently with it.
//
// A node that already failed for another reason keeps that error.
//
// With the experiment off, no watcher is started: watchReadiness calls onDone
// right away, and waitForReadiness does nothing.
func (h *ConsumeHandler) startReadinessWatcher(ctx context.Context, maxNodes int, onDone func(nodeName string)) (watchReadiness func(nodeName string), waitForReadiness func(errs map[string]error, consumed set.Set[string])) {
	if !h.waitForNodeReadinessEnabled() {
		return onDone, func(map[string]error, set.Set[string]) {}
	}
	watcher := newReadinessWatcher(h.nodeLister, maxNodes, consumeHandlerLogPrefix, onDone)
	// noMoreNodes tells the watcher that the caller is done handing over nodes,
	// and stopped tells the caller that the watcher has exited.
	noMoreNodes, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		watcher.run(ctx, noMoreNodes)
	}()

	watchReadiness = watcher.watch
	waitForReadiness = func(errs map[string]error, consumed set.Set[string]) {
		watcher.keepOnly(consumed)
		close(noMoreNodes)
		<-stopped

		for nodeName, readinessErr := range watcher.notReady {
			if !consumed.Has(nodeName) {
				// It was dropped from the watcher, so it never got its full timeout.
				continue
			}
			if earlierErr, failed := errs[nodeName]; failed {
				// Something else went wrong first, and that is the reason worth
				// reporting. The readiness failure goes no further than this line, so it
				// is spelled out here next to the one that wins.
				klog.V(4).Infof("%s resumed node %q did not become ready, but it already failed for another reason: reporting %q, dropping %q", consumeHandlerLogPrefix, nodeName, earlierErr, readinessErr)
				continue
			}
			// A node that never became ready has not been consumed, however well its
			// patch went.
			errs[nodeName] = readinessErr
		}
	}
	return watchReadiness, waitForReadiness
}

// waitForNodeReadinessEnabled reports whether the resumed nodes are to be waited
// on before being reported as consumed.
func (h *ConsumeHandler) waitForNodeReadinessEnabled() bool {
	return h.experimentsManager != nil && h.experimentsManager.DirectLaunchBoolFlag(experiments.ColdStandbyNodesWaitForNodeReadiness)
}

// startSuspensionSchedulingConstraintsRemoval removes the suspended taint, along
// with the cordon that comes with it, from the nodes of the instances GCE is
// resuming, so that each node can take pods as soon as it is ready rather than
// once its consume patch goes out. The consume patch removes them too, so
// failures are only logged.
//
// cancel cancels the removals left and waits for the one under way. It must be
// called before Handle's stream ends, as the nodes that failed are retried by
// other operations from then on. A removal that runs after its node was already
// released is harmless: the patch carries the resourceVersion it was computed
// from, so a stale copy gets a conflict, the node is reread, and with the
// suspended taint already gone, nothing is patched.
func (h *ConsumeHandler) startSuspensionSchedulingConstraintsRemoval(ctx context.Context, resuming []gce.GceRef) (cancel func()) {
	if len(resuming) == 0 || !h.removeSuspensionSchedulingConstraintsEarlyEnabled() {
		return func() {}
	}
	ctx, cancelCtx := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, ref := range resuming {
			if ctx.Err() != nil {
				return
			}
			tn, ok := h.stateManager.Get(ref.Name)
			if !ok || tn.Node == nil {
				continue
			}
			if !taints.TaintKeyExists(tn.Node.Spec.Taints, apiv1.TaintNodeUnreachable) && !taints.TaintKeyExists(tn.Node.Spec.Taints, apiv1.TaintNodeUnschedulable) {
				klog.Infof("%s node %q is not unschedulable or unreachable, skipping early removal of suspension scheduling constraints", consumeHandlerLogPrefix, ref.Name)
				continue
			}
			// Once cancelled, the removal under way is expected to fail.
			if err := h.k8sClient.RemoveSuspensionSchedulingConstraints(ctx, tn.Node); err != nil && ctx.Err() == nil {
				klog.Warningf("%s failed to remove the suspended taint and cordon from node %q ahead of its consume patch: %v", consumeHandlerLogPrefix, ref.Name, err)
			}
		}
	}()
	return func() {
		cancelCtx()
		<-done
	}
}

// removeSuspensionSchedulingConstraintsEarlyEnabled reports whether the
// suspended taint and cordon are to be removed while the instances resume,
// ahead of the consume patch.
func (h *ConsumeHandler) removeSuspensionSchedulingConstraintsEarlyEnabled() bool {
	return h.experimentsManager != nil && h.experimentsManager.DirectLaunchBoolFlag(experiments.ColdStandbyNodesRemoveSuspensionSchedulingConstraintsEarly)
}

// patchNodeToConsumed marks the node as consumed and reports whether the patch
// went out, which it does not for a node that is no longer tracked. It runs on
// the patch worker goroutine, so it must not touch state that the caller of
// startPatchWorker is still using.
func (h *ConsumeHandler) patchNodeToConsumed(ctx context.Context, nodeName string) (patched bool, err error) {
	tn, ok := h.stateManager.Get(nodeName)
	if !ok || tn.Node == nil {
		// The node stopped being tracked while the instance was resuming.
		return false, nil
	}
	if err := h.k8sClient.ApplyNodePatch(ctx, tn.Node, csn.NodeStateConsumed); err != nil {
		return false, fmt.Errorf("failed to patch node %q to be consumed: %w", nodeName, err)
	}
	return true, nil
}

// reportNonBlockingError reports to the global backoff a non-blocking error
// reported by the poll for a resuming instance.
func (h *ConsumeHandler) reportNonBlockingError(nodeName string, e *gceclient.NonBlockingInstanceError) {
	if h.backoff == nil || !h.stateManager.IsBackoffEnabled() {
		return
	}
	tn, ok := h.stateManager.Get(nodeName)
	if !ok || tn.Node == nil {
		return
	}
	nodeGroup, _ := h.cloudProvider.GkeMigForNode(tn.Node)
	if nodeGroup == nil {
		return
	}
	nodeInfo := framework.NewNodeInfo(tn.Node, nil)
	h.backoff.ReportResumptionError(nodeGroup, nodeInfo, e.Code, e.Message, e.InstanceStatus)
	klog.Errorf("%s resuming node %q encountered an error (will continue polling for resumption but will trigger global backoffs): code %q, message: %q, instance status: %q", consumeHandlerLogPrefix, tn.Node.Name, e.Code, e.Message, e.InstanceStatus)
}
