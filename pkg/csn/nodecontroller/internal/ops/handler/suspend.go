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
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/klog/v2"
	"k8s.io/utils/set"
)

const (
	suspendHandlerLogPrefix = "CSN Suspend Handler:"
)

type SuspendHandler struct {
	stateManager  StateManager
	k8sClient     K8sClient
	enqueue       Enqueue
	beforeSuspend time.Duration
	// suspend drives the GCE side of the operation: it tells which instances still
	// need to be suspended, suspends them and polls until they are down.
	suspend instanceTransitioner
}

func NewSuspendHandler(
	sm StateManager,
	cp CloudProvider,
	c K8sClient,
	e Enqueue,
	beforeSuspend time.Duration,
) *SuspendHandler {
	return &SuspendHandler{
		stateManager:  sm,
		k8sClient:     c,
		enqueue:       e,
		beforeSuspend: beforeSuspend,
		suspend:       newSuspendTransitioner(sm, cp),
	}
}

// Handle suspends the nodes in op, yielding each node as soon as its outcome is
// known:
//  1. Untracked nodes, right away.
//  2. Nodes reverted to CONSUME, once they are checked for pods.
//  3. Nodes whose instance is already suspended, once GCE lists the instances.
//  4. Each remaining node as soon as GCE reports its instance suspended.
//  5. Any GCE start or poll failures once polling ends.
func (h *SuspendHandler) Handle(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error) {
	if op.Type != ops.SuspendOp {
		return nil, fmt.Errorf("got operation type %s, expected %s", op.Type, ops.SuspendOp)
	}
	return func(yield func(string, error) bool) {
		// Patch nodes to Suspended (Initial intent)
		// We need the node object to patch it.
		nodesToPatch := make(map[string]*v1.Node)
		for nodeName := range op.NodeNames {
			tn, ok := h.stateManager.Get(nodeName)
			if !ok {
				if !yield(nodeName, nil) {
					return
				}
				continue
			}
			nodesToPatch[nodeName] = tn.Node
		}

		res, toSuspend := h.prepareSuspension(ctx, op, nodesToPatch)
		if !yieldResult(yield, res) || toSuspend.Len() == 0 {
			return
		}

		res = ops.NewResult()
		instances := h.suspend.categorizeInstances(op.MIG, toSuspend, &res)
		// Instances that are already suspended need nothing more.
		for _, ref := range instances.completed {
			res.Success.Insert(ref.Name)
		}
		if !yieldResult(yield, res) {
			return
		}

		res = ops.NewResult()
		toPoll := h.suspend.start(op.MIG, instances, &res)
		if len(toPoll) > 0 {
			for ref, nonBlockingErr := range h.suspend.pollUntilDone(ctx, op.MIG, toPoll, &res) {
				if nonBlockingErr != nil {
					// GCE keeps retrying the suspension, and there is no suspension backoff to
					// feed, so just leave a trace and keep waiting.
					klog.V(4).Infof("%s suspending instance %q reported a non-blocking error: code %q, message: %q, instance status: %q",
						suspendHandlerLogPrefix, ref.Name, nonBlockingErr.Code, nonBlockingErr.Message, nonBlockingErr.InstanceStatus)
					continue
				}
				if !yield(ref.Name, nil) {
					return
				}
			}
		}
		yieldResult(yield, res)
	}, nil
}

// prepareSuspension runs the pre-GCE steps: patches nodesToPatch to Suspended,
// and reverts the nodes with pods to CONSUME. It returns the outcomes of the
// nodes that are already done, and the nodes left to suspend.
func (h *SuspendHandler) prepareSuspension(ctx context.Context, op ops.Operation, nodesToPatch map[string]*v1.Node) (ops.Result, set.Set[string]) {
	result := ops.NewResult()
	for nodeName, node := range nodesToPatch {
		if err := h.k8sClient.ApplyNodePatch(ctx, node, csn.NodeStateSuspended); err != nil {
			result.Errs[nodeName] = fmt.Errorf("failed to patch node %q to be suspended: %w", nodeName, err)
			delete(nodesToPatch, nodeName)
		}
	}

	if len(nodesToPatch) == 0 {
		return result, nil
	}

	// Wait to verify that no pods are scheduled.
	select {
	case <-time.After(h.beforeSuspend):
	case <-ctx.Done():
		for nodeName := range nodesToPatch {
			result.Errs[nodeName] = ctx.Err()
		}
		return result, nil
	}

	// Check for pods that block suspension.
	nodes, errs := h.categorizeNodeNames(ctx, set.KeySet(nodesToPatch))
	for nodeName, err := range errs {
		result.Errs[nodeName] = err
	}

	// Consume nodes for which suspension is blocked.
	if names := nodes.ToConsume; names.Len() > 0 {
		klog.Infof("%s found %d nodes to consume (e.g. because they have pods scheduled): %v", suspendHandlerLogPrefix, names.Len(), names.UnsortedList())
		// Enqueue consumption for these nodes. enqueue drops the nodes it can't mark
		// pending from NodeNames, so it gets a copy: every node in names must still
		// be reported below.
		err := h.enqueue(ops.Operation{
			MIG:       op.MIG,
			Type:      ops.ConsumeOp,
			NodeNames: names.Clone(),
		})
		if err != nil {
			result.AddErrForNodeSet(fmt.Errorf("failed to enqueue consume op for reverted nodes: %w", err), names)
		} else {
			result.AddSuccessForNodeSet(names)
		}
	}
	return result, nodes.ToSuspend
}

type categorizedNodeNames struct {
	ToSuspend set.Set[string]
	ToConsume set.Set[string]
}

func (h *SuspendHandler) categorizeNodeNames(ctx context.Context, nodeNames set.Set[string]) (categorizedNodeNames, map[string]error) {
	errs := make(map[string]error)
	result := categorizedNodeNames{ToSuspend: set.New[string](), ToConsume: set.New[string]()}
	for nodeName := range nodeNames {
		blocked, err := h.k8sClient.IsWorkloadPresent(ctx, nodeName)
		if err != nil {
			errs[nodeName] = fmt.Errorf("failed to check whether workload is present for node %q: %w", nodeName, err)
			continue
		}
		if blocked {
			result.ToConsume.Insert(nodeName)
			continue
		}
		result.ToSuspend.Insert(nodeName)

	}
	return result, errs
}
