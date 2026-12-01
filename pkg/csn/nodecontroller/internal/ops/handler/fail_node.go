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

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
)

// FailNodeHandler handles applying the permanent failure state.
type FailNodeHandler struct {
	stateManager StateManager
	k8sClient    K8sClient
}

// NewFailNodeHandler returns a new instance of FailNodeHandler.
func NewFailNodeHandler(sm StateManager, c K8sClient) *FailNodeHandler {
	return &FailNodeHandler{
		stateManager: sm,
		k8sClient:    c,
	}
}

// Handle executes the FailNodeOp logic.
func (h *FailNodeHandler) Handle(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error) {
	if op.Type != ops.FailNodeOp {
		return nil, fmt.Errorf("got operation type %s, expected %s", op.Type, ops.FailNodeOp)
	}
	return func(yield func(string, error) bool) {
		for nodeName := range op.NodeNames {
			if !yield(nodeName, h.failNode(ctx, nodeName)) {
				return
			}
		}
	}, nil
}

func (h *FailNodeHandler) failNode(ctx context.Context, nodeName string) error {
	tn, ok := h.stateManager.Get(nodeName)
	if !ok {
		return nil
	}

	// Check if there are blocking pods before applying the failed taint/state.
	isBlocked, err := h.k8sClient.IsWorkloadPresent(ctx, nodeName)
	if err != nil {
		return fmt.Errorf("failed to check if workload is present: %w", err)
	}

	if isBlocked {
		// Fallback: If blocking user pods exist, we consume the node to drop CSN tracking
		// and return it to normal user control so the blocking pods can run.
		if err := h.k8sClient.ApplyNodePatch(ctx, tn.Node, csn.NodeStateConsumed); err != nil {
			return fmt.Errorf("failed to fallback patch node %q to CONSUMED: %w", nodeName, err)
		}
		return nil
	}

	// Standard path: Patch node to FAILED.
	if err := h.k8sClient.ApplyNodePatch(ctx, tn.Node, csn.NodeStateFailed); err != nil {
		return fmt.Errorf("failed to patch node %q to FAILED: %w", nodeName, err)
	}
	return nil
}
