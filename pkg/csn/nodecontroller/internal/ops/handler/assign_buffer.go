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

	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
)

type AssignBufferHandler struct {
	stateManager StateManager
	k8sClient    K8sClient
}

func NewAssignBufferHandler(sm StateManager, c K8sClient) *AssignBufferHandler {
	return &AssignBufferHandler{
		stateManager: sm,
		k8sClient:    c,
	}
}

func (h *AssignBufferHandler) Handle(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error) {
	if op.Type != ops.AssignBufferOp {
		return nil, fmt.Errorf("got operation type %s, expected %s", op.Type, ops.AssignBufferOp)
	}
	return func(yield func(string, error) bool) {
		nodeToBuffer := h.stateManager.GetAssignedBuffers(op.NodeNames.UnsortedList()...)
		for nodeName := range op.NodeNames {
			if !yield(nodeName, h.assignBuffer(ctx, nodeName, nodeToBuffer)) {
				return
			}
		}
	}, nil
}

func (h *AssignBufferHandler) assignBuffer(ctx context.Context, nodeName string, nodeToBuffer map[string]*v1beta1.CapacityBuffer) error {
	buffer, ok := nodeToBuffer[nodeName]
	if !ok {
		// Node could have been consumed if it doesn't have a buffer.
		return nil
	}
	tn, ok := h.stateManager.Get(nodeName)
	if !ok {
		// Looks like the node was deleted. Omitting it.
		return nil
	}
	if err := h.k8sClient.ApplyNodeToBufferAssignmentPatch(ctx, tn.Node, buffer); err != nil {
		return fmt.Errorf("failed to patch node %q to indicate assignment to buffer %q: %w", nodeName, buffer.Namespace+"/"+buffer.Name, err)
	}
	return nil
}
