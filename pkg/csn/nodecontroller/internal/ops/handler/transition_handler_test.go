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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/state"
	statetest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/state/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/test"
	"k8s.io/utils/set"
)

// setupHandler builds the handler of the given variant over nodes that all need
// the transition, and returns it along with its mocks.
func setupHandler(t *testing.T, v transitionVariant, nodeNames ...string) (ops.OperationHandler, *test.MockCloudProvider, *test.MockK8sClient) {
	t.Helper()
	nodes := make(map[string]state.TrackedNode, len(nodeNames))
	managed := make([]*gceclient.ManagedInstance, 0, len(nodeNames))
	for _, name := range nodeNames {
		nodes[name] = state.TrackedNode{Node: test.CreateNode(name, test.StateOpt(v.nodeState)), State: v.nodeState}
		managed = append(managed, test.ManagedInstance(name, v.initialStatus))
	}
	cp := &test.MockCloudProvider{
		ManagedInstances: map[gce.GceRef][]*gceclient.ManagedInstance{testMIG: managed},
	}
	kc := &test.MockK8sClient{}
	return v.newHandler(&statetest.MockStateManager{Nodes: nodes}, cp, kc), cp, kc
}

// streamingVariants returns the transition variants whose handler streams each
// node as soon as it is done.
//
// TODO(b/575732112): Use transitionVariants once CONSUME streams too.
func streamingVariants() []transitionVariant {
	var streaming []transitionVariant
	for _, v := range transitionVariants() {
		if v.opType != ops.ConsumeOp {
			streaming = append(streaming, v)
		}
	}
	return streaming
}

// TestHandlers_StopOnCancelledContext checks that cancelling the operation's
// context mid-batch reaches the poll: nodes that already finished succeed, and
// nodes still polling abort with context.Canceled instead of waiting for the
// action timeout.
func TestHandlers_StopOnCancelledContext(t *testing.T) {
	for _, v := range streamingVariants() {
		t.Run(v.handlerName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				handle, cp, _ := setupHandler(t, v, "fast-node", "slow-node")
				slowInstanceDone := make(chan struct{})
				cp.PollUntilHeldBack = map[string]<-chan struct{}{"slow-node": slowInstanceDone}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				outcomes, err := handle(ctx, ops.Operation{MIG: testMIG, Type: v.opType, NodeNames: set.New("fast-node", "slow-node")})
				assert.NoError(t, err)

				succeeded := set.New[string]()
				errs := make(map[string]error)
				for nodeName, nodeErr := range outcomes {
					if nodeErr != nil {
						errs[nodeName] = nodeErr
						continue
					}
					succeeded.Insert(nodeName)
					// fast-node finished while the poll is blocked on slow-node;
					// cancelling now must abort slow-node right away.
					cancel()
				}

				assert.Equal(t, set.New("fast-node"), succeeded)
				assert.ErrorIs(t, errs["slow-node"], context.Canceled)
			})
		})
	}
}

// TestHandlers_StreamEachNodeAsSoonAsItIsDone checks that each node is streamed
// as soon as it is done, so a slow instance doesn't hold back the rest of its
// batch. A node whose instance is already done is streamed before the poll.
func TestHandlers_StreamEachNodeAsSoonAsItIsDone(t *testing.T) {
	// slowInstanceDelay is roughly how long a GCE guest timeout stalls an instance.
	const slowInstanceDelay = 227 * time.Second

	for _, v := range streamingVariants() {
		t.Run(v.handlerName, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				handle, cp, _ := setupHandler(t, v, "fast-node", "slow-node", "done-node")
				for i, inst := range cp.ManagedInstances[testMIG] {
					if inst.Name == "done-node" {
						cp.ManagedInstances[testMIG][i] = alreadyDone.managedInstance(v, inst.Name)
					}
				}
				slowInstanceDone := make(chan struct{})
				time.AfterFunc(slowInstanceDelay, func() { close(slowInstanceDone) })
				cp.PollUntilHeldBack = map[string]<-chan struct{}{"slow-node": slowInstanceDone}
				op := ops.Operation{MIG: testMIG, Type: v.opType, NodeNames: set.New("fast-node", "slow-node", "done-node")}

				res, streamedAfter, err := collectTimedResult(t, handle, op)

				assert.NoError(t, err)
				assert.ElementsMatch(t, []string{"fast-node", "slow-node", "done-node"}, res.Success.UnsortedList())
				assert.Equal(t, map[string]time.Duration{
					"done-node": 0,
					"fast-node": 0,
					"slow-node": slowInstanceDelay,
				}, streamedAfter)
				assert.NotContains(t, pollUntilInstanceNames(cp), "done-node", "an instance already done should not be polled")
			})
		})
	}
}

// pollUntilInstanceNames returns the names of the instances polled so far.
func pollUntilInstanceNames(cp *test.MockCloudProvider) []string {
	var names []string
	for _, call := range cp.GetPollUntilCalls() {
		for _, ref := range call.Instances {
			names = append(names, ref.Name)
		}
	}
	return names
}

// TestHandlers_LargeOperation runs an operation over more nodes than GCE accepts
// in a single call, which is where the handlers have to keep their per-node
// bookkeeping straight across several start calls and one poll. The batching
// itself is covered by TestInstanceTransitioner_Start.
func TestHandlers_LargeOperation(t *testing.T) {
	nodeCount := maxBatchSize*2 + 1
	nodeNames := make([]string, 0, nodeCount)
	for i := 0; i < nodeCount; i++ {
		nodeNames = append(nodeNames, fmt.Sprintf("batching-node-%d", i))
	}

	for _, v := range transitionVariants() {
		t.Run(v.handlerName, func(t *testing.T) {
			handle, cp, kc := setupHandler(t, v, nodeNames...)

			res, err := collectResult(t, handle, ops.Operation{MIG: testMIG, Type: v.opType, NodeNames: set.New(nodeNames...)})

			assert.NoError(t, err)
			assert.ElementsMatch(t, nodeNames, res.Success.UnsortedList())
			assert.Empty(t, res.Errs)
			assert.Len(t, kc.GetPatchCalls(), nodeCount)

			// Every batch is dispatched before the polling starts, so a single poll
			// covers all the accepted instances. Their order is not stable, since
			// categorization walks the operation's node name set.
			pollCalls := cp.GetPollUntilCalls()
			assert.Len(t, pollCalls, 1)
			assert.Equal(t, v.action, pollCalls[0].Action)
			assert.Equal(t, testMIG, pollCalls[0].MIG)
			assert.ElementsMatch(t, instanceRefs(nodeNames...), pollCalls[0].Instances)
		})
	}
}
