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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/utils/set"
)

// collectResult runs handle(t.Context(), op) and collects its streamed outcomes
// into an ops.Result, asserting the OperationHandler contract (a stream is
// returned unless there is an error, each node of op.NodeNames is yielded
// exactly once, and no other node is).
func collectResult(t *testing.T, handle ops.OperationHandler, op ops.Operation) (ops.Result, error) {
	t.Helper()
	res, _, err := collectTimedResult(t, handle, op)
	return res, err
}

// collectTimedResult is collectResult, also returning when each succeeded node
// was streamed relative to the call start (nil if no node succeeded).
func collectTimedResult(t *testing.T, handle ops.OperationHandler, op ops.Operation) (res ops.Result, succeededAfter map[string]time.Duration, err error) {
	t.Helper()
	start := time.Now()
	res = ops.NewResult()
	outcomes, err := handle(t.Context(), op)
	if err != nil {
		assert.Nil(t, outcomes, "handler returning an error must not return a stream")
		return res, nil, err
	}
	if !assert.NotNil(t, outcomes, "handler returning no error must return a stream") {
		return res, nil, nil
	}
	seen := set.New[string]()
	for nodeName, nodeErr := range outcomes {
		assert.Truef(t, op.NodeNames.Has(nodeName), "handler yielded node %q outside op.NodeNames", nodeName)
		assert.Falsef(t, seen.Has(nodeName), "handler yielded duplicate outcome for node %q", nodeName)
		seen.Insert(nodeName)
		if nodeErr != nil {
			res.Errs[nodeName] = nodeErr
			continue
		}
		res.Success.Insert(nodeName)
		if succeededAfter == nil {
			succeededAfter = make(map[string]time.Duration)
		}
		succeededAfter[nodeName] = time.Since(start)
	}
	assert.ElementsMatch(t, op.NodeNames.UnsortedList(), seen.UnsortedList(), "handler must yield every node in op.NodeNames")
	return res, succeededAfter, nil
}
