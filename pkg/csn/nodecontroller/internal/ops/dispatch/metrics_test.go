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

package dispatch

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops/retry"
	statetest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/state/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/test"
	"k8s.io/utils/set"
)

func TestDispatcherMetrics(t *testing.T) {
	mig1 := gce.GceRef{Name: "mig1"}

	tests := []struct {
		name                  string
		ops                   []ops.Operation
		nodeErrs              map[string]error
		handlerErrsHappenOnce bool
		handlerErr            error
		retryConfig           retry.Config
		expectedCallCount     int
		expectedDeltas        []*test.MetricDelta
	}{
		{
			name: "success_metrics",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2", "n3")},
			},
			retryConfig:       retry.Config{},
			expectedCallCount: 1,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchSuccess)}),
				test.NewMetricDelta(test.ExpectedValue(0), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchWithFailures)}),
				test.NewMetricDelta(test.ExpectedValue(3), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone}),
			},
		},
		{
			name: "retryable_failure_metrics",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2")},
			},
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			retryConfig:       retry.Config{MaxRetries: 1},
			expectedCallCount: 2,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchWithFailures)}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "0", ops.ErrorCodeGKEInternal}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone}),
			},
		},
		{
			name: "retryable_failure_and_success_on_retry",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2")},
			},
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			handlerErrsHappenOnce: true,
			retryConfig:           retry.Config{MaxRetries: 2},
			expectedCallCount:     2,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchWithFailures)}),
				// retry of n1 alone succeeds
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "0", string(batchSuccess)}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "0", ops.ErrorCodeGKEInternal}),
				// attempt number is 0 for node n2
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone}),
				// attempt number is 1 for node n1 as it has failed once
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "1", ops.ErrorCodeNone}),
			},
		},
		{
			name: "multiple_retries_metrics",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1")},
			},
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			retryConfig:       retry.Config{MaxRetries: 2},
			expectedCallCount: 3,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "0", ops.ErrorCodeGKEInternal}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "1", ops.ErrorCodeGKEInternal}),
				// node n1 didn't succeed for 2 attempts as handlerErrsHappenOnce is set to false
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opFailure), "2", ops.ErrorCodeGKEInternal}),
			},
		},
		{
			name: "multiple_nodes_multiple_retries",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2")},
			},
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
				"n2": errors.New("some-error"),
			},
			retryConfig:       retry.Config{MaxRetries: 2},
			expectedCallCount: 5,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.ExpectedValue(2), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "0", ops.ErrorCodeGKEInternal}),
				test.NewMetricDelta(test.ExpectedValue(2), opResultsTotal, []string{ops.SuspendOp.String(), string(opRetryFailure), "1", ops.ErrorCodeGKEInternal}),
				test.NewMetricDelta(test.ExpectedValue(2), opResultsTotal, []string{ops.SuspendOp.String(), string(opFailure), "2", ops.ErrorCodeGKEInternal}),
			},
		},
		{
			name: "permanent_failure_metrics_immediate",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2")},
			},
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			retryConfig: retry.Config{
				MaxRetries: 0, // Exceeds max retries immediately if it fails!
			},
			expectedCallCount: 1,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchWithFailures)}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opFailure), "0", ops.ErrorCodeGKEInternal}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone}),
			},
		},
		{
			name: "handler_error_metrics",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1", "n2")},
			},
			handlerErr:        errors.New("handler-error"),
			retryConfig:       retry.Config{},
			expectedCallCount: 1,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.Positive(), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchError)}),
				test.NewMetricDelta(test.ExpectedValue(0), opLatencySeconds, []string{ops.SuspendOp.String(), "1", string(batchWithFailures)}),
				// handler errors are not counted per node
				test.NewMetricDelta(test.ExpectedValue(0), opResultsTotal, []string{ops.SuspendOp.String(), string(opFailure), "0", ops.ErrorCodeNone}),
			},
		},
		{
			name: "metric_with_no_nodes",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New[string]()},
			},
			retryConfig:       retry.Config{},
			expectedCallCount: 0,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.ExpectedValue(0), opLatencySeconds, []string{ops.SuspendOp.String(), "0", string(batchSuccess)}),
				test.NewMetricDelta(test.ExpectedValue(0), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone}),
			},
		},
		{
			name: "categorized_failure_stockout_and_quota",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.ConsumeOp, NodeNames: set.New("n1", "n2")},
			},
			nodeErrs: map[string]error{
				"n1": ops.NewErrorWithCode(gce.ErrorCodeResourcePoolExhausted, errors.New("stockout")),
				"n2": ops.NewErrorWithCode(gce.ErrorCodeQuotaExceeded, errors.New("quota")),
			},
			retryConfig: retry.Config{
				MaxRetries: 0,
			},
			expectedCallCount: 1,
			expectedDeltas: []*test.MetricDelta{
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.ConsumeOp.String(), string(opFailure), "0", gce.ErrorCodeResourcePoolExhausted}),
				test.NewMetricDelta(test.ExpectedValue(1), opResultsTotal, []string{ops.ConsumeOp.String(), string(opFailure), "0", gce.ErrorCodeQuotaExceeded}),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opsCh := make(chan ops.Operation, len(tc.ops))
			for _, op := range tc.ops {
				opsCh <- op
			}

			q := &fakeQueue{opsCh: opsCh}
			sm := &statetest.MockStateManager{}
			d := NewDispatcher(
				1,
				tc.retryConfig,
				q,
				func(op ops.OperationType, nodeNames set.Set[string]) {
					sm.SetPendingOperation(op, false, nodeNames)
				},
				nil,
				nil,
				nil,
				nil,
			)

			handler := &fakeHandler{
				HandleChan:     make(chan ops.OperationType, len(tc.ops)*5),
				Err:            tc.handlerErr,
				NodeErrs:       tc.nodeErrs,
				ErrsHappenOnce: tc.handlerErrsHappenOnce,
			}
			d.RegisterHandler(ops.SuspendOp, handler.Handle)
			d.RegisterHandler(ops.ConsumeOp, handler.Handle)

			for _, ed := range tc.expectedDeltas {
				ed.Init(t)
			}

			ctx, cancel := context.WithCancel(context.Background())
			dispatcherDone := make(chan bool)
			go func() {
				d.Run(ctx)
				dispatcherDone <- true
			}()

			// Wait for expected calls to handler to ensure metrics are recorded
			for range tc.expectedCallCount {
				<-handler.HandleChan
			}

			cancel()
			<-dispatcherDone

			// Verify after
			for _, ed := range tc.expectedDeltas {
				assert.NoError(t, ed.Verify(t))
			}
		})
	}
}
