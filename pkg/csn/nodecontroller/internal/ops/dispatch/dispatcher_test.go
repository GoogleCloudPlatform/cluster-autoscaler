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
	"fmt"
	"iter"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops/retry"
	statetest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/state/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/test"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/utils/set"
)

type fakeQueue struct {
	opsCh chan ops.Operation
}

func (m *fakeQueue) Dequeue(ctx context.Context) (ops.Operation, bool) {
	select {
	case op, ok := <-m.opsCh:
		return op, ok
	case <-ctx.Done():
		return ops.Operation{}, false
	}
}

func (m *fakeQueue) Enqueue(o ops.Operation) error {
	m.opsCh <- o
	return nil
}

type clearPendingOpCall struct {
	Op        ops.OperationType
	NodeNames set.Set[string]
}

type onPermFailureCall struct {
	Op        ops.OperationType
	NodeNames set.Set[string]
}

func toUpdatePendingOpCalls(calls []clearPendingOpCall) []statetest.SetPendingOperationCall {
	setCalls := make([]statetest.SetPendingOperationCall, 0, len(calls))
	for _, call := range calls {
		setCalls = append(setCalls, statetest.SetPendingOperationCall{Pending: false, NodeNames: call.NodeNames, Op: call.Op})
	}
	return setCalls
}

type emittedEventCall struct {
	Op        ops.OperationType
	Success   bool
	NodeNames set.Set[string]
}

type fakeEventEmitter struct {
	mutex sync.Mutex
	calls []emittedEventCall
	// buffers holds the buffers each event was emitted with, in order.
	buffers []map[string]*v1beta1.CapacityBuffer
}

func (f *fakeEventEmitter) emitSuccess(opType ops.OperationType, nodeNames set.Set[string], nodeToBuffer map[string]*v1beta1.CapacityBuffer) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls = append(f.calls, emittedEventCall{
		Op:        opType,
		Success:   true,
		NodeNames: nodeNames,
	})
	f.buffers = append(f.buffers, nodeToBuffer)
}

func (f *fakeEventEmitter) emitFailure(opType ops.OperationType, failedNodes set.Set[string], _ map[string]error, nodeToBuffer map[string]*v1beta1.CapacityBuffer) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls = append(f.calls, emittedEventCall{
		Op:        opType,
		Success:   false,
		NodeNames: failedNodes,
	})
	f.buffers = append(f.buffers, nodeToBuffer)
}

func (f *fakeEventEmitter) emittedCalls() []emittedEventCall {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeEventEmitter) emittedBuffers() []map[string]*v1beta1.CapacityBuffer {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return slices.Clone(f.buffers)
}

type fakeHandler struct {
	mutex          sync.Mutex
	HandleChan     chan ops.OperationType
	Err            error
	NodeErrs       map[string]error
	ErrsHappenOnce bool
}

func (f *fakeHandler) Handle(_ context.Context, op ops.Operation) (ops.Result, error) {
	f.HandleChan <- op.Type
	if f.Err != nil {
		return ops.NewResult(), f.Err
	}
	f.mutex.Lock()
	errs := maps.Clone(f.NodeErrs)
	// errors only work for one call
	if f.ErrsHappenOnce {
		maps.DeleteFunc(f.NodeErrs, func(k string, _ error) bool {
			return op.NodeNames.Has(k)
		})
	}
	f.mutex.Unlock()
	maps.DeleteFunc(errs, func(k string, _ error) bool {
		return !op.NodeNames.Has(k)
	})
	return ops.Result{
		Success: op.NodeNames.Difference(set.KeySet(errs)),
		Errs:    errs,
	}, nil
}

func TestDispatcher(t *testing.T) {
	mig1 := gce.GceRef{Name: "mig1"}

	tests := []struct {
		name                  string
		ops                   []ops.Operation
		workerCount           int
		errs                  map[ops.OperationType]error
		nodeErrs              map[string]error
		handlerErrsHappenOnce bool
		// map of op type to expected count of processed operations
		expectedCounts              map[ops.OperationType]int
		expectedClearPendingOpCalls []clearPendingOpCall
		expectedEventCalls          []emittedEventCall
		expectedOnPermFailureCalls  []onPermFailureCall
	}{
		{
			name: "process_mixed_ops",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1")},
				{MIG: mig1, Type: ops.ConsumeOp, NodeNames: set.New("n2", "n4", "n5")},
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n3")},
			},
			workerCount: 2,
			nodeErrs: map[string]error{
				"n4": errors.New("some-error"),
			},
			handlerErrsHappenOnce: true,
			expectedCounts: map[ops.OperationType]int{
				ops.SuspendOp: 2,
				// Even though only one consume operation is processed,
				// it is expected for node `n4` to be retried because of
				// the per-node error.
				ops.ConsumeOp: 2,
			},
			expectedClearPendingOpCalls: []clearPendingOpCall{
				{Op: ops.SuspendOp, NodeNames: set.New("n1")},
				{Op: ops.ConsumeOp, NodeNames: set.New("n2", "n5")},
				{Op: ops.SuspendOp, NodeNames: set.New("n3")},
				// Separate call for `n4` because of retry.
				{Op: ops.ConsumeOp, NodeNames: set.New("n4")},
			},
			expectedEventCalls: []emittedEventCall{
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1")},
				{Op: ops.ConsumeOp, Success: true, NodeNames: set.New("n2", "n5")},
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n3")},
				// `n4` fails transiently on first attempt (no failure event) and emits success event upon succeeding on retry.
				{Op: ops.ConsumeOp, Success: true, NodeNames: set.New("n4")},
			},
		},
		{
			name:           "empty_queue",
			ops:            []ops.Operation{},
			workerCount:    1,
			expectedCounts: map[ops.OperationType]int{},
		},
		{
			name:           "operation_without_nodes_is_no_op",
			ops:            []ops.Operation{{MIG: mig1, Type: ops.SuspendOp}},
			workerCount:    1,
			expectedCounts: map[ops.OperationType]int{},
		},
		{
			name: "skips_unknown_operation",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1")},
				{MIG: mig1, Type: ops.OperationType(3), NodeNames: set.New("n2")},
				{MIG: mig1, Type: ops.ConsumeOp, NodeNames: set.New("n3")},
			},
			workerCount: 1,
			expectedCounts: map[ops.OperationType]int{
				ops.SuspendOp: 1,
				ops.ConsumeOp: 1,
			},
			expectedClearPendingOpCalls: []clearPendingOpCall{
				{Op: ops.SuspendOp, NodeNames: set.New("n1")},
				{Op: ops.ConsumeOp, NodeNames: set.New("n3")},
			},
			expectedEventCalls: []emittedEventCall{
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1")},
				{Op: ops.ConsumeOp, Success: true, NodeNames: set.New("n3")},
			},
		},
		{
			name: "skips_error",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1")},
				{MIG: mig1, Type: ops.ConsumeOp, NodeNames: set.New("n2")},
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n3")},
			},
			workerCount: 1,
			errs: map[ops.OperationType]error{
				ops.ConsumeOp: errors.New("some-error"),
			},
			expectedCounts: map[ops.OperationType]int{
				ops.SuspendOp: 2,
				ops.ConsumeOp: 1,
			},
			expectedClearPendingOpCalls: []clearPendingOpCall{
				{Op: ops.SuspendOp, NodeNames: set.New("n1")},
				{Op: ops.ConsumeOp, NodeNames: set.New("n2")},
				{Op: ops.SuspendOp, NodeNames: set.New("n3")},
			},
			expectedEventCalls: []emittedEventCall{
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1")},
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n3")},
			},
		},
		{
			name: "permanent_failure_triggers_callback",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.SuspendOp, NodeNames: set.New("n1")},
			},
			workerCount: 1,
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			expectedCounts: map[ops.OperationType]int{
				// first call + 6 retry attempts
				ops.SuspendOp: 7,
			},
			expectedClearPendingOpCalls: []clearPendingOpCall{
				{Op: ops.SuspendOp, NodeNames: set.New("n1")},
			},
			expectedEventCalls: []emittedEventCall{
				{Op: ops.SuspendOp, Success: false, NodeNames: set.New("n1")},
			},
			expectedOnPermFailureCalls: []onPermFailureCall{
				{Op: ops.SuspendOp, NodeNames: set.New("n1")},
			},
		},
		{
			name: "permanent_failure_of_fail_node_op",
			ops: []ops.Operation{
				{MIG: mig1, Type: ops.FailNodeOp, NodeNames: set.New("n1")},
			},
			workerCount: 1,
			nodeErrs: map[string]error{
				"n1": errors.New("some-error"),
			},
			expectedCounts: map[ops.OperationType]int{
				// first call + 6 retry attempts
				ops.FailNodeOp: 7,
			},
			expectedClearPendingOpCalls: []clearPendingOpCall{
				{Op: ops.FailNodeOp, NodeNames: set.New("n1")},
			},
			expectedEventCalls: []emittedEventCall{
				{Op: ops.FailNodeOp, Success: false, NodeNames: set.New("n1")},
			},
			expectedOnPermFailureCalls: []onPermFailureCall{
				{Op: ops.FailNodeOp, NodeNames: set.New("n1")},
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
			emitter := &fakeEventEmitter{}
			var onPermFailureCalls []onPermFailureCall
			d := NewDispatcher(
				tc.workerCount,
				retry.Config{
					MaxRetries:   6,
					InitialDelay: 5 * time.Nanosecond,
					MaxDelay:     10 * time.Nanosecond,
				},
				q,
				func(op ops.OperationType, nodeNames set.Set[string]) {
					sm.SetPendingOperation(op, false, nodeNames)
				},
				func(op ops.OperationType, nodeNames set.Set[string]) {
					onPermFailureCalls = append(onPermFailureCalls, onPermFailureCall{Op: op, NodeNames: nodeNames})
				},
				sm.GetAssignedBuffers,
				emitter,
				// No experiments manager: nodes are released once the batch is done.
				nil,
			)

			handlers := make(map[ops.OperationType]*fakeHandler)
			handleChan := make(chan ops.OperationType, len(tc.ops))
			for _, opType := range []ops.OperationType{ops.SuspendOp, ops.ConsumeOp, ops.FailNodeOp} {
				handler := &fakeHandler{
					HandleChan:     handleChan,
					Err:            tc.errs[opType],
					NodeErrs:       maps.Clone(tc.nodeErrs),
					ErrsHappenOnce: tc.handlerErrsHappenOnce,
				}
				handlers[opType] = handler
				d.RegisterHandler(opType, handler.Handle)
			}
			ctx, cancel := context.WithCancel(context.Background())
			// Ensure cleanup of the cancellation goroutine in Run
			defer cancel()

			// Run blocks until workers exit (which happens when opsCh is drained)
			dispatcherDone := make(chan bool)
			go func() {
				d.Run(ctx)
				dispatcherDone <- true
			}()

			opCounter := make(map[ops.OperationType]int)
			// TODO(b/493892863): Consider refactoring this part to make errors
			// clearer and avoid timeouts.
			for !maps.Equal(opCounter, tc.expectedCounts) {
				opCounter[<-handleChan]++
			}
			close(opsCh)
			<-dispatcherDone
			assert.ElementsMatch(t, toUpdatePendingOpCalls(tc.expectedClearPendingOpCalls), sm.GetPendingOperationUpdateCalls())
			assert.ElementsMatch(t, tc.expectedOnPermFailureCalls, onPermFailureCalls)
			assert.Zero(t, d.NodesAwaitingRetry())
			assert.ElementsMatch(t, tc.expectedEventCalls, emitter.emittedCalls())
		})
	}
}

// TestDispatcher_StreamedOutcomes checks that only the first outcome streamed
// for each node of the batch counts, and that a node with no outcome is retried.
func TestDispatcher_StreamedOutcomes(t *testing.T) {
	failed := errors.New("failed")
	tests := []struct {
		name     string
		outcomes []outcome
	}{
		{
			name:     "success_and_failure",
			outcomes: []outcome{{"n1", nil}, {"n2", failed}},
		},
		{
			name: "ignores_repeated_and_unknown_nodes",
			outcomes: []outcome{
				{"unknown", nil},
				{"n1", nil}, {"n1", nil}, {"n1", failed},
				{"n2", failed}, {"n2", nil},
			},
		},
		{
			name:     "retries_node_without_outcome",
			outcomes: []outcome{{"n1", nil}},
		},
	}
	for _, tc := range tests {
		for _, releaseEarly := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s_release_early=%t", tc.name, releaseEarly), func(t *testing.T) {
				d := newOneShotDispatcher(releaseEarly, "n1", "n2")
				d.stream(streamOf(tc.outcomes...))
				successes := expectSuspendSuccesses(t, 1)

				d.run(t.Context())

				assert.Equal(t, [][]string{{"n1"}}, d.cleared(), "only n1 should be released, once")
				assert.Equal(t, 1, d.awaitingRetry(), "only n2 should be retried")
				assert.NoError(t, successes.Verify(t), "only n1 should be counted as a success, once")
				assert.Equal(t, []emittedEventCall{{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1")}}, d.events.emittedCalls())
			})
		}
	}
}

// TestDispatcher_ReleaseTiming checks when succeeded nodes are released: with
// ReleaseNodesEarly on, each one as soon as its success is streamed, while the
// rest of the batch is in progress; with it off, all of them together once the
// batch is done. Either way, one success event covers the whole batch, once the
// batch is done.
func TestDispatcher_ReleaseTiming(t *testing.T) {
	tests := []struct {
		name                string
		releaseEarly        bool
		wantClearedBeforeN2 [][]string
		wantCleared         [][]string
		wantEventsBeforeN2  []emittedEventCall
		wantEvents          []emittedEventCall
	}{
		{
			name:                "release_early",
			releaseEarly:        true,
			wantClearedBeforeN2: [][]string{{"n1"}},
			wantCleared:         [][]string{{"n1"}, {"n2"}},
			wantEventsBeforeN2:  nil,
			wantEvents: []emittedEventCall{
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1", "n2")},
			},
		},
		{
			name:                "release_once_batch_is_done",
			releaseEarly:        false,
			wantClearedBeforeN2: nil,
			wantCleared:         [][]string{{"n1", "n2"}},
			wantEventsBeforeN2:  nil,
			wantEvents: []emittedEventCall{
				{Op: ops.SuspendOp, Success: true, NodeNames: set.New("n1", "n2")},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := newOneShotDispatcher(tc.releaseEarly, "n1", "n2")
			var clearedBeforeN2 [][]string
			var eventsBeforeN2 []emittedEventCall
			d.stream(func(yield func(string, error) bool) {
				yield("n1", nil)
				clearedBeforeN2 = d.cleared()
				eventsBeforeN2 = d.events.emittedCalls()
				yield("n2", nil)
			})

			d.run(t.Context())

			assert.Equal(t, tc.wantClearedBeforeN2, clearedBeforeN2)
			assert.Equal(t, tc.wantCleared, d.cleared())
			assert.Equal(t, tc.wantEventsBeforeN2, eventsBeforeN2)
			assert.Equal(t, tc.wantEvents, d.events.emittedCalls())
		})
	}
}

// TestDispatcher_BuffersLookedUpBeforeRelease checks that the events get each
// node's buffer as it was before the node was released, as a released node may
// no longer be tracked.
func TestDispatcher_BuffersLookedUpBeforeRelease(t *testing.T) {
	buffer := &v1beta1.CapacityBuffer{}
	tests := []struct {
		name       string
		err        error
		maxRetries int
	}{
		{name: "success_event", err: nil, maxRetries: 1},
		// No retries left, so the failure is permanent and gets an event.
		{name: "failure_event", err: errors.New("failed"), maxRetries: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := newOneShotDispatcherWithRetries(tc.maxRetries, true, "n1")
			d.buffers = map[string]*v1beta1.CapacityBuffer{"n1": buffer}
			// Once released, n1 is no longer tracked, so it loses its buffer.
			d.onClear = func() { d.forgetBuffer("n1") }
			d.stream(streamOf(outcome{"n1", tc.err}))

			d.run(t.Context())

			assert.Equal(t, []map[string]*v1beta1.CapacityBuffer{{"n1": buffer}}, d.events.emittedBuffers())
		})
	}
}

// TestDispatcher_NilStreamRetriesBatch checks that a handler returning neither
// a stream nor an error doesn't crash the Dispatcher: the whole batch is
// retried, as if the handler reported on no node.
func TestDispatcher_NilStreamRetriesBatch(t *testing.T) {
	for _, releaseEarly := range []bool{true, false} {
		t.Run(fmt.Sprintf("release_early=%t", releaseEarly), func(t *testing.T) {
			d := newOneShotDispatcher(releaseEarly, "n1", "n2")
			d.stream(nil)
			successes := expectSuspendSuccesses(t, 0)

			d.run(t.Context())

			assert.Empty(t, d.cleared(), "no node should be released")
			assert.Equal(t, 2, d.awaitingRetry(), "both nodes should be retried")
			assert.NoError(t, successes.Verify(t), "no node should be counted as a success")
			assert.Empty(t, d.events.emittedCalls())
		})
	}
}

// oneShotDispatcher runs a single-worker Dispatcher, built with NewDispatcher,
// whose queue holds one SUSPEND op, so run returns once the op is handled.
// Retries are scheduled an hour out, so none runs during a test.
type oneShotDispatcher struct {
	dispatcher *Dispatcher
	events     *fakeEventEmitter
	// onClear, if set before run, is called on each clearPendingOperation call.
	onClear func()

	mu     sync.Mutex
	clears [][]string
	// buffers is what assignedBuffers finds, like the buffers the NodeStateManager
	// tracks.
	buffers map[string]*v1beta1.CapacityBuffer
}

// newOneShotDispatcher returns a oneShotDispatcher over nodeNames, with the
// ReleaseNodesEarly experiment set to releaseEarly.
func newOneShotDispatcher(releaseEarly bool, nodeNames ...string) *oneShotDispatcher {
	return newOneShotDispatcherWithRetries(1, releaseEarly, nodeNames...)
}

// newOneShotDispatcherWithRetries is newOneShotDispatcher with maxRetries
// retries per node.
func newOneShotDispatcherWithRetries(maxRetries int, releaseEarly bool, nodeNames ...string) *oneShotDispatcher {
	queue := make(chan ops.Operation, 1)
	queue <- ops.Operation{MIG: gce.GceRef{Name: "mig1"}, Type: ops.SuspendOp, NodeNames: set.New(nodeNames...)}
	close(queue)

	d := &oneShotDispatcher{events: &fakeEventEmitter{}}
	retryCfg := retry.Config{MaxRetries: maxRetries, InitialDelay: time.Hour, MaxDelay: time.Hour}
	em := experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{experiments.ColdStandbyNodesReleaseNodesEarly: releaseEarly}, nil)
	d.dispatcher = NewDispatcher(1, retryCfg, &fakeQueue{opsCh: queue}, d.recordClear, nil, d.assignedBuffers, d.events, em)
	return d
}

// stream makes the SUSPEND handler stream outcomes.
func (d *oneShotDispatcher) stream(outcomes iter.Seq2[string, error]) {
	d.dispatcher.registerStreamingHandler(ops.SuspendOp, func(context.Context, ops.Operation) (iter.Seq2[string, error], error) {
		return outcomes, nil
	})
}

// run runs the Dispatcher until the op is handled.
func (d *oneShotDispatcher) run(ctx context.Context) {
	d.dispatcher.Run(ctx)
}

func (d *oneShotDispatcher) recordClear(_ ops.OperationType, nodeNames set.Set[string]) {
	if d.onClear != nil {
		d.onClear()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clears = append(d.clears, nodeNames.SortedList())
}

// cleared returns the nodes of each clearPendingOperation call so far, in order.
func (d *oneShotDispatcher) cleared() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.clears)
}

// assignedBuffers returns the buffers of nodeNames, as
// NodeStateManager.GetAssignedBuffers does: nodes without one are left out.
func (d *oneShotDispatcher) assignedBuffers(nodeNames ...string) map[string]*v1beta1.CapacityBuffer {
	d.mu.Lock()
	defer d.mu.Unlock()
	found := make(map[string]*v1beta1.CapacityBuffer)
	for _, nodeName := range nodeNames {
		if buffer, ok := d.buffers[nodeName]; ok {
			found[nodeName] = buffer
		}
	}
	return found
}

// forgetBuffer drops the buffer of nodeName, like for a node that is no longer
// tracked.
func (d *oneShotDispatcher) forgetBuffer(nodeName string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.buffers, nodeName)
}

// awaitingRetry returns the number of nodes with a retry scheduled.
func (d *oneShotDispatcher) awaitingRetry() int {
	return d.dispatcher.NodesAwaitingRetry()
}

type outcome struct {
	node string
	err  error
}

func streamOf(outcomes ...outcome) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for _, o := range outcomes {
			if !yield(o.node, o.err) {
				return
			}
		}
	}
}

// expectSuspendSuccesses starts watching the count of first-attempt SUSPEND
// successes. Verify then checks it grew by expected; it checks the growth, as
// all tests share the metric.
func expectSuspendSuccesses(t *testing.T, expected float64) *test.MetricDelta {
	t.Helper()
	d := test.NewMetricDelta(test.ExpectedValue(expected), opResultsTotal, []string{ops.SuspendOp.String(), string(opSuccess), "0", ops.ErrorCodeNone})
	d.Init(t)
	return d
}
