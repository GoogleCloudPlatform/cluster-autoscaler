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
	"iter"
	"maps"
	"math"
	"strconv"
	"sync"
	"time"

	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops/retry"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"k8s.io/utils/set"
)

const (
	logPrefix = "CSN Operation Dispatcher:"
)

// errNoOutcome fails the nodes of a batch that the handler never reported on.
var errNoOutcome = errors.New("handler reported no outcome for the node")

type Queue interface {
	Dequeue(ctx context.Context) (ops.Operation, bool)
	Enqueue(o ops.Operation) error
}
type ClearPendingOperationF func(op ops.OperationType, nodeNames set.Set[string])
type OnPermanentFailureF func(op ops.OperationType, nodeNames set.Set[string])

// AssignedBuffersF returns the CapacityBuffer assigned to each of nodeNames,
// leaving out the nodes without one.
type AssignedBuffersF func(nodeNames ...string) map[string]*v1beta1.CapacityBuffer

type eventEmitter interface {
	emitSuccess(opType ops.OperationType, nodeNames set.Set[string], nodeToBuffer map[string]*v1beta1.CapacityBuffer)
	emitFailure(opType ops.OperationType, failedNodes set.Set[string], errs map[string]error, nodeToBuffer map[string]*v1beta1.CapacityBuffer)
}

// Dispatcher is responsible for starting up and coordinating worker
// goroutines which perform operations related to Cold Standby Nodes.
type Dispatcher struct {
	queue                 Queue
	clearPendingOperation ClearPendingOperationF
	onPermanentFailure    OnPermanentFailureF
	assignedBuffers       AssignedBuffersF
	handlers              map[ops.OperationType]streamingHandler
	workerCount           int
	backoffManager        *retry.BackoffManager
	eventEmitter          eventEmitter
	// experimentsManager says whether nodes are released as soon as the handler
	// reports them, rather than once the whole batch is done.
	experimentsManager experiments.Manager
}

// streamingHandler processes op and streams the outcome of each node as soon as
// it is known: (nodeName, nil) once all work for the node in op is finished, or
// (nodeName, err) if the node failed. A non-nil error rejects the whole op
// before any outcome is streamed; after that, failures are streamed per node.
//
// The handler:
//   - streams each node in op.NodeNames once, and no others;
//   - calls yield from the goroutine running the iterator, never concurrently
//     (handlers with worker goroutines funnel outcomes through a channel).
//
// The Dispatcher always reads the whole stream without stopping early.
type streamingHandler func(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error)

// streamResult adapts a handler that returns the Result of the whole batch at
// once into a streamingHandler. A node in both res.Success and res.Errs counts
// as a success.
//
// TODO(b/575732112): Remove streamResult and streamingHandler once handlers
// stream their outcomes, and make ops.OperationHandler streaming instead.
func streamResult(handler ops.OperationHandler) streamingHandler {
	return func(ctx context.Context, op ops.Operation) (iter.Seq2[string, error], error) {
		res, err := handler(ctx, op)
		if err != nil {
			return nil, err
		}
		outcomes := make(map[string]error, len(res.Errs)+len(res.Success))
		maps.Copy(outcomes, res.Errs)
		for nodeName := range res.Success {
			outcomes[nodeName] = nil
		}
		return maps.All(outcomes), nil
	}
}

// NewDispatcher returns a concrete Dispatcher struct.
// It uses the queue to dequeue and enqueue operations.
func NewDispatcher(workerCount int, retryCfg retry.Config, queue Queue, clearOpF ClearPendingOperationF, onPermFailureF OnPermanentFailureF, assignedBuffersF AssignedBuffersF, emitter eventEmitter, em experiments.Manager) *Dispatcher {
	if assignedBuffersF == nil {
		// Without a lookup, no node has a buffer, so no event is written.
		assignedBuffersF = func(...string) map[string]*v1beta1.CapacityBuffer { return nil }
	}
	return &Dispatcher{
		queue:                 queue,
		clearPendingOperation: clearOpF,
		onPermanentFailure:    onPermFailureF,
		assignedBuffers:       assignedBuffersF,
		handlers:              make(map[ops.OperationType]streamingHandler),
		workerCount:           workerCount,
		backoffManager: retry.NewBackoffManager(
			clock.RealClock{},
			retryCfg,
			queue.Enqueue,
		),
		eventEmitter:       emitter,
		experimentsManager: em,
	}
}

func (d *Dispatcher) RegisterHandler(opType ops.OperationType, handler ops.OperationHandler) {
	d.registerStreamingHandler(opType, streamResult(handler))
}

// registerStreamingHandler registers a handler that streams the outcome of each
// node.
//
// TODO(b/575732112): Fold into RegisterHandler once ops.OperationHandler
// streams.
func (d *Dispatcher) registerStreamingHandler(opType ops.OperationType, handler streamingHandler) {
	d.handlers[opType] = handler
}

func (d *Dispatcher) Run(ctx context.Context) {
	go d.backoffManager.Run(ctx)

	var wg sync.WaitGroup
	for i := 0; i < d.workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.workerLoop(ctx)
		}()
	}
	wg.Wait()
}

func (d *Dispatcher) workerLoop(ctx context.Context) {
	for {
		op, ok := d.queue.Dequeue(ctx)
		if !ok {
			return
		}
		if len(op.NodeNames) == 0 {
			// No point in processing an operation without nodes.
			continue
		}
		klog.V(4).Infof("%s starting op %q for nodes: %v", logPrefix, op.Type.String(), op.NodeNames)

		handler, ok := d.handlers[op.Type]
		if !ok {
			klog.Errorf("%s no handler for operation type %v", logPrefix, op.Type)
			continue
		}

		beforeOp := time.Now()
		outcomes, err := handler(ctx, op)
		if err != nil {
			d.observeBatchLatency(op, batchError, beforeOp)
			klog.Errorf("%s error handling operation %v: %v", logPrefix, op, err)
			d.clearPendingOperation(op.Type, op.NodeNames)
			continue
		}

		res := d.processOutcomes(op, outcomes)
		d.observeBatchLatency(op, batchStatusFor(res), beforeOp)
		if len(res.Success) > 0 {
			klog.V(4).Infof("%s op %q returned successfully for nodes: %v", logPrefix, op.Type.String(), res.Success)
		}
		d.handleBackoff(op, res)
	}
}

// processOutcomes releases the nodes the handler reports as succeeded, and
// collects failed nodes for handleBackoff. With ReleaseNodesEarly on, each node
// is released as soon as its success is reported; otherwise, all of them are
// released once the stream ends. Only the first outcome of each node in
// op.NodeNames counts; anything else is logged and ignored. A node the handler
// never reports on fails, so it is retried rather than left pending.
func (d *Dispatcher) processOutcomes(op ops.Operation, outcomes iter.Seq2[string, error]) ops.Result {
	res := ops.NewResult()
	// Read once per batch, so a batch never mixes the two behaviors.
	releaseEarly := d.releaseNodesEarlyEnabled()
	// The success event is emitted once for the whole batch, after the stream
	// ends, as the event recorder drops repeated events. The nodes' buffers are
	// looked up now, since a node's buffer may change once it is released.
	var nodeToBuffer map[string]*v1beta1.CapacityBuffer
	if d.eventEmitter != nil {
		nodeToBuffer = d.assignedBuffers(op.NodeNames.UnsortedList()...)
	}
	if outcomes == nil {
		// A handler bug: rather than crash, read it as a stream that reports on
		// no node, so the whole batch is retried.
		outcomes = func(func(string, error) bool) {}
	}
	for nodeName, err := range outcomes {
		if !op.NodeNames.Has(nodeName) {
			klog.Warningf("%s op %q: ignoring node %q outside the batch", logPrefix, op.Type, nodeName)
			continue
		}
		if seenIn(nodeName, res) {
			klog.Warningf("%s op %q: ignoring repeated outcome for node %q (err: %v)", logPrefix, op.Type, nodeName, err)
			continue
		}

		if err != nil {
			res.Errs[nodeName] = err
			continue
		}
		res.Success.Insert(nodeName)
		if releaseEarly {
			d.releaseNodes(op.Type, set.New(nodeName))
		}
	}
	if !releaseEarly && len(res.Success) > 0 {
		d.releaseNodes(op.Type, res.Success)
	}
	if d.eventEmitter != nil && len(res.Success) > 0 {
		d.eventEmitter.emitSuccess(op.Type, res.Success, nodeToBuffer)
	}
	if len(res.Success)+len(res.Errs) < len(op.NodeNames) {
		missing := set.New[string]()
		for nodeName := range op.NodeNames {
			if !seenIn(nodeName, res) {
				missing.Insert(nodeName)
			}
		}
		klog.Warningf("%s op %q: handler reported no outcome for %d nodes, retrying them: %v", logPrefix, op.Type, missing.Len(), missing.UnsortedList())
		res.AddErrForNodeSet(errNoOutcome, missing)
	}
	return res
}

func seenIn(nodeName string, res ops.Result) bool {
	return res.Success.Has(nodeName) || res.Errs[nodeName] != nil
}

// releaseNodes counts the nodes' success, resets their retry counts, and clears
// their pending operation, so the nodes are free for their next operation.
//
// The retry counts are reset before the pending operation is cleared, so a new
// operation starting right after cannot have its retries wiped.
func (d *Dispatcher) releaseNodes(opType ops.OperationType, nodeNames set.Set[string]) {
	d.countAndTrackByRetryCount(opType, opSuccess, nodeNames, d.backoffManager.RetryCountsForNodes(opType, nodeNames), nil)
	d.backoffManager.ClearRetryCount(opType, nodeNames)
	d.clearPendingOperation(opType, nodeNames)
}

// releaseNodesEarlyEnabled reports whether each node is released as soon as the
// handler reports it succeeded, rather than once the whole batch is done.
func (d *Dispatcher) releaseNodesEarlyEnabled() bool {
	return d.experimentsManager != nil && d.experimentsManager.DirectLaunchBoolFlag(experiments.ColdStandbyNodesReleaseNodesEarly)
}

func (d *Dispatcher) observeBatchLatency(op ops.Operation, status batchStatus, beforeOp time.Time) {
	nodeCountLog2 := math.Log2(float64(len(op.NodeNames)))
	opLatencySeconds.WithLabelValues(op.Type.String(), strconv.Itoa(int(nodeCountLog2)), string(status)).Observe(time.Since(beforeOp).Seconds())
}

// batchStatusFor returns the status of a completed batch: batchWithFailures if
// any node failed, batchSuccess otherwise.
func batchStatusFor(res ops.Result) batchStatus {
	if len(res.Errs) > 0 {
		return batchWithFailures
	}
	return batchSuccess
}

// NodesAwaitingRetry returns the number of node-opType pairs that
// are still waiting to be retried.
func (d *Dispatcher) NodesAwaitingRetry() int {
	return len(d.backoffManager.RetryCounts())
}

// handleBackoff schedules retries (or handles permanent failures) for res.Errs.
// Succeeded nodes already had their retry counts cleared in releaseNodes.
func (d *Dispatcher) handleBackoff(op ops.Operation, res ops.Result) {
	if len(res.Errs) == 0 {
		return
	}
	klog.V(4).Infof("%s nodes to enter backoff for op %q: %v", logPrefix, op.Type.String(), res.Errs)

	attempts := d.backoffManager.RetryCountsForNodes(op.Type, set.KeySet(res.Errs))

	backoffResult := d.backoffManager.AddFailedNodes(op, set.KeySet(res.Errs))

	// Track retryable failures (nodes processed for backoff)
	if len(backoffResult.BackedOffNodes) > 0 {
		d.countAndTrackByRetryCount(op.Type, opRetryFailure, backoffResult.BackedOffNodes, attempts, res.Errs)
	}

	if len(backoffResult.FailedNodes) == 0 {
		return
	}

	// Track permanent failures
	d.countAndTrackByRetryCount(op.Type, opFailure, backoffResult.FailedNodes, attempts, res.Errs)

	// If the operation is considered a permanent failure,
	// then pending operation should be cleared.
	if d.eventEmitter != nil {
		nodeToBuffer := d.assignedBuffers(backoffResult.FailedNodes.UnsortedList()...)
		d.eventEmitter.emitFailure(op.Type, backoffResult.FailedNodes, res.Errs, nodeToBuffer)
	}
	if d.onPermanentFailure != nil {
		d.onPermanentFailure(op.Type, backoffResult.FailedNodes)
	}
	d.clearPendingOperation(op.Type, backoffResult.FailedNodes)
}

type attemptKey struct {
	attempt int
	code    string
}

func (d *Dispatcher) countAndTrackByRetryCount(opType ops.OperationType, status opStatus, nodeNames set.Set[string], attempts map[string]int, errs map[string]error) {
	counts := make(map[attemptKey]int)
	for nodeName := range nodeNames {
		code := ops.ErrorCodeNone
		if status != opSuccess && errs != nil {
			code = ops.ExtractErrorCode(errs[nodeName])
		}
		counts[attemptKey{attempt: attempts[nodeName], code: code}]++
	}
	for ac, count := range counts {
		opResultsTotal.WithLabelValues(opType.String(), string(status), strconv.Itoa(ac.attempt), ac.code).Add(float64(count))
	}
}
