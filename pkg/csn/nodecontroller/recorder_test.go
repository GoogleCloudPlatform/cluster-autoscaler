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

package nodecontroller

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	cbv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/client-go/kubernetes/fake"
	kube_record "k8s.io/client-go/tools/record"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/ops/dispatch"
)

func TestEventRecorder_PerReasonAndBufferIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec, sink := newTestRecorder(t)
		buf1 := makeTestBuffer("default", "cb-1")
		buf2 := makeTestBuffer("default", "cb-2")

		// Drain all 25 burst tokens for StandbyBufferNodesSuspended on buf1 (9 individual
		// Creates + 1 aggregate Create + 15 aggregate Patches = 25 writes), plus 3 extra
		// Suspended events that must be throttled at t=0.
		for i := range 28 {
			rec.Event(buf1, v1.EventTypeNormal, dispatch.StandbyBufferNodesSuspended, fmt.Sprintf("Suspended node-%d", i))
		}
		synctest.Wait()

		suspendedOps := sink.drain()
		require.Len(t, suspendedOps, 25)
		assert.Equal(t, eventSourceComponent, suspendedOps[0].event.Source.Component)

		// With StandbyBufferNodesSuspended's bucket empty at t=0, other reasons/types on
		// buf1 and the same reason on buf2 must still be recorded independently.
		rec.Event(buf1, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, "Consumed node-a")
		rec.Event(buf1, v1.EventTypeWarning, dispatch.StandbyBufferSuspendFailed, "Suspend failed node-b")
		rec.Event(buf1, v1.EventTypeNormal, dispatch.StandbyBufferNodesSuspended, "Suspended node-28") // throttled: bucket exhausted above
		rec.Event(buf2, v1.EventTypeNormal, dispatch.StandbyBufferNodesSuspended, "Suspended buf2-node-1")
		synctest.Wait()

		isolatedOps := sink.drain()
		require.Len(t, isolatedOps, 3)
		assert.Equal(t, []string{
			"cb-1:" + dispatch.StandbyBufferNodesConsumed,
			"cb-1:" + dispatch.StandbyBufferSuspendFailed,
			"cb-2:" + dispatch.StandbyBufferNodesSuspended,
		}, []string{
			isolatedOps[0].event.InvolvedObject.Name + ":" + isolatedOps[0].event.Reason,
			isolatedOps[1].event.InvolvedObject.Name + ":" + isolatedOps[1].event.Reason,
			isolatedOps[2].event.InvolvedObject.Name + ":" + isolatedOps[2].event.Reason,
		})
	})
}

func TestEventRecorder_RapidChurnCompactsAt10AndFlushesAfter10sRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec, sink := newTestRecorder(t)
		buf := makeTestBuffer("default", "cb-storm")

		// Emit 30 distinct events in the same instant (t=0):
		// - Events 1..9: 9 individual Creates
		// - Event 10: 1 aggregate Create ("(combined from similar events): ...")
		// - Events 11..25: 15 in-place Patches (Count: 2..16), exhausting BurstSize=25
		// - Events 26..30: incremented in memory (Count: 17..21), HTTP Patch skipped
		for i := 1; i <= 30; i++ {
			rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, fmt.Sprintf("Consumed node-%02d", i))
		}
		synctest.Wait()

		initialOps := sink.drain()
		require.Len(t, initialOps, 25)
		for i := range 9 {
			assert.Equal(t, sinkOpCreate, initialOps[i].kind)
			assert.Equal(t, fmt.Sprintf("Consumed node-%02d", i+1), initialOps[i].event.Message)
		}
		assert.Equal(t, sinkOpCreate, initialOps[9].kind)
		assert.True(t, strings.HasPrefix(initialOps[9].event.Message, "(combined from similar events): "))
		assert.Equal(t, int32(1), initialOps[9].event.Count)

		for i := 10; i < 25; i++ {
			assert.Equal(t, sinkOpPatch, initialOps[i].kind)
		}
		assert.Equal(t, int32(16), initialOps[24].event.Count)

		// At 9s (0.9 tokens accrued at 0.1 QPS), <1 token is available: event 31 is
		// counted in memory (Count: 22) without writing to the sink.
		time.Sleep(9 * time.Second)
		rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, "Consumed node-31")
		synctest.Wait()
		assert.Empty(t, sink.drain())

		// At 10s (9s + 1s), 1 full token has refilled: arriving event 32 flushes a
		// single Patch syncing the cumulative Count (32 - 9 = 23).
		time.Sleep(1 * time.Second)
		rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, "Consumed node-32")
		synctest.Wait()

		flushed := sink.drain()
		require.Len(t, flushed, 1)
		assert.Equal(t, sinkOpPatch, flushed[0].kind)
		assert.Equal(t, int32(23), flushed[0].event.Count)
		assert.Contains(t, flushed[0].event.Message, "Consumed node-32")

		// At exactly 30s idle (interval == MaxIntervalInSeconds, not > 30s), the
		// aggregation streak stays active and 3 tokens have refilled: emitting 4
		// events sends 3 in-place Patches (Count: 24..26), draining all 3 tokens,
		// and throttles event 36 in memory (Count: 27) so the bucket is empty again.
		time.Sleep(30 * time.Second)
		for i := 33; i <= 36; i++ {
			rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, fmt.Sprintf("Consumed node-%02d", i))
		}
		synctest.Wait()

		stillAggregated := sink.drain()
		require.Len(t, stillAggregated, 3)
		for i, op := range stillAggregated {
			assert.Equal(t, sinkOpPatch, op.kind)
			assert.Equal(t, int32(24+i), op.event.Count)
		}

		// After >30s of quiet (31s) starting from that exhausted bucket, the streak
		// resets to individual mode with 3 refilled tokens: a 3-zone regional wave
		// (events 37..39) records all 3 individual Creates with zero drops, while a
		// 4th simultaneous event (40) is throttled.
		time.Sleep(31 * time.Second)
		for i := 37; i <= 40; i++ {
			rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, fmt.Sprintf("Consumed node-%02d", i))
		}
		synctest.Wait()

		afterQuiet := sink.drain()
		require.Len(t, afterQuiet, 3)
		for i := range 3 {
			assert.Equal(t, sinkOpCreate, afterQuiet[i].kind)
			assert.Equal(t, fmt.Sprintf("Consumed node-%02d", 37+i), afterQuiet[i].event.Message)
		}
	})
}

// TestNewEventRecorder_ClientSinkWiring verifies that the exported NewEventRecorder
// persists CapacityBuffer events to CoreV1().Events and safely handles a nil client.
func TestNewEventRecorder_ClientSinkWiring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := makeTestBuffer("default", "cb-smoke")

		client := fake.NewSimpleClientset()
		rec := NewEventRecorder(t.Context(), client)
		require.NotNil(t, rec)
		rec.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesSuspended, "Suspended node-1")
		synctest.Wait()

		events, err := client.CoreV1().Events("default").List(t.Context(), metav1.ListOptions{})
		require.NoError(t, err)
		require.Len(t, events.Items, 1)
		recorded := events.Items[0]
		assert.Equal(t, "CapacityBuffer", recorded.InvolvedObject.Kind)
		assert.Equal(t, cbv1beta1.SchemeGroupVersion.String(), recorded.InvolvedObject.APIVersion)
		assert.Equal(t, buf.Name, recorded.InvolvedObject.Name)
		assert.Equal(t, eventSourceComponent, recorded.Source.Component)
		assert.Equal(t, dispatch.StandbyBufferNodesSuspended, recorded.Reason)
		assert.Equal(t, "Suspended node-1", recorded.Message)

		recNil := NewEventRecorder(t.Context(), nil)
		require.NotNil(t, recNil)
		recNil.Event(buf, v1.EventTypeNormal, dispatch.StandbyBufferNodesConsumed, "Consumed node-1")
		synctest.Wait()
	})
}

type sinkOpKind string

const (
	sinkOpCreate sinkOpKind = "create"
	sinkOpPatch  sinkOpKind = "patch"
)

type sinkOp struct {
	kind  sinkOpKind
	event *v1.Event
}

// channelEventSink records Create/Update/Patch calls in memory without hitting
// fake.Clientset's same-nanosecond Event.Name uniqueness check under synctest.
// client-go's eventObserve populates Count, Message, Name, FirstTimestamp, and
// LastTimestamp on the *v1.Event before invoking Patch.
type channelEventSink chan sinkOp

func (s channelEventSink) Create(event *v1.Event) (*v1.Event, error) {
	cp := event.DeepCopy()
	s <- sinkOp{kind: sinkOpCreate, event: cp}
	return cp, nil
}

func (s channelEventSink) Update(event *v1.Event) (*v1.Event, error) {
	return s.Create(event)
}

func (s channelEventSink) Patch(event *v1.Event, _ []byte) (*v1.Event, error) {
	cp := event.DeepCopy()
	s <- sinkOp{kind: sinkOpPatch, event: cp}
	return cp, nil
}

func (s channelEventSink) drain() []sinkOp {
	var ops []sinkOp
	for {
		select {
		case op := <-s:
			ops = append(ops, op)
		default:
			return ops
		}
	}
}

func newTestRecorder(t *testing.T) (kube_record.EventRecorder, channelEventSink) {
	t.Helper()
	sink := make(channelEventSink, 128)
	return newEventRecorder(t.Context(), sink), sink
}

func makeTestBuffer(namespace, name string) *cbv1beta1.CapacityBuffer {
	return &cbv1beta1.CapacityBuffer{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			UID:       types.UID("uid-" + namespace + "-" + name),
		},
	}
}
