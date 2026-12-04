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

package state

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/nodecontroller/internal/test"
)

// Basic integration test, relies on the core logic being tested
// in the NodeStateManager package.
func TestNodeStateManager_InformerAdapter(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	eventChan := make(chan NodeEvent, 10)
	m := NewNodeStateManagerFromInformer(
		informerFactory,
		WithEventHandler(func(e NodeEvent) {
			eventChan <- e
		}),
	)
	mustRunManager(t, m)
	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactory.Start(stopCh)
	informerFactory.WaitForCacheSync(stopCh)

	nodeName := "test-node"
	node := test.CreateNode(nodeName, test.StateOpt(csn.NodeStateChilling))

	// 1. Add CSN node (Chilling)
	_, err := client.CoreV1().Nodes().Create(t.Context(), node, metav1.CreateOptions{})
	assert.NoError(t, err)
	ev := mustNextEvent(t, eventChan)
	if assert.IsType(t, NodeAdded{}, ev) {
		added := ev.(NodeAdded)
		assert.Equal(t, csn.NodeStateChilling, added.State)
	}

	tn, ok := m.Get(nodeName)
	assert.True(t, ok)
	assert.Equal(t, csn.NodeStateChilling, tn.State)

	// 2. Transition Chilling -> Suspended
	suspendedNode, err := csn.SetNodeAs(node.DeepCopy(), csn.NodeStateSuspended)
	assert.NoError(t, err)
	_, err = client.CoreV1().Nodes().Update(t.Context(), suspendedNode, metav1.UpdateOptions{})
	assert.NoError(t, err)
	ev = mustNextEvent(t, eventChan)
	if assert.IsType(t, NodeUpdated{}, ev) {
		updated := ev.(NodeUpdated)
		assert.Equal(t, csn.NodeStateSuspended, updated.NewState)
	}

	tn, ok = m.Get(nodeName)
	assert.True(t, ok)
	assert.Equal(t, csn.NodeStateSuspended, tn.State)

	// 3. Delete node
	err = client.CoreV1().Nodes().Delete(t.Context(), nodeName, metav1.DeleteOptions{})
	assert.NoError(t, err)
	assert.IsType(t, NodeUntracked{}, mustNextEvent(t, eventChan))
	assert.IsType(t, NodeDeleted{}, mustNextEvent(t, eventChan))

	_, ok = m.Get(nodeName)
	assert.False(t, ok)
}

// Deletions missed by the watch are delivered on relist as
// cache.DeletedFinalStateUnknown tombstones.
func TestNodeStateManager_InformerAdapter_Tombstone(t *testing.T) {
	client := fake.NewSimpleClientset()
	// The first watch is driven by the test. Later watches fall through to the
	// default reactor, otherwise the informer would re-watch a stopped watcher.
	watcher := watch.NewFake()
	var watchCalled atomic.Bool
	client.PrependWatchReactor("nodes", func(k8stesting.Action) (bool, watch.Interface, error) {
		if watchCalled.Swap(true) {
			return false, nil, nil
		}
		return true, watcher, nil
	})
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	events := make(chan NodeEvent, 10)
	m := NewNodeStateManagerFromInformer(
		informerFactory,
		WithEventHandler(func(e NodeEvent) {
			events <- e
		}),
	)
	mustRunManager(t, m)
	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactory.Start(stopCh)
	informerFactory.WaitForCacheSync(stopCh)

	nodeName := "test-node"
	node := test.CreateNode(nodeName, test.StateOpt(csn.NodeStateChilling))

	// 1. Add CSN node (Chilling)
	watcher.Add(node)
	ev := mustNextEvent(t, events)
	if assert.IsType(t, NodeAdded{}, ev) {
		added := ev.(NodeAdded)
		assert.Equal(t, csn.NodeStateChilling, added.State)
	}

	tn, ok := m.Get(nodeName)
	assert.True(t, ok)
	assert.Equal(t, csn.NodeStateChilling, tn.State)

	// 2. Expire the watch. The node is missing from the relist, so the informer
	// emits a tombstone for it.
	watcher.Error(&apierrors.NewResourceExpired("watch expired").ErrStatus)
	assert.IsType(t, NodeUntracked{}, mustNextEvent(t, events))
	assert.IsType(t, NodeDeleted{}, mustNextEvent(t, events))

	_, ok = m.Get(nodeName)
	assert.False(t, ok)
}

// mustNextEvent returns the next event other than the periodic NodeCounts, failing
// the test if none arrives in time.
func mustNextEvent(t *testing.T, ch <-chan NodeEvent) NodeEvent {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if _, ok := ev.(NodeCounts); !ok {
				return ev
			}
		case <-timeout:
			t.Fatal("timed out waiting for node event")
			return nil
		}
	}
}
