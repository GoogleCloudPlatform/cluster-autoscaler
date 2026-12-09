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

package gkedebuggingsnapshot

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	v1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	cr_v1 "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/apis/internal.autoscaling.gke.io/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

func TestBasicSnapshotRequest(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	snapshotter, err := NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod1",
		},
		Spec: v1.PodSpec{
			NodeName: "testNode",
		},
	}
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "testNode",
		},
	}

	capacityRequest := []*cr_v1.CapacityRequest{
		{
			Status: cr_v1.CapacityRequestStatus{},
			ObjectMeta: metav1.ObjectMeta{
				Name: "capacity-request-1",
			},
		},
	}

	nodeInfo := framework.NewTestNodeInfo(nil, pod)

	var nodeGroups []*framework.NodeInfo
	nodeGroups = append(nodeGroups, nodeInfo)
	nodeGroups[0].SetNode(node)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()

	go func() {
		snapshotter.ResponseHandler(w, req)
		wg.Done()
	}()

	for !snapshotter.IsDataCollectionAllowed() {
		snapshotter.StartDataCollection(context.TODO())
	}
	snapshotter.SetClusterNodes(context.TODO(), nodeGroups)
	snapshotter.SetCapacityRequest(capacityRequest)
	snapshotter.Flush(context.TODO())

	wg.Wait()
	resp := w.Result()
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Greater(t, int64(0), resp.ContentLength)
}

func TestFlushWithoutData(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	snapshotter, err := NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()

	go func() {
		snapshotter.ResponseHandler(w, req)
		wg.Done()
	}()

	for !snapshotter.IsDataCollectionAllowed() {
		snapshotter.StartDataCollection(context.TODO())
	}
	snapshotter.Flush(context.TODO())

	wg.Wait()
	resp := w.Result()
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Greater(t, int64(0), resp.ContentLength)
}

func TestRequestTerminationOnShutdown(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	snapshotter, err := NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()

	go func() {
		snapshotter.ResponseHandler(w, req)
		wg.Done()
	}()

	for !snapshotter.IsDataCollectionAllowed() {
		snapshotter.StartDataCollection(context.TODO())
	}

	go snapshotter.Cleanup()
	wg.Wait()

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRejectParallelRequest(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	snapshotter, err := NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()

	go func() {
		snapshotter.ResponseHandler(w, req)
		wg.Done()
	}()

	for !snapshotter.IsDataCollectionAllowed() {
		snapshotter.StartDataCollection(context.TODO())
	}

	w1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodGet, "/", nil)
	snapshotter.ResponseHandler(w1, req1)
	assert.Equal(t, http.StatusTooManyRequests, w1.Code)

	snapshotter.SetClusterNodes(context.TODO(), nil)
	snapshotter.Flush(context.TODO())
	wg.Wait()

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestCacheTemplateNodeLastUsedByNAPGatedOnCollection(t *testing.T) {
	snapshotter, err := NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)

	templates := map[string]*framework.NodeInfo{
		"nap-ng": framework.NewTestNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "nap-template-node"},
		}),
	}

	// Without an active snapshot request, templates must not be retained.
	snapshotter.CacheTemplateNodeLastUsedByNAP(templates)
	assert.Nil(t, snapshotter.gkeDebuggingSnapshot.CacheTemplateNodesUsedByNAP)

	// During an active snapshot request, templates are captured in the response and cleared on cleanup.
	var wg sync.WaitGroup
	wg.Add(1)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	go func() {
		snapshotter.ResponseHandler(w, req)
		wg.Done()
	}()

	for !snapshotter.IsDataCollectionAllowed() {
		snapshotter.StartDataCollection(t.Context())
	}
	snapshotter.CacheTemplateNodeLastUsedByNAP(templates)
	snapshotter.Flush(t.Context())
	wg.Wait()

	assert.Equal(t, http.StatusOK, w.Code)
	var parsed map[string]any
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &parsed))
	napTemplates, ok := parsed["TemplateNodesUsedByNAP"].(map[string]any)
	assert.True(t, ok)
	assert.Contains(t, napTemplates, "nap-ng")

	// Templates must be cleared after the snapshot response completes.
	assert.Nil(t, snapshotter.gkeDebuggingSnapshot.CacheTemplateNodesUsedByNAP)
}
