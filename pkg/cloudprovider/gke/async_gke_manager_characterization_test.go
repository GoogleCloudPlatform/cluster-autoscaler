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

package gke

import (
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
)

func TestAsyncMgr_ParallelOpsCapSharedAcrossOperationTypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maxParallelOps = 2
		h := newAsyncMgrTestHarness(t, maxParallelOps, 10)

		specs := []struct {
			name     string
			isDelete bool
		}{
			{name: "pool-create-1"},
			{name: "pool-create-2"},
			{name: "pool-delete-1", isDelete: true},
			{name: "pool-delete-2", isDelete: true},
			{name: "pool-create-3"},
			{name: "pool-create-4"},
		}
		type scheduledOp struct {
			name        string
			release     func()
			checkResult func()
		}
		ops := make([]scheduledOp, 0, len(specs))
		for _, spec := range specs {
			if spec.isDelete {
				mig, pool := h.newExistingPool(spec.name)
				h.fake.gateDelete(pool.Name)
				fin := h.mustDeleteAsync(mig)
				ops = append(ops, scheduledOp{
					name:    "delete:" + pool.Name,
					release: func() { h.fake.releaseDelete(pool.Name) },
					checkResult: func() {
						if results := fin.resultsCopy(); len(results) != 1 || results[0].Error != nil {
							t.Errorf("finalizer(%q) results = %+v, want 1 successful result", pool.Name, results)
						}
					},
				})
				continue
			}
			mig, pool := h.newPool(spec.name)
			h.fake.gateCreate(pool.Name)
			init := h.mustCreateAsync(mig)
			ops = append(ops, scheduledOp{
				name:    "create:" + pool.Name,
				release: func() { h.fake.releaseCreate(pool.Name) },
				checkResult: func() {
					if results := init.resultsCopy(); len(results) != 1 || results[0].Error != nil {
						t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool.Name, results)
					}
				},
			})
		}

		synctest.Wait()

		if got := h.fake.activeOpCount(); got != maxParallelOps {
			t.Fatalf("activeOpCount() with %d scheduled ops = %d, want %d", len(ops), got, maxParallelOps)
		}
		if got := h.fake.peakOpCount(); got != maxParallelOps {
			t.Fatalf("peakOpCount() with %d scheduled ops = %d, want %d", len(ops), got, maxParallelOps)
		}
		// Workers pick up the first maxParallelOps tasks; the remaining stay queued.
		wantInitial := sets.New[string]()
		for _, op := range ops[:maxParallelOps] {
			wantInitial.Insert(op.name)
		}
		if got := sets.New(h.fake.startedOpNames()...); !got.Equal(wantInitial) {
			t.Fatalf("startedOpNames() before any release = %v, want %v", sets.List(got), sets.List(wantInitial))
		}

		// Releasing each operation lets one queued operation start in FIFO order
		// without exceeding cpMaxParallelOps; the final maxParallelOps iterations
		// drain sequentially so registration-observer sync loops do not contend on
		// executionMutex across time.After under synctest.
		for i, op := range ops {
			op.release()
			synctest.Wait()
			nextIdx := i + maxParallelOps
			if nextIdx >= len(ops) {
				continue
			}
			started := h.fake.startedOpNames()
			wantStarted := nextIdx + 1
			if len(started) != wantStarted {
				t.Fatalf("len(startedOpNames()) after releasing %s = %d (%v), want %d", op.name, len(started), started, wantStarted)
			}
			if started[len(started)-1] != ops[nextIdx].name {
				t.Errorf("startedOpNames()[last] after releasing %s = %q, want %q (all started: %v)", op.name, started[len(started)-1], ops[nextIdx].name, started)
			}
			if got := h.fake.peakOpCount(); got != maxParallelOps {
				t.Errorf("peakOpCount() after releasing %s = %d, want %d", op.name, got, maxParallelOps)
			}
		}

		for _, op := range ops {
			op.checkResult()
		}
		if got := h.fake.peakOpCount(); got != maxParallelOps {
			t.Errorf("peakOpCount() across all %d ops = %d, want %d", len(ops), got, maxParallelOps)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_ParallelOpsCapIncludesCleanUps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		failedMig, failedPool := h.newPool("pool-failed")
		delMig, delPool := h.newExistingPool("pool-delete")

		persistentErr := caerrors.NewAutoscalerError(gkeclient.GkePersistentOperationError, "persistent create error")
		h.fake.setCreateScript(failedPool.Name, persistentErr)
		h.fake.gateDelete(failedPool.Name)
		h.fake.gateDelete(delPool.Name)

		// Block the failed pool's initializer so we can occupy the sole worker with
		// delPool before cleanUpNodePoolAsync is scheduled.
		failedInit := newFakeNodeGroupInitializer(t.Context())
		failedInit.setBlocking(true)
		h.mustCreateAsyncWithInit(failedMig, failedInit)
		synctest.Wait()

		if results := failedInit.resultsCopy(); len(results) != 1 || !isErrorOfAutoscalerErrorType(results[0].Error, gkeclient.GkePersistentOperationError) {
			t.Fatalf("failedInit results while blocked = %+v, want 1 GkePersistentOperationError", results)
		}

		delFin := h.mustDeleteAsync(delMig)
		synctest.Wait()
		if got := h.fake.deleteAttempts(delPool.Name); got != 1 {
			t.Fatalf("deleteAttempts(%q) while holding sole worker = %d, want 1", delPool.Name, got)
		}

		// Unblocking failedInit schedules the cleanup deletion, which must wait
		// behind delPool on the shared single worker.
		failedInit.setBlocking(false)
		failedInit.releaseOne()
		synctest.Wait()

		if got := h.fake.deleteAttempts(failedPool.Name); got != 0 {
			t.Fatalf("deleteAttempts(%q) while sole worker is busy = %d, want 0", failedPool.Name, got)
		}

		h.fake.releaseDelete(delPool.Name)
		synctest.Wait()

		if got := h.fake.deleteAttempts(failedPool.Name); got != 1 {
			t.Fatalf("deleteAttempts(%q) after worker freed = %d, want 1", failedPool.Name, got)
		}
		if got := h.fake.peakOpCount(); got != 1 {
			t.Errorf("peakOpCount() across create, delete, and cleanup = %d, want 1", got)
		}

		h.fake.releaseDelete(failedPool.Name)
		synctest.Wait()

		if results := delFin.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("finalizer(%q) results = %+v, want 1 successful result", delPool.Name, results)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_WorkerReleasedWhenInitializerBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig1, pool1 := h.newPool("pool-1")
		mig2, pool2 := h.newPool("pool-2")
		h.fake.gateCreate(pool1.Name)
		h.fake.gateCreate(pool2.Name)

		init1 := newFakeNodeGroupInitializer(t.Context())
		init1.setBlocking(true)
		h.mustCreateAsyncWithInit(mig1, init1)
		init2 := h.mustCreateAsync(mig2)
		synctest.Wait()

		// Finish pool-1's GKE creation; its initializer blocks, yet the sole
		// worker must immediately start pool-2's GKE creation.
		h.fake.releaseCreate(pool1.Name)
		synctest.Wait()

		if got := init1.callCount(); got != 1 {
			t.Fatalf("init1.callCount() after pool-1 creation = %d, want 1", got)
		}
		if got := h.fake.createAttempts(pool2.Name); got != 1 {
			t.Fatalf("createAttempts(%q) while pool-1 initializer is blocked = %d, want 1", pool2.Name, got)
		}

		h.fake.releaseCreate(pool2.Name)
		init1.setBlocking(false)
		init1.releaseOne()
		synctest.Wait()

		if results := init1.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool1.Name, results)
		}
		if results := init2.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool2.Name, results)
		}
		if got := h.fake.peakOpCount(); got != 1 {
			t.Errorf("peakOpCount() = %d, want 1", got)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_WorkerReleasedDuringSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig1, pool1 := h.newPool("pool-syncing")
		mig2, pool2 := h.newExistingPool("pool-delete")
		h.fake.gateCreate(pool1.Name)
		h.fake.setHiddenFromCluster(pool1.Name, true)
		h.fake.gateDelete(pool2.Name)

		init1 := h.mustCreateAsync(mig1)
		fin2 := h.mustDeleteAsync(mig2)
		synctest.Wait()

		// Finish pool-1's GKE creation while GetCluster does not report it yet.
		// pool-1 stays in Syncing, and the worker immediately picks up pool-2.
		h.fake.releaseCreate(pool1.Name)
		synctest.Wait()

		if got := init1.callCount(); got != 0 {
			t.Fatalf("init1.callCount() while pool-1 is syncing = %d, want 0", got)
		}
		if got := h.fake.deleteAttempts(pool2.Name); got != 1 {
			t.Fatalf("deleteAttempts(%q) while pool-1 is syncing = %d, want 1", pool2.Name, got)
		}

		h.fake.releaseDelete(pool2.Name)
		h.fake.setHiddenFromCluster(pool1.Name, false)
		time.Sleep(migCreationCheckInterval)
		synctest.Wait()

		if results := init1.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results after cluster registration = %+v, want 1 successful result", pool1.Name, results)
		}
		if results := fin2.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("finalizer(%q) results = %+v, want 1 successful result", pool2.Name, results)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_WorkerReleasedWhenFinalizerBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig1, pool1 := h.newExistingPool("pool-del-1")
		mig2, pool2 := h.newExistingPool("pool-del-2")
		h.fake.gateDelete(pool1.Name)
		h.fake.gateDelete(pool2.Name)

		fin1 := newFakeNodeGroupFinalizer(t.Context())
		fin1.setBlocking(true)
		if err := h.mgr.DeleteNodePoolAsync(mig1, fin1); err != nil {
			t.Fatalf("DeleteNodePoolAsync(%q) unexpected error: %v", pool1.Name, err)
		}
		fin2 := h.mustDeleteAsync(mig2)
		synctest.Wait()

		// Finish pool-1's GKE deletion; fin1 blocks, yet the sole worker starts
		// pool-2's deletion immediately.
		h.fake.releaseDelete(pool1.Name)
		synctest.Wait()

		if got := fin1.callCount(); got != 1 {
			t.Fatalf("fin1.callCount() after pool-1 deletion = %d, want 1", got)
		}
		if got := h.fake.deleteAttempts(pool2.Name); got != 1 {
			t.Fatalf("deleteAttempts(%q) while pool-1 finalizer is blocked = %d, want 1", pool2.Name, got)
		}

		h.fake.releaseDelete(pool2.Name)
		fin1.setBlocking(false)
		fin1.releaseOne()
		synctest.Wait()

		if results := fin1.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("finalizer(%q) results = %+v, want 1 successful result", pool1.Name, results)
		}
		if results := fin2.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("finalizer(%q) results = %+v, want 1 successful result", pool2.Name, results)
		}
		if got := h.fake.peakOpCount(); got != 1 {
			t.Errorf("peakOpCount() = %d, want 1", got)
		}
		h.refreshAndAssertIdle()
	})
}
