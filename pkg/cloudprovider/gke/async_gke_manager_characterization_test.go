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
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/api/googleapi"
	"k8s.io/apimachinery/pkg/util/sets"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/taskqueue"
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

func TestAsyncMgr_QueueFullRollsBackCreateAndDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 2)

		// Occupy the single worker first so it dequeues pool-block-0, then fill
		// both queue slots with pool-block-1 and pool-block-2.
		var blockingPools []string
		for i := range 3 {
			mig, pool := h.newExistingPool(fmt.Sprintf("pool-block-%d", i))
			h.fake.gateDelete(pool.Name)
			h.mustDeleteAsync(mig)
			blockingPools = append(blockingPools, pool.Name)
			if i == 0 {
				synctest.Wait()
			}
		}
		synctest.Wait()

		// CreateNodePoolAsync on a full queue fails with QueueIsFullErr and rolls
		// back all upcoming references without invoking the initializer.
		createMig, createPool := h.newPool("pool-create-rejected")
		rejectedInit := newFakeNodeGroupInitializer(t.Context())
		if _, err := h.mgr.CreateNodePoolAsync(createMig, rejectedInit, rejectedInit); !taskqueue.IsTaskQueueErr(err, taskqueue.QueueIsFullErr) {
			t.Fatalf("CreateNodePoolAsync(%q) on full queue error = %v, want QueueIsFullErr", createPool.Name, err)
		}
		if h.mgr.IsUpcoming(createMig) {
			t.Errorf("IsUpcoming(%q) after QueueIsFullErr = true, want false", createPool.Name)
		}
		if names := h.mgr.GetAllNodePoolNames(); names.Has(createPool.Name) {
			t.Errorf("GetAllNodePoolNames() after QueueIsFullErr contains %q, want absent", createPool.Name)
		}
		if got := rejectedInit.callCount(); got != 0 {
			t.Errorf("rejectedInit.callCount() after QueueIsFullErr = %d, want 0", got)
		}

		// DeleteNodePoolAsync on a full queue fails with QueueIsFullErr and rolls
		// back terminating references without invoking the finalizer.
		delMig, delPool := h.newExistingPool("pool-delete-rejected")
		rejectedFin := newFakeNodeGroupFinalizer(t.Context())
		if err := h.mgr.DeleteNodePoolAsync(delMig, rejectedFin); !taskqueue.IsTaskQueueErr(err, taskqueue.QueueIsFullErr) {
			t.Fatalf("DeleteNodePoolAsync(%q) on full queue error = %v, want QueueIsFullErr", delPool.Name, err)
		}
		if names := h.mgr.GetAllNodePoolNames(); !names.Has(delPool.Name) {
			t.Errorf("GetAllNodePoolNames() after delete QueueIsFullErr missing %q, want present", delPool.Name)
		}
		if stable, err := h.mgr.IsMigStable(delMig); err != nil || !stable {
			t.Errorf("IsMigStable(%q) after delete QueueIsFullErr = (%v, %v), want (true, nil)", delPool.Name, stable, err)
		}
		if got := rejectedFin.callCount(); got != 0 {
			t.Errorf("rejectedFin.callCount() after QueueIsFullErr = %d, want 0", got)
		}

		// Free two slots and verify both the previously rejected creation and
		// deletion succeed for the exact same node pool names.
		h.fake.releaseDelete(blockingPools[0])
		h.fake.releaseDelete(blockingPools[1])
		synctest.Wait()

		retryInit := h.mustCreateAsync(createMig)
		retryFin := h.mustDeleteAsync(delMig)
		h.fake.releaseDelete(blockingPools[2])
		synctest.Wait()

		if results := retryInit.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("retryInit(%q) results = %+v, want 1 successful result", createPool.Name, results)
		}
		if results := retryFin.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("retryFin(%q) results = %+v, want 1 successful result", delPool.Name, results)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_DeleteQueuedCreationSucceedsWhenQueueFullAndFreesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 1)

		mig1, pool1 := h.newPool("pool-1-running")
		mig2, pool2 := h.newPool("pool-2-queued")
		mig3, pool3 := h.newPool("pool-3-replacement")
		h.fake.gateCreate(pool1.Name)
		h.fake.gateCreate(pool2.Name)
		h.fake.gateCreate(pool3.Name)

		init1 := h.mustCreateAsync(mig1)
		synctest.Wait()

		// pool-2 occupies the single queue slot while pool-1 holds the single worker.
		// Keep init2 blocked until pool-3 is scheduled so runNodePoolInitializer's
		// cleanup of the dropped creation does not race pool-3 for the freed slot.
		init2 := newFakeNodeGroupInitializer(t.Context())
		init2.setBlocking(true)
		res2 := h.mustCreateAsyncWithInit(mig2, init2)
		synctest.Wait()

		// The queue is now full: pool-3 cannot be scheduled yet.
		rejectedInit := newFakeNodeGroupInitializer(t.Context())
		if _, err := h.mgr.CreateNodePoolAsync(mig3, rejectedInit, rejectedInit); !taskqueue.IsTaskQueueErr(err, taskqueue.QueueIsFullErr) {
			t.Fatalf("CreateNodePoolAsync(%q) on full queue error = %v, want QueueIsFullErr", pool3.Name, err)
		}

		// Deleting the queued creation succeeds despite the full queue and drops
		// its task before GKE is called, immediately freeing the queue slot.
		fin2 := newFakeNodeGroupFinalizer(t.Context())
		if err := h.mgr.DeleteNodePoolAsync(res2.MainCreatedMig, fin2); err != nil {
			t.Fatalf("DeleteNodePoolAsync(%q) while queued on full queue unexpected error: %v", pool2.Name, err)
		}

		// Immediately schedule pool-3 into the slot freed by dropping pool-2 while
		// pool-1 still occupies the sole worker.
		init3 := h.mustCreateAsync(mig3)
		synctest.Wait()

		if got := h.fake.createAttempts(pool2.Name); got != 0 {
			t.Errorf("createAttempts(%q) after dropping queued creation = %d, want 0", pool2.Name, got)
		}
		init2Results := init2.resultsCopy()
		if len(init2Results) != 1 || init2Results[0].Error == nil {
			t.Errorf("initializer(%q) results = %+v, want 1 error result", pool2.Name, init2Results)
		}
		if fin2Results := fin2.resultsCopy(); len(fin2Results) != 1 || fin2Results[0].Error != nil {
			t.Errorf("finalizer(%q) results = %+v, want 1 successful result", pool2.Name, fin2Results)
		}

		init2.setBlocking(false)
		init2.releaseOne()
		// Drain pool-1 and pool-3 sequentially so their registration-observer
		// sync loops do not contend on executionMutex across time.After under synctest.
		h.fake.releaseCreate(pool1.Name)
		synctest.Wait()
		h.fake.releaseCreate(pool3.Name)
		synctest.Wait()

		if results := init1.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool1.Name, results)
		}
		if results := init3.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool3.Name, results)
		}
		// Pins current cleanup behavior: after init2 unblocks, runNodePoolInitializer
		// still runs a cleanup delete for the dropped queued creation.
		if got := h.fake.deleteAttempts(pool2.Name); got != 1 {
			t.Errorf("deleteAttempts(%q) after cleanup = %d, want 1", pool2.Name, got)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_BufferedCleanUpOverflowDropsCleanUpWithoutLeaking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// cpMaxQueuedOps = 1 sets bufferedCleanUps capacity to 1.
		h := newAsyncMgrTestHarness(t, 1, 1)

		persistentErr := caerrors.NewAutoscalerError(gkeclient.GkePersistentOperationError, "persistent create error")
		fail1Mig, fail1Pool := h.newPool("pool-fail-buffered")
		fail2Mig, fail2Pool := h.newPool("pool-fail-overflow")
		h.fake.setCreateScript(fail1Pool.Name, persistentErr)
		h.fake.setCreateScript(fail2Pool.Name, persistentErr)

		// Run both failing creations to their blocked initializers while workers
		// are free.
		fail1Init := newFakeNodeGroupInitializer(t.Context())
		fail1Init.setBlocking(true)
		h.mustCreateAsyncWithInit(fail1Mig, fail1Init)
		synctest.Wait()

		fail2Init := newFakeNodeGroupInitializer(t.Context())
		fail2Init.setBlocking(true)
		h.mustCreateAsyncWithInit(fail2Mig, fail2Init)
		synctest.Wait()

		// Occupy the single worker first, then fill the single queue slot.
		block1Mig, block1Pool := h.newExistingPool("pool-block-1")
		block2Mig, block2Pool := h.newExistingPool("pool-block-2")
		h.fake.gateDelete(block1Pool.Name)
		h.fake.gateDelete(block2Pool.Name)
		h.mustDeleteAsync(block1Mig)
		synctest.Wait()
		h.mustDeleteAsync(block2Mig)
		synctest.Wait()

		// First cleanup sees a full queue and fills the 1-slot cleanup buffer.
		fail1Init.setBlocking(false)
		fail1Init.releaseOne()
		synctest.Wait()

		// While buffered, fail1 is tracked as terminating so recreating it is rejected
		// by in-flight validation rather than QueueIsFullErr.
		if _, err := h.mgr.CreateNodePoolAsync(fail1Mig, newFakeNodeGroupInitializer(t.Context()), newFakeNodeGroupInitializer(t.Context())); err == nil || taskqueue.IsTaskQueueErr(err, taskqueue.QueueIsFullErr) {
			t.Errorf("CreateNodePoolAsync(%q) while cleanup is buffered = %v, want non-QueueIsFullErr validation error", fail1Pool.Name, err)
		}

		// Second cleanup sees both the task queue and the cleanup buffer full; it
		// must be dropped and its references cleaned up rather than leaked.
		fail2Init.setBlocking(false)
		fail2Init.releaseOne()
		synctest.Wait()

		// Release blocking deletions and refresh so fail1's buffered cleanup drains.
		h.fake.releaseDelete(block1Pool.Name)
		h.fake.releaseDelete(block2Pool.Name)
		synctest.Wait()

		if err := h.mgr.Refresh(); err != nil {
			t.Fatalf("Refresh() after draining blocking deletes unexpected error: %v", err)
		}
		synctest.Wait()

		if got := h.fake.deleteAttempts(fail1Pool.Name); got != 1 {
			t.Errorf("deleteAttempts(%q) for buffered cleanup = %d, want 1", fail1Pool.Name, got)
		}
		if got := h.fake.deleteAttempts(fail2Pool.Name); got != 0 {
			t.Errorf("deleteAttempts(%q) for dropped overflow cleanup = %d, want 0", fail2Pool.Name, got)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_CleanUpHandlesDeleteErrorsWithoutFinalizer(t *testing.T) {
	tests := []struct {
		name      string
		deleteErr error
	}{
		{
			name:      "not_found_404",
			deleteErr: &googleapi.Error{Code: http.StatusNotFound, Message: "node pool not found"},
		},
		{
			name:      "internal_server_error",
			deleteErr: errors.New("backend delete failure"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAsyncMgrTestHarness(t, 1, 4)

				mig, pool := h.newPool("pool-cleanup-err")
				persistentErr := caerrors.NewAutoscalerError(gkeclient.GkePersistentOperationError, "persistent create error")
				h.fake.setCreateScript(pool.Name, persistentErr)
				h.fake.setDeleteErr(pool.Name, tc.deleteErr)

				init := h.mustCreateAsync(mig)
				synctest.Wait()

				if results := init.resultsCopy(); len(results) != 1 || results[0].Error == nil {
					t.Errorf("initializer(%q) results = %+v, want 1 error result", pool.Name, results)
				}
				if got := h.fake.deleteAttempts(pool.Name); got != 1 {
					t.Errorf("deleteAttempts(%q) = %d, want 1", pool.Name, got)
				}
				// Cleanup has no finalizer, must not panic, and must be dropped on
				// Refresh with RefreshForce.
				h.refreshAndAssertIdle()
				if got := h.fake.refreshForceCallCount(); got != 1 {
					t.Errorf("refreshForceCallCount() after cleanup completion = %d, want 1", got)
				}
			})
		})
	}
}

func TestAsyncMgr_CreateRetryBackoffScheduleAndCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newPool("pool-429-backoff")
		tooManyReqs := caerrors.NewAutoscalerError(gkeclient.GkeTooManyRequestsError, "too many concurrent operations")
		h.fake.setCreateScript(pool.Name,
			tooManyReqs,
			tooManyReqs,
			tooManyReqs,
			tooManyReqs,
			tooManyReqs,
			tooManyReqs,
		)

		init := h.mustCreateAsync(mig)
		// Blocking on awaitCalls lets synctest advance virtual time across the
		// 2s+4s+8s+16s+30s+30s = 90s retry backoff until InitializeNodeGroup runs.
		init.awaitCalls(t, 1)
		synctest.Wait()

		results := init.resultsCopy()
		if len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results after 6 retries = %+v, want 1 successful result", pool.Name, results)
		}

		times := h.fake.createAttemptTimestamps(pool.Name)
		if len(times) != 7 {
			t.Fatalf("len(createAttemptTimestamps(%q)) = %d, want 7", pool.Name, len(times))
		}
		gotDelays := make([]time.Duration, 0, len(times)-1)
		for i := 1; i < len(times); i++ {
			gotDelays = append(gotDelays, times[i].Sub(times[i-1]))
		}
		wantDelays := []time.Duration{
			2 * time.Second,
			4 * time.Second,
			8 * time.Second,
			16 * time.Second,
			30 * time.Second,
			30 * time.Second,
		}
		if diff := cmp.Diff(wantDelays, gotDelays); diff != "" {
			t.Errorf("CreateNodePoolAsync(%q) retry backoff delays diff (-want +got):\n%s", pool.Name, diff)
		}
		if got := h.fake.deleteAttempts(pool.Name); got != 0 {
			t.Errorf("deleteAttempts(%q) after retry recovery = %d, want 0", pool.Name, got)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_CreateRetryLimitBoundaryAndDefaultCap(t *testing.T) {
	tooManyReqs := caerrors.NewAutoscalerError(gkeclient.GkeTooManyRequestsError, "too many concurrent operations")

	tests := []struct {
		name            string
		poolName        string
		maxRetries      int // 0 keeps the default (60)
		err429Count     int
		wantErr         bool
		wantCreateCalls int
		wantDeleteCalls int
	}{
		{
			name:            "succeeds_on_last_allowed_retry",
			poolName:        "pool-last-retry",
			maxRetries:      3,
			err429Count:     3,
			wantErr:         false,
			wantCreateCalls: 4,
			wantDeleteCalls: 0,
		},
		{
			name:            "fails_after_exhausting_retries_without_cleanup",
			poolName:        "pool-exhausted",
			maxRetries:      3,
			err429Count:     4,
			wantErr:         true,
			wantCreateCalls: 4,
			wantDeleteCalls: 0,
		},
		{
			name:            "default_retry_limit_is_60",
			poolName:        "pool-default-limit",
			err429Count:     65,
			wantErr:         true,
			wantCreateCalls: 61,
			wantDeleteCalls: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAsyncMgrTestHarness(t, 1, 4)
				if tc.maxRetries > 0 {
					h.mgr.maxConcurrentErrorRetries = tc.maxRetries
				}

				mig, pool := h.newPool(tc.poolName)
				errs := make([]error, tc.err429Count)
				for i := range errs {
					errs[i] = tooManyReqs
				}
				h.fake.setCreateScript(pool.Name, errs...)

				init := h.mustCreateAsync(mig)
				init.awaitCalls(t, 1)
				synctest.Wait()

				results := init.resultsCopy()
				if tc.wantErr {
					if len(results) != 1 || !isErrorOfAutoscalerErrorType(results[0].Error, gkeclient.GkeTooManyRequestsError) {
						t.Errorf("initializer(%q) results = %+v, want 1 GkeTooManyRequestsError", pool.Name, results)
					}
				} else if len(results) != 1 || results[0].Error != nil {
					t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool.Name, results)
				}
				if got := h.fake.createAttempts(pool.Name); got != tc.wantCreateCalls {
					t.Errorf("createAttempts(%q) = %d, want %d", pool.Name, got, tc.wantCreateCalls)
				}
				if got := h.fake.deleteAttempts(pool.Name); got != tc.wantDeleteCalls {
					t.Errorf("deleteAttempts(%q) = %d, want %d", pool.Name, got, tc.wantDeleteCalls)
				}
				h.refreshAndAssertIdle()
			})
		})
	}
}

func TestAsyncMgr_CreateRetryHoldsWorkerDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig1, pool1 := h.newPool("pool-retrying")
		mig2, pool2 := h.newPool("pool-queued")
		tooManyReqs := caerrors.NewAutoscalerError(gkeclient.GkeTooManyRequestsError, "too many concurrent operations")
		h.fake.setCreateScript(pool1.Name, tooManyReqs)
		h.fake.gateCreate(pool1.Name)
		h.fake.gateCreate(pool2.Name)

		init1 := h.mustCreateAsync(mig1)
		init2 := h.mustCreateAsync(mig2)

		// Halfway through pool-1's 2s backoff, pool-1 has made 1 attempt and
		// still holds the sole worker, so pool-2 has not started.
		time.Sleep(time.Second)
		synctest.Wait()
		if got := h.fake.createAttempts(pool1.Name); got != 1 {
			t.Fatalf("createAttempts(%q) at t=1s = %d, want 1", pool1.Name, got)
		}
		if got := h.fake.createAttempts(pool2.Name); got != 0 {
			t.Fatalf("createAttempts(%q) while pool-1 is in 429 backoff = %d, want 0", pool2.Name, got)
		}

		// At t=2s pool-1 retries and enters its gate; pool-2 is still waiting.
		time.Sleep(time.Second)
		synctest.Wait()
		if got := h.fake.createAttempts(pool1.Name); got != 2 {
			t.Fatalf("createAttempts(%q) at t=2s = %d, want 2", pool1.Name, got)
		}
		if got := h.fake.createAttempts(pool2.Name); got != 0 {
			t.Fatalf("createAttempts(%q) while pool-1 retry is in flight = %d, want 0", pool2.Name, got)
		}

		// Once pool-1's GKE call finishes, pool-2 starts immediately.
		h.fake.releaseCreate(pool1.Name)
		synctest.Wait()
		if got := h.fake.createAttempts(pool2.Name); got != 1 {
			t.Fatalf("createAttempts(%q) after pool-1 finished = %d, want 1", pool2.Name, got)
		}

		h.fake.releaseCreate(pool2.Name)
		synctest.Wait()
		if results := init1.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool1.Name, results)
		}
		if results := init2.resultsCopy(); len(results) != 1 || results[0].Error != nil {
			t.Errorf("initializer(%q) results = %+v, want 1 successful result", pool2.Name, results)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_CreateNonRetryableErrors(t *testing.T) {
	tests := []struct {
		name            string
		poolName        string
		errType         caerrors.AutoscalerErrorType
		errMsg          string
		wantDeleteCalls int
	}{
		{
			name:            "cloud_provider_error",
			poolName:        "pool-cp-err",
			errType:         caerrors.CloudProviderError,
			errMsg:          "invalid machine type",
			wantDeleteCalls: 0,
		},
		{
			name:            "persistent_operation_error_triggers_cleanup",
			poolName:        "pool-persistent-err",
			errType:         gkeclient.GkePersistentOperationError,
			errMsg:          "operation failed",
			wantDeleteCalls: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAsyncMgrTestHarness(t, 1, 4)
				mig, pool := h.newPool(tc.poolName)
				h.fake.setCreateScript(pool.Name, caerrors.NewAutoscalerError(tc.errType, tc.errMsg))

				init := h.mustCreateAsync(mig)
				synctest.Wait()

				if got := h.fake.createAttempts(pool.Name); got != 1 {
					t.Errorf("createAttempts(%q) on %s = %d, want 1", pool.Name, tc.errType, got)
				}
				if results := init.resultsCopy(); len(results) != 1 || !isErrorOfAutoscalerErrorType(results[0].Error, tc.errType) {
					t.Errorf("initializer(%q) results = %+v, want 1 %s", pool.Name, results, tc.errType)
				}
				if got := h.fake.deleteAttempts(pool.Name); got != tc.wantDeleteCalls {
					t.Errorf("deleteAttempts(%q) on %s = %d, want %d", pool.Name, tc.errType, got, tc.wantDeleteCalls)
				}
				h.refreshAndAssertIdle()
			})
		})
	}
}

func TestAsyncMgr_Delete429IsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)
		mig, pool := h.newExistingPool("pool-del-429")
		tooManyReqs := caerrors.NewAutoscalerError(gkeclient.GkeTooManyRequestsError, "too many concurrent operations")
		h.fake.setDeleteErr(pool.Name, tooManyReqs)

		fin := h.mustDeleteAsync(mig)
		synctest.Wait()

		if got := h.fake.deleteAttempts(pool.Name); got != 1 {
			t.Errorf("deleteAttempts(%q) on GkeTooManyRequestsError = %d, want 1", pool.Name, got)
		}
		if results := fin.resultsCopy(); len(results) != 1 || !isErrorOfAutoscalerErrorType(results[0].Error, gkeclient.GkeTooManyRequestsError) {
			t.Errorf("finalizer(%q) results = %+v, want 1 GkeTooManyRequestsError", pool.Name, results)
		}
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_RefreshDoesNotDropWhileInitializerRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newPool("pool-init-race")
		init := newFakeNodeGroupInitializer(t.Context())
		init.setBlocking(true)
		res := h.mustCreateAsyncWithInit(mig, init)
		synctest.Wait()

		if got := init.callCount(); got != 1 {
			t.Fatalf("init.callCount() = %d, want 1", got)
		}

		// Refresh while InitializeNodeGroup is still running must keep the
		// upcoming node pool and call regular Refresh, not RefreshForce.
		if err := h.mgr.Refresh(); err != nil {
			t.Fatalf("Refresh() during initialization unexpected error: %v", err)
		}
		if got := h.fake.refreshForceCallCount(); got != 0 {
			t.Errorf("refreshForceCallCount() during initialization = %d, want 0", got)
		}
		if got := h.fake.refreshCallCount(); got != 1 {
			t.Errorf("refreshCallCount() during initialization = %d, want 1", got)
		}
		if !h.mgr.IsUpcoming(res.MainCreatedMig) {
			t.Errorf("IsUpcoming(%q) during initialization = false, want true", pool.Name)
		}
		if err := h.mgr.DeleteNodePoolAsync(res.MainCreatedMig, newFakeNodeGroupFinalizer(t.Context())); err == nil {
			t.Errorf("DeleteNodePoolAsync(%q) during initialization = nil, want error", pool.Name)
		}

		// Once InitializeNodeGroup returns, Refresh drops the upcoming node pool
		// and invokes RefreshForce.
		init.setBlocking(false)
		init.releaseOne()
		synctest.Wait()

		h.refreshAndAssertIdle()
		if got := h.fake.refreshForceCallCount(); got != 1 {
			t.Errorf("refreshForceCallCount() after initialization finished = %d, want 1", got)
		}
		if h.mgr.IsUpcoming(res.MainCreatedMig) {
			t.Errorf("IsUpcoming(%q) after Refresh = true, want false", pool.Name)
		}
	})
}

func TestAsyncMgr_RefreshDoesNotDropWhileFinalizerRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newExistingPool("pool-fin-race")
		fin := newFakeNodeGroupFinalizer(t.Context())
		fin.setBlocking(true)
		if err := h.mgr.DeleteNodePoolAsync(mig, fin); err != nil {
			t.Fatalf("DeleteNodePoolAsync(%q) unexpected error: %v", pool.Name, err)
		}
		synctest.Wait()

		if got := fin.callCount(); got != 1 {
			t.Fatalf("fin.callCount() = %d, want 1", got)
		}

		// Refresh while FinalizeNodeGroup is still running must keep the
		// terminating entry and call regular Refresh, not RefreshForce.
		if err := h.mgr.Refresh(); err != nil {
			t.Fatalf("Refresh() during finalization unexpected error: %v", err)
		}
		if got := h.fake.refreshForceCallCount(); got != 0 {
			t.Errorf("refreshForceCallCount() during finalization = %d, want 0", got)
		}
		if got := h.fake.refreshCallCount(); got != 1 {
			t.Errorf("refreshCallCount() during finalization = %d, want 1", got)
		}
		if names := h.mgr.GetAllNodePoolNames(); names.Has(pool.Name) {
			t.Errorf("GetAllNodePoolNames() during finalization contains %q, want absent", pool.Name)
		}
		if _, err := h.mgr.CreateNodePoolAsync(mig, newFakeNodeGroupInitializer(t.Context()), newFakeNodeGroupInitializer(t.Context())); err == nil {
			t.Errorf("CreateNodePoolAsync(%q) during finalization = nil, want error", pool.Name)
		}

		// Once FinalizeNodeGroup returns, Refresh drops the terminating entry and
		// invokes RefreshForce.
		fin.setBlocking(false)
		fin.releaseOne()
		synctest.Wait()

		h.refreshAndAssertIdle()
		if got := h.fake.refreshForceCallCount(); got != 1 {
			t.Errorf("refreshForceCallCount() after finalization finished = %d, want 1", got)
		}
	})
}

func TestAsyncMgr_InitializerSerializationCoalescingAndReinitCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newPool("pool-reinit")
		init := newFakeNodeGroupInitializer(t.Context())
		init.setBlocking(true)
		res := h.mustCreateAsyncWithInit(mig, init)
		upcomingMig := res.MainCreatedMig
		synctest.Wait()

		if got := init.callCount(); got != 1 {
			t.Fatalf("init.callCount() at initial run = %d, want 1", got)
		}

		// Two concurrent CreateInstances calls while run #1 is blocked coalesce
		// into a single re-initialization and never run InitializeNodeGroup
		// concurrently. Refresh must not drop the pool while dirty.
		_, err := h.mgr.CreateInstances(upcomingMig, 2)
		if err != nil {
			t.Fatalf("CreateInstances(%q, 2) unexpected error: %v", upcomingMig.Id(), err)
		}
		_, err = h.mgr.CreateInstances(upcomingMig, 3)
		if err != nil {
			t.Fatalf("CreateInstances(%q, 3) unexpected error: %v", upcomingMig.Id(), err)
		}
		if err := h.mgr.Refresh(); err != nil {
			t.Fatalf("Refresh() while dirty unexpected error: %v", err)
		}
		if got := h.fake.refreshForceCallCount(); got != 0 {
			t.Errorf("refreshForceCallCount() while initializer dirty = %d, want 0", got)
		}

		// Unblock run #1 -> run #2 starts and observes the coalesced target size 5.
		// Run #1 already set status to Processed, so Refresh during run #2 tests
		// that canBeDropped waits for initializationStatusSynced == idle.
		init.releaseOne()
		synctest.Wait()
		if got := init.callCount(); got != 2 {
			t.Fatalf("init.callCount() after coalesced re-init = %d, want 2", got)
		}
		if got := init.observedSizeAt(1, upcomingMig.Id()); got != 5 {
			t.Errorf("observedSizeAt(run=2, %q) = %d, want 5", upcomingMig.Id(), got)
		}
		if err := h.mgr.Refresh(); err != nil {
			t.Fatalf("Refresh() during re-initialization unexpected error: %v", err)
		}
		if got := h.fake.refreshForceCallCount(); got != 0 {
			t.Errorf("refreshForceCallCount() during re-initialization = %d, want 0", got)
		}
		if !h.mgr.IsUpcoming(upcomingMig) {
			t.Errorf("IsUpcoming(%q) during re-initialization = false, want true", pool.Name)
		}

		// Trigger re-initializations #2 and #3 (runs #3 and #4), hitting
		// maxReinitializationCount (3).
		for _, wantRun := range []int{3, 4} {
			_, err = h.mgr.CreateInstances(upcomingMig, 1)
			if err != nil {
				t.Fatalf("CreateInstances(%q, 1) before run %d unexpected error: %v", upcomingMig.Id(), wantRun, err)
			}
			init.releaseOne()
			synctest.Wait()
			if got := init.callCount(); got != wantRun {
				t.Fatalf("init.callCount() = %d, want %d", got, wantRun)
			}
		}

		// A further CreateInstances during run #4 (after 3 re-initializations) must
		// NOT trigger run #5; initialization returns to idle so Refresh can drop it.
		_, err = h.mgr.CreateInstances(upcomingMig, 1)
		if err != nil {
			t.Fatalf("CreateInstances(%q, 1) during final capped run unexpected error: %v", upcomingMig.Id(), err)
		}
		init.setBlocking(false)
		init.releaseOne()
		synctest.Wait()

		if got := init.callCount(); got != 4 {
			t.Errorf("init.callCount() after hitting maxReinitializationCount = %d, want 4", got)
		}
		if got := init.peakConcurrentCalls(); got != 1 {
			t.Errorf("init.peakConcurrentCalls() = %d, want 1", got)
		}
		h.refreshAndAssertIdle()
		if got := h.fake.refreshForceCallCount(); got != 1 {
			t.Errorf("refreshForceCallCount() after capped re-init finished = %d, want 1", got)
		}
	})
}

func TestAsyncMgr_InFlightValidationDuringProvisioningAndSyncing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newPool("pool-lifecycle-create")
		h.fake.gateCreate(pool.Name)
		h.fake.setHiddenFromCluster(pool.Name, true)

		res := h.mustCreateAsyncWithInit(mig, newFakeNodeGroupInitializer(t.Context()))
		synctest.Wait()

		// While Provisioning: duplicate create and sync/async deletes are rejected.
		if _, err := h.mgr.CreateNodePoolAsync(mig, newFakeNodeGroupInitializer(t.Context()), newFakeNodeGroupInitializer(t.Context())); err == nil {
			t.Errorf("CreateNodePoolAsync(%q) during Provisioning = nil, want error", pool.Name)
		}
		if err := h.mgr.DeleteNodePoolAsync(res.MainCreatedMig, newFakeNodeGroupFinalizer(t.Context())); err == nil {
			t.Errorf("DeleteNodePoolAsync(%q) during Provisioning = nil, want error", pool.Name)
		}
		if err := h.mgr.DeleteNodePool(res.MainCreatedMig); err == nil {
			t.Errorf("DeleteNodePool(%q) during Provisioning = nil, want error", pool.Name)
		}

		// Transition to Syncing: sync and async deletes remain rejected.
		h.fake.releaseCreate(pool.Name)
		synctest.Wait()

		if err := h.mgr.DeleteNodePoolAsync(res.MainCreatedMig, newFakeNodeGroupFinalizer(t.Context())); err == nil {
			t.Errorf("DeleteNodePoolAsync(%q) during Syncing = nil, want error", pool.Name)
		}
		if err := h.mgr.DeleteNodePool(res.MainCreatedMig); err == nil {
			t.Errorf("DeleteNodePool(%q) during Syncing = nil, want error", pool.Name)
		}

		h.fake.setHiddenFromCluster(pool.Name, false)
		time.Sleep(migCreationCheckInterval)
		synctest.Wait()
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_InFlightValidationDuringDeletionAndCleanUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		delMig, delPool := h.newExistingPool("pool-lifecycle-delete")
		h.fake.gateDelete(delPool.Name)
		h.mustDeleteAsync(delMig)
		synctest.Wait()

		if _, err := h.mgr.CreateNodePoolAsync(delMig, newFakeNodeGroupInitializer(t.Context()), newFakeNodeGroupInitializer(t.Context())); err == nil {
			t.Errorf("CreateNodePoolAsync(%q) during deletion = nil, want error", delPool.Name)
		}
		if err := h.mgr.DeleteNodePoolAsync(delMig, newFakeNodeGroupFinalizer(t.Context())); err == nil {
			t.Errorf("DeleteNodePoolAsync(%q) during deletion = nil, want error", delPool.Name)
		}
		if err := h.mgr.DeleteNodePool(delMig); err == nil {
			t.Errorf("DeleteNodePool(%q) during deletion = nil, want error", delPool.Name)
		}
		h.fake.releaseDelete(delPool.Name)
		synctest.Wait()
		h.refreshAndAssertIdle()

		// Same guard holds while a cleanup deletion is in flight.
		cleanMig, cleanPool := h.newPool("pool-lifecycle-cleanup")
		h.fake.setCreateScript(cleanPool.Name, caerrors.NewAutoscalerError(gkeclient.GkePersistentOperationError, "persistent error"))
		h.fake.gateDelete(cleanPool.Name)
		h.mustCreateAsync(cleanMig)
		synctest.Wait()

		if _, err := h.mgr.CreateNodePoolAsync(cleanMig, newFakeNodeGroupInitializer(t.Context()), newFakeNodeGroupInitializer(t.Context())); err == nil {
			t.Errorf("CreateNodePoolAsync(%q) during cleanup = nil, want error", cleanPool.Name)
		}
		h.fake.releaseDelete(cleanPool.Name)
		synctest.Wait()
		h.refreshAndAssertIdle()
	})
}

func TestAsyncMgr_SyncRegistrationTimeoutRunsInitializerAndCleanUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAsyncMgrTestHarness(t, 1, 4)

		mig, pool := h.newPool("pool-sync-timeout")
		// Failing GetCluster causes syncNodePools to exit after
		// maxClusterFetchFailures and retry on periodicNodePoolSyncInterval until
		// migCreationWaitTimeout elapses.
		h.fake.setGetClusterErr(errors.New("temporary GKE GetCluster failure"))

		start := time.Now()
		init := h.mustCreateAsync(mig)
		init.awaitCalls(t, 1)
		synctest.Wait()

		if elapsed := time.Since(start); elapsed < migCreationWaitTimeout {
			t.Errorf("CreateNodePoolAsync(%q) elapsed before sync timeout = %v, want >= %v", pool.Name, elapsed, migCreationWaitTimeout)
		}
		results := init.resultsCopy()
		if len(results) != 1 || results[0].Error == nil {
			t.Errorf("initializer(%q) results after sync timeout = %+v, want 1 error result", pool.Name, results)
		}
		if got := h.fake.deleteAttempts(pool.Name); got != 1 {
			t.Errorf("deleteAttempts(%q) after sync timeout = %d, want 1", pool.Name, got)
		}
		h.refreshAndAssertIdle()
	})
}
