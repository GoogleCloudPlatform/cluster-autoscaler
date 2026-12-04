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
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/interfaces"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
)

// asyncMgrTestHarness wraps an asyncGkeManager with a deterministic, race-safe
// fake extendedGkeManager for synctest characterization tests.
type asyncMgrTestHarness struct {
	t    *testing.T
	fake *fakeExtendedGkeManager
	mgr  *asyncGkeManager
	seq  int
}

func newAsyncMgrTestHarness(t *testing.T, workers, queueSize int) *asyncMgrTestHarness {
	t.Helper()
	ctx := t.Context()
	fake := newFakeExtendedGkeManager(ctx)
	cache := NewGkeCache(gce.NewGceCache(), nodetemplate.NewCache(100))
	mgr := newAsyncGkeManager(ctx, fake, cache, workers, queueSize, "")
	t.Cleanup(func() {
		_ = mgr.taskQueue.CloseAndWait(time.Hour)
		synctest.Wait()
	})
	return &asyncMgrTestHarness{
		t:    t,
		fake: fake,
		mgr:  mgr,
	}
}

func (h *asyncMgrTestHarness) newPool(name string) (*GkeMig, *gkeclient.NodePool) {
	h.t.Helper()
	h.seq++
	project := "test-project"
	locations := []string{"us-central1-a", "us-central1-b", "us-central1-c"}
	spec := &gkeclient.NodePoolSpec{
		ClusterNetworkPath:    "projects/test-project/global/networks/test-network",
		ClusterSubnetworkPath: "projects/test-project/regions/us-central1/subnetworks/test-subnet",
		Locations:             locations,
	}
	urls := make([]string, 0, len(locations))
	for i, loc := range locations {
		urls = append(urls, fmt.Sprintf(
			"https://www.googleapis.com/compute/v1/projects/%s/zones/%s/instanceGroupManagers/mig-%d-async-%d",
			project, loc, h.seq, i,
		))
	}
	pool := &gkeclient.NodePool{
		Name:              name,
		Spec:              spec,
		InstanceGroupUrls: urls,
	}
	mig := &GkeMig{
		gceRef: gce.GceRef{Project: project, Zone: locations[0], Name: fmt.Sprintf("mig-%d", h.seq)},
		spec: &gkeclient.NodePoolSpec{
			Labels: map[string]string{
				labels.GkeNodePoolLabel: name,
			},
		},
	}
	AddMigsToNodePool(name, mig)
	h.fake.registerPoolSpec(mig, pool)
	return mig, pool
}

func (h *asyncMgrTestHarness) newExistingPool(name string) (*GkeMig, *gkeclient.NodePool) {
	h.t.Helper()
	mig, pool := h.newPool(name)
	h.fake.addExisting(pool)
	return mig, pool
}

func (h *asyncMgrTestHarness) mustCreateAsync(mig *GkeMig) *fakeNodeGroupInitializer {
	h.t.Helper()
	init := newFakeNodeGroupInitializer(h.t.Context())
	h.mustCreateAsyncWithInit(mig, init)
	return init
}

func (h *asyncMgrTestHarness) mustCreateAsyncWithInit(mig *GkeMig, init *fakeNodeGroupInitializer) MigCreateNodePoolResult {
	h.t.Helper()
	res, err := h.mgr.CreateNodePoolAsync(mig, init, init)
	if err != nil {
		h.t.Fatalf("CreateNodePoolAsync(%q) unexpected error: %v", mig.NodePoolName(), err)
	}
	if len(res.AllCreatedMigs()) == 0 {
		h.t.Fatalf("CreateNodePoolAsync(%q) returned 0 upcoming MIGs", mig.NodePoolName())
	}
	return res
}

func (h *asyncMgrTestHarness) mustDeleteAsync(mig *GkeMig) *fakeNodeGroupFinalizer {
	h.t.Helper()
	fin := newFakeNodeGroupFinalizer(h.t.Context())
	if err := h.mgr.DeleteNodePoolAsync(mig, fin); err != nil {
		h.t.Fatalf("DeleteNodePoolAsync(%q) unexpected error: %v", mig.NodePoolName(), err)
	}
	return fin
}

func (h *asyncMgrTestHarness) refreshAndAssertIdle() {
	h.t.Helper()
	if err := h.mgr.Refresh(); err != nil {
		h.t.Fatalf("Refresh() unexpected error: %v", err)
	}
	h.mgr.mutex.Lock()
	defer h.mgr.mutex.Unlock()
	if len(h.mgr.upcomingNodePools) != 0 {
		h.t.Errorf("len(upcomingNodePools) after Refresh = %d, want 0", len(h.mgr.upcomingNodePools))
	}
	if len(h.mgr.terminatingNodePools) != 0 {
		h.t.Errorf("len(terminatingNodePools) after Refresh = %d, want 0", len(h.mgr.terminatingNodePools))
	}
	if len(h.mgr.scheduledMigs) != 0 {
		h.t.Errorf("len(scheduledMigs) after Refresh = %d, want 0", len(h.mgr.scheduledMigs))
	}
	if len(h.mgr.uninitializedGkeMigs) != 0 {
		h.t.Errorf("len(uninitializedGkeMigs) after Refresh = %d, want 0", len(h.mgr.uninitializedGkeMigs))
	}
	if len(h.mgr.bufferedCleanUps) != 0 {
		h.t.Errorf("bufferedCleanUps after Refresh = %v, want empty", h.mgr.bufferedCleanUps)
	}
	if syncing := h.mgr.nodePoolRegistrationObserver.syncingNodePoolNames(); len(syncing) != 0 {
		h.t.Errorf("syncingNodePoolNames() after Refresh = %v, want empty", syncing)
	}
}

// fakeExtendedGkeManager is a mutex-synchronized fake extendedGkeManager that
// records concurrency, attempt timestamps, and refresh calls without relying on
// testify/mock expectations. Unimplemented interface methods panic via the nil
// embedded extendedGkeManager if called unexpectedly.
type fakeExtendedGkeManager struct {
	extendedGkeManager
	ctx context.Context

	mu                 sync.Mutex
	specsByMig         map[*GkeMig]*gkeclient.NodePoolSpec
	poolsByName        map[string]*gkeclient.NodePool
	clusterPools       map[string]*gkeclient.NodePool
	hiddenFromCluster  map[string]bool
	getClusterErr      error
	createScripts      map[string][]error
	deleteErrs         map[string]error
	createGates        map[string]chan struct{}
	deleteGates        map[string]chan struct{}
	activeOps          int
	peakOps            int
	startedOps         []string
	createAttemptTimes map[string][]time.Time
	deleteAttemptCount map[string]int
	refreshCount       int
	refreshForceCount  int
}

func newFakeExtendedGkeManager(ctx context.Context) *fakeExtendedGkeManager {
	return &fakeExtendedGkeManager{
		ctx:                ctx,
		specsByMig:         make(map[*GkeMig]*gkeclient.NodePoolSpec),
		poolsByName:        make(map[string]*gkeclient.NodePool),
		clusterPools:       make(map[string]*gkeclient.NodePool),
		hiddenFromCluster:  make(map[string]bool),
		createScripts:      make(map[string][]error),
		deleteErrs:         make(map[string]error),
		createGates:        make(map[string]chan struct{}),
		deleteGates:        make(map[string]chan struct{}),
		createAttemptTimes: make(map[string][]time.Time),
		deleteAttemptCount: make(map[string]int),
	}
}

func (f *fakeExtendedGkeManager) registerPoolSpec(mig *GkeMig, pool *gkeclient.NodePool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.specsByMig[mig] = pool.Spec
	f.poolsByName[pool.Name] = pool
}

func (f *fakeExtendedGkeManager) addExisting(pool *gkeclient.NodePool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clusterPools[pool.Name] = pool
}

func (f *fakeExtendedGkeManager) gateCreate(poolName string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createGates[poolName] = make(chan struct{})
}

func (f *fakeExtendedGkeManager) releaseCreate(poolName string) {
	f.mu.Lock()
	ch := f.createGates[poolName]
	delete(f.createGates, poolName)
	f.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (f *fakeExtendedGkeManager) gateDelete(poolName string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteGates[poolName] = make(chan struct{})
}

func (f *fakeExtendedGkeManager) releaseDelete(poolName string) {
	f.mu.Lock()
	ch := f.deleteGates[poolName]
	delete(f.deleteGates, poolName)
	f.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (f *fakeExtendedGkeManager) setCreateScript(poolName string, errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createScripts[poolName] = append([]error(nil), errs...)
}

func (f *fakeExtendedGkeManager) setDeleteErr(poolName string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteErrs[poolName] = err
}

func (f *fakeExtendedGkeManager) setHiddenFromCluster(poolName string, hidden bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hiddenFromCluster[poolName] = hidden
}

func (f *fakeExtendedGkeManager) setGetClusterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getClusterErr = err
}

func (f *fakeExtendedGkeManager) activeOpCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.activeOps
}

func (f *fakeExtendedGkeManager) peakOpCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peakOps
}

func (f *fakeExtendedGkeManager) startedOpNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.startedOps)
}

func (f *fakeExtendedGkeManager) createAttempts(poolName string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.createAttemptTimes[poolName])
}

func (f *fakeExtendedGkeManager) createAttemptTimestamps(poolName string) []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.createAttemptTimes[poolName])
}

func (f *fakeExtendedGkeManager) deleteAttempts(poolName string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deleteAttemptCount[poolName]
}

func (f *fakeExtendedGkeManager) refreshCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshCount
}

func (f *fakeExtendedGkeManager) refreshForceCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshForceCount
}

func (f *fakeExtendedGkeManager) Refresh() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshCount++
	return nil
}

func (f *fakeExtendedGkeManager) RefreshForce() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshForceCount++
	return nil
}

func (f *fakeExtendedGkeManager) NewNodePoolSpec(mig *GkeMig) (*gkeclient.NodePoolSpec, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	spec, ok := f.specsByMig[mig]
	if !ok {
		return nil, fmt.Errorf("nodePoolSpec not defined for mig %s", mig.Id())
	}
	return spec, nil
}

func (f *fakeExtendedGkeManager) CreateNodePoolNoRefresh(nodePoolName string, _ *gkeclient.NodePoolSpec) error {
	f.mu.Lock()
	f.activeOps++
	if f.activeOps > f.peakOps {
		f.peakOps = f.activeOps
	}
	f.startedOps = append(f.startedOps, "create:"+nodePoolName)
	f.createAttemptTimes[nodePoolName] = append(f.createAttemptTimes[nodePoolName], time.Now())

	var scriptedErr error
	hasScript := len(f.createScripts[nodePoolName]) > 0
	if hasScript {
		scriptedErr = f.createScripts[nodePoolName][0]
		f.createScripts[nodePoolName] = f.createScripts[nodePoolName][1:]
	}
	gate := f.createGates[nodePoolName]
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.activeOps--
		f.mu.Unlock()
	}()

	if hasScript && scriptedErr != nil {
		return scriptedErr
	}
	if gate != nil {
		select {
		case <-gate:
		case <-f.ctx.Done():
			return f.ctx.Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	pool := f.poolsByName[nodePoolName]
	f.clusterPools[pool.Name] = pool
	return nil
}

func (f *fakeExtendedGkeManager) DeleteNodePoolNoRefresh(mig *GkeMig) error {
	nodePoolName := mig.NodePoolName()
	f.mu.Lock()
	f.activeOps++
	if f.activeOps > f.peakOps {
		f.peakOps = f.activeOps
	}
	f.startedOps = append(f.startedOps, "delete:"+nodePoolName)
	f.deleteAttemptCount[nodePoolName]++
	gate := f.deleteGates[nodePoolName]
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.activeOps--
		f.mu.Unlock()
	}()

	if gate != nil {
		select {
		case <-gate:
		case <-f.ctx.Done():
			return f.ctx.Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.deleteErrs[nodePoolName]; err != nil {
		return err
	}
	delete(f.clusterPools, nodePoolName)
	return nil
}

func (f *fakeExtendedGkeManager) GetCluster() (gkeclient.Cluster, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getClusterErr != nil {
		return gkeclient.Cluster{}, f.getClusterErr
	}
	var pools []gkeclient.NodePool
	for name, pool := range f.clusterPools {
		if f.hiddenFromCluster[name] {
			continue
		}
		pools = append(pools, *pool)
	}
	return gkeclient.Cluster{NodePools: pools}, nil
}

func (f *fakeExtendedGkeManager) GetAllNodePoolNames() sets.Set[string] {
	f.mu.Lock()
	defer f.mu.Unlock()
	names := sets.New[string]()
	for name := range f.clusterPools {
		names.Insert(name)
	}
	return names
}

func (f *fakeExtendedGkeManager) IsMigStable(_ gce.Mig) (bool, error) {
	return true, nil
}

func (f *fakeExtendedGkeManager) SetInjectedMig(_, _ *GkeMig) {}

func (f *fakeExtendedGkeManager) GetDeploymentType(_ gce.GceRef, _ *gkeclient.NodePoolSpec) DeploymentTypeEnum {
	return DeploymentTypeUnspecified
}

func (f *fakeExtendedGkeManager) PopRecommendation(_ string) (ScaleUpRecommendation, bool) {
	return ScaleUpRecommendation{}, false
}

// fakeNodeGroupInitializer implements interfaces.AsyncNodeGroupUpdater and
// interfaces.AsyncNodeGroupInitializer with deterministic per-call gating.
type fakeNodeGroupInitializer struct {
	ctx     context.Context
	called  chan struct{}
	release chan struct{}

	mu            sync.Mutex
	blocking      bool
	active        int
	peakActive    int
	targetSizes   map[string]int64
	results       []interfaces.AsyncCreateNodePoolResult
	observedSizes []map[string]int64
}

func newFakeNodeGroupInitializer(ctx context.Context) *fakeNodeGroupInitializer {
	return &fakeNodeGroupInitializer{
		ctx:         ctx,
		called:      make(chan struct{}, 16),
		release:     make(chan struct{}, 16),
		targetSizes: make(map[string]int64),
	}
}

func (i *fakeNodeGroupInitializer) awaitCalls(t *testing.T, count int) {
	t.Helper()
	for range count {
		select {
		case <-i.called:
		case <-i.ctx.Done():
			t.Fatalf("context cancelled while waiting for %d InitializeNodeGroup call(s)", count)
		}
	}
}

func (i *fakeNodeGroupInitializer) setBlocking(blocking bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.blocking = blocking
}

func (i *fakeNodeGroupInitializer) releaseOne() {
	i.release <- struct{}{}
}

func (i *fakeNodeGroupInitializer) GetTargetSize(nodeGroupName string) int64 {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.targetSizes[nodeGroupName]
}

func (i *fakeNodeGroupInitializer) SetTargetSize(nodeGroupName string, size int64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.targetSizes[nodeGroupName] = size
}

func (i *fakeNodeGroupInitializer) ChangeTargetSize(nodeGroupName string, delta int64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	next := i.targetSizes[nodeGroupName] + delta
	if next < 0 {
		next = 0
	}
	i.targetSizes[nodeGroupName] = next
}

func (i *fakeNodeGroupInitializer) InitializeNodeGroup(result interfaces.AsyncCreateNodePoolResult) {
	i.mu.Lock()
	i.active++
	if i.active > i.peakActive {
		i.peakActive = i.active
	}
	i.results = append(i.results, result)
	i.observedSizes = append(i.observedSizes, maps.Clone(i.targetSizes))
	shouldBlock := i.blocking
	i.mu.Unlock()
	i.called <- struct{}{}

	defer func() {
		i.mu.Lock()
		i.active--
		i.mu.Unlock()
	}()

	if shouldBlock {
		select {
		case <-i.release:
		case <-i.ctx.Done():
		}
	}
}

func (i *fakeNodeGroupInitializer) callCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.results)
}

func (i *fakeNodeGroupInitializer) peakConcurrentCalls() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.peakActive
}

func (i *fakeNodeGroupInitializer) resultsCopy() []interfaces.AsyncCreateNodePoolResult {
	i.mu.Lock()
	defer i.mu.Unlock()
	return slices.Clone(i.results)
}

func (i *fakeNodeGroupInitializer) observedSizeAt(callIndex int, nodeGroupName string) int64 {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.observedSizes[callIndex][nodeGroupName]
}

// fakeNodeGroupFinalizer implements interfaces.AsyncNodeGroupFinalizer with
// optional per-call gating.
type fakeNodeGroupFinalizer struct {
	ctx     context.Context
	release chan struct{}

	mu       sync.Mutex
	blocking bool
	results  []interfaces.AsyncDeleteNodePoolResult
}

func newFakeNodeGroupFinalizer(ctx context.Context) *fakeNodeGroupFinalizer {
	return &fakeNodeGroupFinalizer{
		ctx:     ctx,
		release: make(chan struct{}, 16),
	}
}

func (f *fakeNodeGroupFinalizer) setBlocking(blocking bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocking = blocking
}

func (f *fakeNodeGroupFinalizer) releaseOne() {
	f.release <- struct{}{}
}

func (f *fakeNodeGroupFinalizer) FinalizeNodeGroup(result interfaces.AsyncDeleteNodePoolResult) {
	f.mu.Lock()
	f.results = append(f.results, result)
	shouldBlock := f.blocking
	f.mu.Unlock()

	if shouldBlock {
		select {
		case <-f.release:
		case <-f.ctx.Done():
		}
	}
}

func (f *fakeNodeGroupFinalizer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.results)
}

func (f *fakeNodeGroupFinalizer) resultsCopy() []interfaces.AsyncDeleteNodePoolResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.results)
}
