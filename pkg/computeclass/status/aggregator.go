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

package status

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/client"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/klog/v2"
	ctrClient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// BatchFlushInterval is the interval at which aggregated CRD status updates are periodically flushed to the API server.
	BatchFlushInterval = 30 * time.Second
)

// Aggregator is responsible for aggregating status updates for CRDs and periodically applying them.
type Aggregator struct {
	client             client.Client
	lister             lister.Lister
	dirtySet           map[CRDId]bool
	statusMap          map[CRDId]crd.CRDStatus
	inputCh            chan UpdateMessage
	ctrClient          ctrClient.Client
	experimentsManager experiments.Manager
	enableConfigHash   bool
	// uids holds the UID of the CRD object each status in statusMap belongs to.
	uids map[CRDId]types.UID
}

// NewAggregator creates a new Aggregator.
func NewAggregator(client client.Client, lister lister.Lister, inputCh chan UpdateMessage, ctrClient ctrClient.Client, experimentsManager experiments.Manager, enableConfigHash bool) *Aggregator {
	return &Aggregator{
		client:             client,
		lister:             lister,
		dirtySet:           make(map[CRDId]bool),
		statusMap:          make(map[CRDId]crd.CRDStatus),
		uids:               make(map[CRDId]types.UID),
		inputCh:            inputCh,
		ctrClient:          ctrClient,
		experimentsManager: experimentsManager,
		enableConfigHash:   enableConfigHash,
	}
}

// Start starts the aggregation loop.
func (a *Aggregator) Start(ctx context.Context) {
	ticker := time.NewTicker(BatchFlushInterval)
	defer ticker.Stop()

	cleanupTicker := time.NewTicker(10 * time.Minute)
	defer cleanupTicker.Stop()

	for {
		select {
		case msg := <-a.inputCh:
			if !computeclass.IsComputeClassEnhancedObservabilityEnabled(a.experimentsManager) {
				continue
			}
			a.processMessage(msg)

		case <-ticker.C:
			// 4. Batch Flush
			a.makeUpdates(ctx)

		case <-cleanupTicker.C:
			a.cleanup()

		case <-ctx.Done():
			return
		}
	}
}

func (a *Aggregator) processMessage(msg UpdateMessage) {
	// 1. Fetch or Init State
	crd, err := a.lister.Crd(msg.Id.CRDLabel, msg.Id.CRDName)
	if err != nil {
		klog.Errorf("Failed to fetch CRD %s/%s: %v", msg.Id.CRDLabel, msg.Id.CRDName, err)
		return
	}
	if crd == nil {
		// No CRD means it's not owned by this autoscaler instance (or is a
		// predefined compute class). Drop any state tracked from when it was
		// owned, so potential regaining of ownership starts from a fresh
		// status.
		klog.V(4).Infof("CRD %s/%s is predefined or not owned by this autoscaler instance, skipping status update", msg.Id.CRDLabel, msg.Id.CRDName)
		a.forget(msg.Id)
		return
	}
	if msg.OnlyIfTracked && !a.isTracked(crd) {
		klog.V(4).Infof("CRD %s/%s is not tracked by this aggregator, skipping status update", msg.Id.CRDLabel, msg.Id.CRDName)
		return
	}

	// 2. Apply the Functional Mutator
	// This merges the partial update into the master state safely.
	status := a.getOrCreateStatus(crd)
	before := status.GetCRDStatusPatch().DeepCopyObject()

	if a.enableConfigHash && computeclass.IsComputeClassConfigHashEnabled(a.experimentsManager) {
		// Surface CCC config hashes to the user via priority statuses.
		// These hashes are used to determine whether a node pool was created with the current configuration.
		populateConfigHashes(status, crd)
	}
	msg.Mutate(status)

	after := status.GetCRDStatusPatch()

	// 3. Mark as Dirty only if status actually changed
	if !apiequality.Semantic.DeepEqual(before, after) {
		a.dirtySet[msg.Id] = true
	}
}

func (a *Aggregator) cleanup() {
	count := 0
	for id := range a.statusMap {
		if crdObj, err := a.lister.Crd(id.CRDLabel, id.CRDName); err != nil || crdObj == nil || !a.isTracked(crdObj) {
			a.forget(id)
			count++
		}
	}
	klog.V(4).Infof("Aggregator cleanup removed metadata for %d CRDs.", count)
}

func (a *Aggregator) makeUpdates(ctx context.Context) {
	if !computeclass.IsComputeClassEnhancedObservabilityEnabled(a.experimentsManager) {
		return
	}
	klog.V(4).Infof("Aggregator flushing updates for %d CRDs.", len(a.dirtySet))
	for crdId := range a.dirtySet {
		crd, err := a.lister.Crd(crdId.CRDLabel, crdId.CRDName)
		if err != nil {
			klog.Errorf("Failed to fetch CRD %s/%s for update: %v", crdId.CRDLabel, crdId.CRDName, err)
			continue
		}
		if crd == nil {
			// Ownership moved to another autoscaler instance after the CRD was
			// marked dirty. Drop the pending update and the tracked status; the
			// current owner is responsible for the status now.
			klog.V(4).Infof("CRD %s/%s no longer owned by this autoscaler instance, dropping pending status update", crdId.CRDLabel, crdId.CRDName)
			a.forget(crdId)
			continue
		}
		if uid, ok := a.uids[crdId]; ok && uid != crd.UID() {
			// The CRD was recreated after the update was made, so it belongs to
			// the deleted object.
			klog.V(4).Infof("CRD %s/%s was recreated, dropping pending status update of the old object", crdId.CRDLabel, crdId.CRDName)
			a.forget(crdId)
			continue
		}
		status := a.getOrCreateStatus(crd)
		patchObj := status.GetCRDStatusPatch()
		patchData, err := json.Marshal(patchObj)
		if err != nil {
			klog.Errorf("Failed to marshal status patch for CRD %s/%s: %v", crdId.CRDLabel, crdId.CRDName, err)
			continue
		}

		start := time.Now()
		err = a.ctrClient.Status().Patch(ctx, patchObj, ctrClient.RawPatch(types.ApplyPatchType, patchData), ctrClient.FieldOwner("cluster-autoscaler"), ctrClient.ForceOwnership)
		metrics.Metrics.ObserveCCApiPatch(time.Since(start), errorCode(err))

		if err != nil {
			klog.Errorf("Failed to patch status for CRD %s/%s: %v", crdId.CRDLabel, crdId.CRDName, err)
		}
	}
	// reset the dirty set
	a.dirtySet = make(map[CRDId]bool)
}

func (a *Aggregator) getOrCreateStatus(crdObj crd.CRD) crd.CRDStatus {
	id := statusKey(crdObj)

	if a.isTracked(crdObj) {
		return a.statusMap[id]
	}
	if _, ok := a.statusMap[id]; ok {
		// The CRD was deleted and recreated under the same name. The tracked
		// status belongs to the old object, so the new one starts fresh.
		klog.V(4).Infof("CRD %s/%s was recreated, dropping the status tracked for the old object", id.CRDLabel, id.CRDName)
		a.forget(id)
	}

	status := ccc.NewCccCRDStatus(crdObj.Name())

	a.statusMap[id] = status
	a.uids[id] = crdObj.UID()
	return status
}

// isTracked returns whether a status is tracked for this CRD object, as opposed
// to none or one for an older object with the same name.
func (a *Aggregator) isTracked(crdObj crd.CRD) bool {
	id := statusKey(crdObj)
	_, ok := a.statusMap[id]
	return ok && a.uids[id] == crdObj.UID()
}

// forget drops all state tracked for the CRD with the given id.
func (a *Aggregator) forget(id CRDId) {
	delete(a.statusMap, id)
	delete(a.uids, id)
	delete(a.dirtySet, id)
}

// statusKey returns the key under which the status of a CRD is tracked.
func statusKey(crdObj crd.CRD) CRDId {
	return CRDId{
		CRDName:  crdObj.Name(),
		CRDLabel: crdObj.Label(),
	}
}

func errorCode(err error) string {
	if err == nil {
		return "200"
	}
	var statusErr apierrors.APIStatus
	if errors.As(err, &statusErr) {
		return strconv.Itoa(int(statusErr.Status().Code))
	}
	return "error"
}

func populateConfigHashes(status crd.CRDStatus, crdObj crd.CRD) {
	for idx, rule := range crdObj.Rules() {
		if hash := crdObj.ConfigHash(rule); hash != "" {
			status.UpdateRuleConfigHash(strconv.Itoa(idx), hash)
		}
	}
	if crdObj.ScaleUpAnyway() {
		if hash := crdObj.ConfigHash(nil); hash != "" {
			status.UpdateRuleConfigHash("ScaleUpAnyway", hash)
		}
	}
}
