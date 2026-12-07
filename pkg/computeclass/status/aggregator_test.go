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
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	ctrl_client "sigs.k8s.io/controller-runtime/pkg/client"
)

type fakeStatusWriter struct {
	ctrl_client.SubResourceWriter
	patches []ctrl_client.Object
	err     error
}

func (w *fakeStatusWriter) Patch(ctx context.Context, obj ctrl_client.Object, patch ctrl_client.Patch, opts ...ctrl_client.SubResourcePatchOption) error {
	if w.err != nil {
		return w.err
	}
	w.patches = append(w.patches, obj)
	return nil
}

type fakeStatusClient struct {
	ctrl_client.Client
	writer *fakeStatusWriter
}

func newFakeStatusClient() *fakeStatusClient {
	return &fakeStatusClient{
		writer: &fakeStatusWriter{},
	}
}

func (c *fakeStatusClient) Status() ctrl_client.SubResourceWriter {
	return c.writer
}

func TestAggregator_ProcessMessage(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crd1 := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName("test-ccc"),
	)
	now := time.Now()

	testCases := []struct {
		name          string
		crds          []crd.CRD
		msgId         CRDId
		setup         func(status crd.CRDStatus)
		mutate        Mutator
		onlyIfTracked bool
		wantDirty     bool
		wantInMap     bool
	}{
		{
			name:  "valid mutation changing status marks CRD as dirty",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "test-ccc"},
			mutate: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
			},
			wantDirty: true,
			wantInMap: true,
		},
		{
			name:  "no-op mutation does not mark CRD as dirty",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "test-ccc"},
			mutate: func(status crd.CRDStatus) {
				// No mutations performed
			},
			wantDirty: false,
			wantInMap: true,
		},
		{
			name:  "condition with different timestamp but other fields equal does not trigger change",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "test-ccc"},
			setup: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{
					Type:               "Ready",
					Status:             metav1.ConditionTrue,
					Reason:             "ReasonA",
					Message:            "MessageA",
					LastTransitionTime: metav1.NewTime(now),
				}})
			},
			mutate: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{
					Type:               "Ready",
					Status:             metav1.ConditionTrue,
					Reason:             "ReasonA",
					Message:            "MessageA",
					LastTransitionTime: metav1.NewTime(now.Add(1 * time.Minute)),
				}})
			},
			wantDirty: false,
			wantInMap: true,
		},
		{
			name:  "message for non-existent CRD is ignored",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "missing-ccc"},
			mutate: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
			},
			wantDirty: false,
			wantInMap: false,
		},
		{
			// Starting to track the CRD would make this aggregator patch it
			// on its next flush, taking over fields another shard owns.
			name:  "message restricted to tracked CRDs is dropped for a CRD without a status",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "test-ccc"},
			mutate: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
			},
			onlyIfTracked: true,
			wantDirty:     false,
			wantInMap:     false,
		},
		{
			name:  "message restricted to tracked CRDs is applied to a CRD with a status",
			crds:  []crd.CRD{crd1},
			msgId: CRDId{CRDLabel: testCrdLabel, CRDName: "test-ccc"},
			setup: func(status crd.CRDStatus) {},
			mutate: func(status crd.CRDStatus) {
				status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
			},
			onlyIfTracked: true,
			wantDirty:     true,
			wantInMap:     true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockLister := lister.NewMockCrdLister(tc.crds)
			mockLister.SetCrdLabel(testCrdLabel)

			mgr := experiments.NewMockManagerWithOptions(
				version.Version{2, 0, 0, 0},
				map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
				map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
			)
			aggregator := NewAggregator(nil, mockLister, make(chan UpdateMessage), newFakeStatusClient(), mgr, false)
			if tc.setup != nil {
				crdObj, _ := mockLister.Crd(tc.msgId.CRDLabel, tc.msgId.CRDName)
				if crdObj != nil {
					status := aggregator.getOrCreateStatus(crdObj)
					tc.setup(status)
				}
			}

			aggregator.processMessage(UpdateMessage{
				Id:            tc.msgId,
				Mutate:        tc.mutate,
				OnlyIfTracked: tc.onlyIfTracked,
			})

			assert.Equal(t, tc.wantDirty, aggregator.dirtySet[tc.msgId])
			if tc.wantInMap {
				assert.Contains(t, aggregator.statusMap, tc.msgId)
			} else {
				assert.NotContains(t, aggregator.statusMap, tc.msgId)
			}
		})
	}
}

type fakeCRDStatusForHash struct {
	crd.CRDStatus
	hashes map[string]string
}

func (f *fakeCRDStatusForHash) UpdateRuleConfigHash(ruleIdx string, hash string) {
	if f.hashes == nil {
		f.hashes = make(map[string]string)
	}
	f.hashes[ruleIdx] = hash
}

func TestPopulateConfigHashes(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"

	testCases := []struct {
		name         string
		crdObj       crd.CRD
		expectedHash map[string]string
	}{
		{
			name: "populates hashes for rules",
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash-123"),
			),
			expectedHash: map[string]string{},
		},
		{
			name: "populates hash for ScaleUpAnyway",
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash-fallback"),
				crd.WithScaleUpAnyway(),
			),
			expectedHash: map[string]string{
				"ScaleUpAnyway": "test-hash-fallback",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeStatus := &fakeCRDStatusForHash{}
			populateConfigHashes(fakeStatus, tc.crdObj)

			if len(tc.expectedHash) == 0 {
				assert.Empty(t, fakeStatus.hashes)
			} else {
				for k, v := range tc.expectedHash {
					assert.Equal(t, v, fakeStatus.hashes[k])
				}
			}
		})
	}
}

func TestAggregator_ExperimentEnabledVsDisabled(t *testing.T) {
	testCrd := crd.NewTestCrd(
		crd.WithLabel("test-label"),
		crd.WithName("test-crd"),
	)
	mockLister := lister.NewMockCrdLister([]crd.CRD{testCrd})
	mockLister.SetCrdLabel("test-label")

	t.Run("experiment disabled - ignores updates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			inputCh := make(chan UpdateMessage, 10)
			mgr := experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: false},
				map[string]string{},
			)
			aggregator := NewAggregator(nil, mockLister, inputCh, nil, mgr, false)

			ctx, cancel := context.WithCancel(context.Background())

			go aggregator.Start(ctx)

			crdId := CRDId{CRDName: "test-crd", CRDLabel: "test-label"}
			inputCh <- UpdateMessage{
				Id: crdId,
				Mutate: func(s crd.CRDStatus) {
					// mutating status
				},
			}

			// Wait for inputCh processing, then stop aggregator loop completely
			synctest.Wait()
			cancel()
			synctest.Wait()

			assert.Empty(t, aggregator.dirtySet)
			assert.Empty(t, aggregator.statusMap)
		})
	})

	t.Run("experiment enabled - processes updates", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			inputCh := make(chan UpdateMessage, 10)
			mgr := experiments.NewMockManagerWithOptions(
				version.Version{2, 0, 0, 0},
				map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
				map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
			)
			aggregator := NewAggregator(nil, mockLister, inputCh, nil, mgr, false)

			ctx, cancel := context.WithCancel(context.Background())

			go aggregator.Start(ctx)

			crdId := CRDId{CRDName: "test-crd", CRDLabel: "test-label"}
			inputCh <- UpdateMessage{
				Id: crdId,
				Mutate: func(s crd.CRDStatus) {
					// mutating status
					s.UpdateConditions([]metav1.Condition{{
						Type: "Ready", Status: metav1.ConditionTrue,
					}})
				},
			}

			// Wait for inputCh processing, then stop aggregator loop completely
			synctest.Wait()
			cancel()
			synctest.Wait()

			assert.True(t, aggregator.dirtySet[crdId])
			assert.NotNil(t, aggregator.statusMap[crdId])
		})
	})
}

func TestErrorCode(t *testing.T) {
	testCases := []struct {
		name     string
		err      error
		expected string
	}{
		{
			name:     "nil error returns 200",
			err:      nil,
			expected: "200",
		},
		{
			name:     "direct StatusError returns code",
			err:      &apierrors.StatusError{ErrStatus: metav1.Status{Code: 409}},
			expected: "409",
		},
		{
			name:     "wrapped StatusError returns code with errors.As",
			err:      fmt.Errorf("failed to patch: %w", &apierrors.StatusError{ErrStatus: metav1.Status{Code: 404}}),
			expected: "404",
		},
		{
			name:     "non-status error returns error",
			err:      fmt.Errorf("some generic error"),
			expected: "error",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, errorCode(tc.err))
		})
	}
}

func TestAggregator_MakeUpdates_Metrics(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)
	testCrdLabel := "ComputeClass"
	crd1 := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName("test-ccc-1"),
	)
	mockLister := lister.NewMockCrdLister([]crd.CRD{crd1})
	mockLister.SetCrdLabel(testCrdLabel)

	mgr := experiments.NewMockManagerWithOptions(
		version.Version{2, 0, 0, 0},
		map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
		map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
	)

	testCases := []struct {
		name         string
		patchErr     error
		expectedCode string
	}{
		{
			name:         "successful patch increments 200 metric",
			patchErr:     nil,
			expectedCode: "200",
		},
		{
			name:         "failed patch with StatusError increments error code metric",
			patchErr:     fmt.Errorf("failed to patch: %w", &apierrors.StatusError{ErrStatus: metav1.Status{Code: 409}}),
			expectedCode: "409",
		},
		{
			name:         "failed patch with generic error increments error metric",
			patchErr:     fmt.Errorf("generic error"),
			expectedCode: "error",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()
			client := newFakeStatusClient()
			client.writer.err = tc.patchErr
			aggregator := NewAggregator(nil, mockLister, make(chan UpdateMessage), client, mgr, false)
			crdId := CRDId{CRDName: "test-ccc-1", CRDLabel: testCrdLabel}
			aggregator.dirtySet[crdId] = true

			aggregator.makeUpdates(context.Background())

			reqCount, err := metrics.GetCCStatusApiPatchRequestsCountForTest(tc.expectedCode)
			assert.NoError(t, err)
			assert.Equal(t, float64(1), reqCount)

			durCount, err := metrics.GetCCStatusApiPatchDurationCountForTest(tc.expectedCode)
			assert.NoError(t, err)
			assert.Equal(t, uint64(1), durCount)
			assert.Empty(t, aggregator.dirtySet)
		})
	}
}

func TestAggregator_ProcessMessage_ConfigHash(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"

	testCases := []struct {
		name             string
		enableFlag       bool
		enableExperiment bool
		crdObj           crd.CRD
		wantDirty        bool
	}{
		{
			name:             "flag enabled, experiment enabled -> dirty",
			enableFlag:       true,
			enableExperiment: true,
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash"),
				crd.WithScaleUpAnyway(),
			),
			wantDirty: true,
		},
		{
			name:             "flag disabled, experiment enabled -> not dirty",
			enableFlag:       false,
			enableExperiment: true,
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash"),
				crd.WithScaleUpAnyway(),
			),
			wantDirty: false,
		},
		{
			name:             "flag enabled, experiment disabled -> not dirty",
			enableFlag:       true,
			enableExperiment: false,
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash"),
				crd.WithScaleUpAnyway(),
			),
			wantDirty: false,
		},
		{
			name:             "flag disabled, experiment disabled -> not dirty",
			enableFlag:       false,
			enableExperiment: false,
			crdObj: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName(crdName),
				crd.WithConfigHash("test-hash"),
				crd.WithScaleUpAnyway(),
			),
			wantDirty: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockLister := lister.NewMockCrdLister([]crd.CRD{tc.crdObj})
			mockLister.SetCrdLabel(testCrdLabel)

			var expFlags map[string]bool
			if tc.enableExperiment {
				expFlags = map[string]bool{experiments.ComputeClassConfigHashEnabledFlag: true}
			} else {
				expFlags = map[string]bool{experiments.ComputeClassConfigHashEnabledFlag: false}
			}

			mgr := experiments.NewMockManagerWithOptions(
				version.Version{2, 0, 0, 0},
				expFlags,
				map[string]string{experiments.ComputeClassConfigHashMinCAVersionFlag: "1.0.0"},
			)

			aggregator := NewAggregator(nil, mockLister, make(chan UpdateMessage), newFakeStatusClient(), mgr, tc.enableFlag)
			msgId := CRDId{CRDLabel: testCrdLabel, CRDName: crdName}

			aggregator.processMessage(UpdateMessage{
				Id: msgId,
				Mutate: func(status crd.CRDStatus) {
					// no-op
				},
			})

			assert.Equal(t, tc.wantDirty, aggregator.dirtySet[msgId])
		})
	}
}

func TestAggregator_CrdNoLongerOwned(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"
	crdId := CRDId{CRDLabel: testCrdLabel, CRDName: crdName}
	ownedCrd := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName(crdName),
		crd.WithAnnotations(map[string]string{options.AutoscalerNameAnnotation: options.StandardAutoscalerName}),
	)
	unownedCrd := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName(crdName),
		crd.WithAnnotations(map[string]string{options.AutoscalerNameAnnotation: options.SolverAutoscalerName}),
	)
	mgr := experiments.NewMockManagerWithOptions(
		version.Version{2, 0, 0, 0},
		map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
		map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
	)
	markReady := UpdateMessage{
		Id: crdId,
		Mutate: func(status crd.CRDStatus) {
			status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
		},
	}

	testCases := []struct {
		name string
		// act runs after the CRD has been marked dirty while owned and then
		// handed over to another autoscaler.
		act func(a *Aggregator)
	}{
		{
			name: "makeUpdates drops the pending update",
			act:  func(a *Aggregator) { a.makeUpdates(context.Background()) },
		},
		{
			name: "processMessage drops tracked state",
			act:  func(a *Aggregator) { a.processMessage(markReady) },
		},
		{
			name: "cleanup drops tracked state",
			act:  func(a *Aggregator) { a.cleanup() },
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			baseLister := lister.NewMockCrdListerWithLabel([]crd.CRD{ownedCrd}, testCrdLabel)
			filteredLister := lister.NewFilteredCccLister(baseLister, []string{options.StandardAutoscalerName})
			client := newFakeStatusClient()
			aggregator := NewAggregator(nil, filteredLister, make(chan UpdateMessage), client, mgr, false)

			aggregator.processMessage(markReady)
			assert.True(t, aggregator.dirtySet[crdId])
			assert.Contains(t, aggregator.statusMap, crdId)

			baseLister.SetCrds([]crd.CRD{unownedCrd})
			assert.NotPanics(t, func() { tc.act(aggregator) })

			assert.Empty(t, client.writer.patches)
			assert.Empty(t, aggregator.dirtySet)
			assert.Empty(t, aggregator.statusMap)
		})
	}
}

func TestAggregator_CrdRecreated(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"
	crdId := CRDId{CRDLabel: testCrdLabel, CRDName: crdName}
	newCrd := func(uid types.UID) crd.CRD {
		return crd.NewTestCrd(crd.WithLabel(testCrdLabel), crd.WithName(crdName), crd.WithUID(uid))
	}
	mgr := experiments.NewMockManagerWithOptions(
		version.Version{2, 0, 0, 0},
		map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
		map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
	)
	recordScaleUp := UpdateMessage{
		Id: crdId,
		Mutate: func(status crd.CRDStatus) {
			status.UpdateRuleScalingHistory("0", crd.ScalingEventsHistory{ProvisionedNodesCount: 3})
		},
	}

	testCases := []struct {
		name          string
		recreatedUID  types.UID
		onlyIfTracked bool
		wantHistory   *crd.ScalingEventsHistory
		wantTracked   bool
	}{
		{
			name:         "same object keeps its status",
			recreatedUID: "uid-1",
			wantHistory:  &crd.ScalingEventsHistory{ProvisionedNodesCount: 3},
			wantTracked:  true,
		},
		{
			name:         "recreated object starts from a fresh status",
			recreatedUID: "uid-2",
			wantTracked:  true,
		},
		{
			name:          "recreated object is not tracked yet",
			recreatedUID:  "uid-2",
			onlyIfTracked: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			baseLister := lister.NewMockCrdListerWithLabel([]crd.CRD{newCrd("uid-1")}, testCrdLabel)
			aggregator := NewAggregator(nil, baseLister, make(chan UpdateMessage), newFakeStatusClient(), mgr, false)
			aggregator.processMessage(recordScaleUp)

			baseLister.SetCrds([]crd.CRD{newCrd(tc.recreatedUID)})
			aggregator.processMessage(UpdateMessage{
				Id:            crdId,
				OnlyIfTracked: tc.onlyIfTracked,
				Mutate: func(status crd.CRDStatus) {
					status.UpdateConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}})
				},
			})

			if !tc.wantTracked {
				assert.False(t, aggregator.isTracked(newCrd(tc.recreatedUID)))
				return
			}
			assert.True(t, aggregator.isTracked(newCrd(tc.recreatedUID)))
			assert.Equal(t, tc.wantHistory, aggregator.statusMap[crdId].GetRuleScalingHistory("0"))
		})
	}
}

func TestAggregator_CrdRecreatedDropsOldState(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"
	crdId := CRDId{CRDLabel: testCrdLabel, CRDName: crdName}
	newCrd := func(uid types.UID) crd.CRD {
		return crd.NewTestCrd(crd.WithLabel(testCrdLabel), crd.WithName(crdName), crd.WithUID(uid))
	}
	mgr := experiments.NewMockManagerWithOptions(
		version.Version{2, 0, 0, 0},
		map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
		map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
	)

	testCases := []struct {
		name string
		act  func(ctx context.Context, a *Aggregator)
	}{
		{
			name: "makeUpdates drops the pending update of the old object",
			act:  func(ctx context.Context, a *Aggregator) { a.makeUpdates(ctx) },
		},
		{
			name: "cleanup drops the status of the old object",
			act:  func(_ context.Context, a *Aggregator) { a.cleanup() },
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			baseLister := lister.NewMockCrdListerWithLabel([]crd.CRD{newCrd("uid-1")}, testCrdLabel)
			client := newFakeStatusClient()
			aggregator := NewAggregator(nil, baseLister, make(chan UpdateMessage), client, mgr, false)
			aggregator.processMessage(UpdateMessage{
				Id: crdId,
				Mutate: func(status crd.CRDStatus) {
					status.UpdateRuleScalingHistory("0", crd.ScalingEventsHistory{ProvisionedNodesCount: 3})
				},
			})
			assert.True(t, aggregator.dirtySet[crdId])

			baseLister.SetCrds([]crd.CRD{newCrd("uid-2")})
			tc.act(t.Context(), aggregator)

			assert.Empty(t, client.writer.patches)
			assert.Empty(t, aggregator.dirtySet)
			assert.Empty(t, aggregator.statusMap)
			assert.Empty(t, aggregator.uids)
		})
	}
}

func TestAggregator_CrdRecreatedDropsPendingUpdateOfOldObject(t *testing.T) {
	testCrdLabel := "ComputeClass"
	crdName := "test-ccc"
	crdId := CRDId{CRDLabel: testCrdLabel, CRDName: crdName}
	newCrd := func(uid types.UID) crd.CRD {
		return crd.NewTestCrd(crd.WithLabel(testCrdLabel), crd.WithName(crdName), crd.WithUID(uid))
	}
	mgr := experiments.NewMockManagerWithOptions(
		version.Version{2, 0, 0, 0},
		map[string]bool{experiments.ComputeClassEnhancedObservabilityEnabledFlag: true},
		map[string]string{experiments.ComputeClassEnhancedObservabilityMinCAVersionFlag: "1.0.0"},
	)
	baseLister := lister.NewMockCrdListerWithLabel([]crd.CRD{newCrd("uid-1")}, testCrdLabel)
	client := newFakeStatusClient()
	aggregator := NewAggregator(nil, baseLister, make(chan UpdateMessage), client, mgr, false)
	aggregator.processMessage(UpdateMessage{
		Id: crdId,
		Mutate: func(status crd.CRDStatus) {
			status.UpdateRuleScalingHistory("0", crd.ScalingEventsHistory{ProvisionedNodesCount: 3})
		},
	})
	require.True(t, aggregator.dirtySet[crdId])

	// An update that doesn't change the status of the recreated object.
	baseLister.SetCrds([]crd.CRD{newCrd("uid-2")})
	aggregator.processMessage(UpdateMessage{Id: crdId, Mutate: func(crd.CRDStatus) {}})
	aggregator.makeUpdates(t.Context())

	assert.True(t, aggregator.isTracked(newCrd("uid-2")))
	assert.Empty(t, aggregator.dirtySet)
	assert.Empty(t, client.writer.patches)
}
