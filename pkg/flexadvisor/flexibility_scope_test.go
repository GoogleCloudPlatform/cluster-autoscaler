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

package flexadvisor

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/api"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/utils/ptr"
)

func TestDoApiCallAndUpdateScope(t *testing.T) {
	oldAvailability1 := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").WithZonalInstanceCount(map[string]int{"us-central1-a": 10}).Build()
	oldAvailability2 := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-2").WithZonalInstanceCount(map[string]int{"us-central1-a": 30}).Build()
	newAvailability1 := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").WithZonalInstanceCount(map[string]int{"us-central1-a": 20}).Build()
	newAvailability2 := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-2").WithZonalInstanceCount(map[string]int{"us-central1-b": 5}).Build()
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "scope-1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	testCases := []struct {
		name                          string
		initialSetup                  func(*flexAdvisor, *mockAdviceProvider)
		want                          map[string]*instanceavailability.Snapshot
		wantRemovedInstanceConfigKeys []string
	}{
		{
			name: "Successful API call updates existing and adds new",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponseFirst := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": oldAvailability1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponseFirst, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				mockApiResponseSecond := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": newAvailability1,
					"InstanceConfig-key-2": newAvailability2,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponseSecond, nil)
			},
			want: map[string]*instanceavailability.Snapshot{
				"InstanceConfig-key-1": newAvailability1.NewSnapshot(),
				"InstanceConfig-key-2": newAvailability2.NewSnapshot(),
			},
		},
		{
			name: "API call returns an error, initial state is preserved",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponseFirst := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": oldAvailability1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponseFirst, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				p.On("FetchCapacityGuidance").Return(nil, fmt.Errorf("api call error"))
			},
			want: map[string]*instanceavailability.Snapshot{
				"InstanceConfig-key-1": oldAvailability1.NewSnapshot(),
			},
		},
		{
			name: "API call removes an old config by not returning it",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponseFirst := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": oldAvailability1,
					"InstanceConfig-key-2": oldAvailability2,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponseFirst, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				mockApiResponseSecond := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": newAvailability1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponseSecond, nil)
			},
			want: map[string]*instanceavailability.Snapshot{
				"InstanceConfig-key-1": newAvailability1.NewSnapshot(),
			},
			wantRemovedInstanceConfigKeys: []string{"InstanceConfig-key-2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, adaptivePollingTestManager(false, nil))
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)

				tc.initialSetup(fa, mockProvider)
				// 1 waiter for flexibility scope refresh, 1 waiter for removing expired flexibility scopes
				synctest.Wait()

				// trigger the api call to refresh cache
				time.Sleep(11 * time.Second)

				// wait for refresh to finish
				synctest.Wait()

				for instanceConfigKey, wantSnapshot := range tc.want {
					got, err := fa.GetAvailabilitySnapshot("scope-1", instanceConfigKey)
					assert.NoError(t, err)
					assert.NotNil(t, got)
					got.SetProvider(nil)
					assert.Equal(t, *wantSnapshot, *got)
				}

				for _, removedKey := range tc.wantRemovedInstanceConfigKeys {
					got, err := fa.AwaitAvailabilitySnapshotWithTimeout("scope-1", removedKey, firstFetchTimeout)
					assert.Nil(t, got)
					assert.Equal(t, InstanceConfigUnavailableError{
						reason:              InstanceConfigUnavailableReasonInstanceConfigNotPresentInGceResponse,
						flexibilityScopeKey: "scope-1",
						instanceConfigKey:   removedKey,
					}, err)
				}
			})
		})
	}
}

// TestScopeWorker_PeriodicRefreshWithConstantTraffic tests against bug found at b/533463854
// Previously, sending provisioning decisions would cause `refreshScope` timer to reset,
// leading to scopes not being refreshed on time. This test guards against that, verifying
// that even with full queue, scopes are being refreshed at the required 10 sec interval.
func TestScopeWorker_PeriodicRefreshWithConstantTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mockProvider := &mockAdviceProvider{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		crd1 := ccc.NewCccCrd(&v1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "scope-1"},
			Spec: v1.ComputeClassSpec{
				Priorities: []v1.Priority{{MachineType: ptr.To("e2-standard-2")}},
			},
		}, "", false, crd.TestDefaultDataProvider(), nil)

		instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
		optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, adaptivePollingTestManager(false, nil))

		configKey := api.NewInstanceConfig("e2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration).Signature()
		availability := api.NewTestInstanceAvailabilityBuilder("scope-1", configKey).WithZonalInstanceCount(map[string]int{"us-west1-a": 10}).Build()

		fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)
		assert.NoError(t, err)

		mockProvider.On("FetchCapacityGuidance").Return(map[string]*api.InstanceAvailability{configKey: availability}, nil).Once()
		assert.NoError(t, fa.RegisterFlexibilityScope("scope-1"))
		_, err = fa.AwaitAvailabilitySnapshotWithTimeout("scope-1", configKey, firstFetchTimeout)
		assert.NoError(t, err)

		countFetchCalls := 0
		expectedCountFetchCalls := 10
		mockProvider.On("FetchCapacityGuidance").Return(func() map[string]*api.InstanceAvailability {
			countFetchCalls += 1
			return map[string]*api.InstanceAvailability{configKey: api.NewTestInstanceAvailabilityBuilder("scope-1", configKey).WithZonalInstanceCount(map[string]int{"us-west1-a": 10}).Build()}
		}, nil).Times(expectedCountFetchCalls)
		mockProvider.On("SendCapacityDecision", mock.Anything).Return(nil)

		// Wait for background goroutines to settle
		synctest.Wait()

		// Start flooder
		flooderCtx, flooderCancel := context.WithCancel(ctx)
		defer flooderCancel()
		go func() {
			for {
				select {
				case <-flooderCtx.Done():
					return
				case <-time.After(1 * time.Second):
					_ = fa.MarkUsed("scope-1", configKey, "guidance-id", "decision-id", map[string]int{"us-west1-a": 1})
				}
			}
		}()

		// Wait for flooder to block on time.After
		synctest.Wait()

		// Step 1s at a time for 101 seconds (10 full 10s refresh intervals)
		for i := 0; i < expectedCountFetchCalls*10+1; i++ {
			time.Sleep(1 * time.Second)
			synctest.Wait()
		}

		assert.Equal(t, expectedCountFetchCalls, countFetchCalls, fmt.Sprintf("FetchCapacityGuidance should be called exactly %d times", expectedCountFetchCalls))
		mockProvider.AssertExpectations(t)
	})
}

func TestCappedKeysMap_ScopeIsUpdatedWhenCrdChanges(t *testing.T) {
	maxInstanceConfigs := 3
	initializeTest := func(ctx context.Context) (*lister.MockCrdLister, *flexAdvisor) {
		mockProvider := &mockAdviceProvider{}
		mockLister := lister.NewMockCrdLister([]crd.CRD{ccc.NewCccCrd(&v1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "scope-1",
			},
			Spec: v1.ComputeClassSpec{
				Priorities: []v1.Priority{
					{MachineType: ptr.To("e2-standard-2"), Spot: ptr.To(true)},
					{MachineType: ptr.To("e2-standard-4"), Spot: ptr.To(true)},
					{MachineType: ptr.To("e2-standard-8"), Spot: ptr.To(true)},
					{MachineType: ptr.To("e2-standard-16"), Spot: ptr.To(true)},
					{MachineType: ptr.To("e2-standard-32"), Spot: ptr.To(true)},
				},
			},
		}, "", false, crd.TestDefaultDataProvider(), nil),
		})

		instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-central1-a"}, nil, machinetypes.E2, true, nil)
		optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, adaptivePollingTestManager(false, nil))
		instanceConfigGenerator := NewInstanceConfigGenerator(ctx, mockLister, instanceConfigCloudProvider, optionsTracker, WithMaxInstanceConfigs(maxInstanceConfigs))

		fa, err := NewFlexAdvisor(ctx,
			mockProvider,
			mockLister,
			instanceConfigCloudProvider,
			optionsTracker,
			nil,
			nil,
			withInstanceConfigGenerator(instanceConfigGenerator),
		)
		assert.NoError(t, err)

		mockProvider.On("FetchCapacityGuidance").Return(map[string]*api.InstanceAvailability{}, nil).Twice()

		assert.NoError(t, fa.RegisterFlexibilityScope("scope-1"))
		return mockLister, fa
	}

	getCappedKeysMapCopy := func(scope *flexibilityScope) map[string]bool {
		scope.mutex.Lock()
		defer scope.mutex.Unlock()
		cappedKeysMapCopy := make(map[string]bool, len(scope.cappedKeysMap))
		for k, v := range scope.cappedKeysMap {
			cappedKeysMapCopy[k] = v
		}
		return cappedKeysMapCopy
	}

	t.Run("CCC changes - cappedKeysMap is updated", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			mockLister, fa := initializeTest(ctx)

			synctest.Wait()

			scope, ok, _ := fa.getScope("scope-1")
			assert.True(t, ok)

			assert.Equal(t, map[string]bool{
				api.NewInstanceConfig("e2-standard-2", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():  false,
				api.NewInstanceConfig("e2-standard-4", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():  false,
				api.NewInstanceConfig("e2-standard-8", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():  false,
				api.NewInstanceConfig("e2-standard-16", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature(): true,
				api.NewInstanceConfig("e2-standard-32", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature(): true,
			}, getCappedKeysMapCopy(scope))

			// update crd to one with less machine types - should update the capped keys map
			mockLister.SetCrds([]crd.CRD{ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "scope-1",
				},
				Spec: v1.ComputeClassSpec{
					Priorities: []v1.Priority{
						{MachineType: ptr.To("e2-standard-2"), Spot: ptr.To(true)},
						{MachineType: ptr.To("e2-standard-4"), Spot: ptr.To(true)},
						{MachineType: ptr.To("e2-standard-8")},
						{MachineType: ptr.To("e2-standard-16"), Spot: ptr.To(true)},
					},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil),
			})

			time.Sleep(11 * time.Second)
			synctest.Wait()

			scope, ok, _ = fa.getScope("scope-1")
			assert.True(t, ok)

			// cappedKeysMap has less keys to reflect updated CCC
			assert.Equal(t, map[string]bool{
				api.NewInstanceConfig("e2-standard-2", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():     false,
				api.NewInstanceConfig("e2-standard-4", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():     false,
				api.NewInstanceConfig("e2-standard-8", "", 0, 0, instanceavailability.Standard, api.EmptyMaxRunDuration).Signature(): false,
				api.NewInstanceConfig("e2-standard-16", "", 0, 0, instanceavailability.Spot, api.EmptyMaxRunDuration).Signature():    true,
			}, getCappedKeysMapCopy(scope))
		})
	})
}

var registerOnce sync.Once

func TestResponseValidation_Metrics(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "scope-1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	configKeyStandard := api.NewInstanceConfig("e2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration).Signature()

	testCases := []struct {
		name                 string
		mockCapacityGuidance map[string]*api.InstanceAvailability
		reason               metrics.FAResponseErrorReason
		expectedInc          int
	}{
		{
			name:                 "Backend response missing requested instance configuration",
			mockCapacityGuidance: map[string]*api.InstanceAvailability{},
			reason:               metrics.ResponseMissingInstanceConfig,
			expectedInc:          1,
		},
		{
			name: "Backend response missing requested zone",
			mockCapacityGuidance: map[string]*api.InstanceAvailability{
				configKeyStandard: api.NewTestInstanceAvailabilityBuilder("scope-1", configKeyStandard).
					WithZonalInstanceCount(map[string]int{"us-west1-b": 10}).
					Build(),
			},
			reason:      metrics.ResponseMissingZone,
			expectedInc: 1,
		},
		{
			name: "Backend response negative instance count",
			mockCapacityGuidance: map[string]*api.InstanceAvailability{
				configKeyStandard: api.NewTestInstanceAvailabilityBuilder("scope-1", configKeyStandard).
					WithZonalInstanceCount(map[string]int{"us-west1-a": -5, "us-west1-b": 10, "us-west1-c": 10}).
					Build(),
			},
			reason:      metrics.InvalidInstanceCount,
			expectedInc: 1,
		},
		{
			name: "Backend response invalid preference score",
			mockCapacityGuidance: map[string]*api.InstanceAvailability{
				configKeyStandard: api.NewTestInstanceAvailabilityBuilder("scope-1", configKeyStandard).
					WithZonalInstanceCount(map[string]int{"us-west1-a": 10, "us-west1-b": 10, "us-west1-c": 10}).
					WithZonalGcePreferenceScore(map[string]float64{"us-west1-a": 1.5}).
					Build(),
			},
			reason:      metrics.InvalidPreferenceScore,
			expectedInc: 1,
		},
		{
			name: "Backend response NaN preference score",
			mockCapacityGuidance: map[string]*api.InstanceAvailability{
				configKeyStandard: api.NewTestInstanceAvailabilityBuilder("scope-1", configKeyStandard).
					WithZonalInstanceCount(map[string]int{"us-west1-a": 10, "us-west1-b": 10, "us-west1-c": 10}).
					WithZonalGcePreferenceScore(map[string]float64{"us-west1-a": math.NaN()}).
					Build(),
			},
			reason:      metrics.InvalidPreferenceScore,
			expectedInc: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())

				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)

				mockProvider.On("FetchCapacityGuidance").Return(tc.mockCapacityGuidance, nil)

				initialVal, err := metrics.GetFlexAdvisorResponseErrorsCountForTest(tc.reason)
				assert.NoError(t, err)

				// AwaitInstanceAvailabilityWithTimeout will block until the first fetch (which registers the scope) completes
				_, _ = fa.AwaitAvailabilitySnapshotWithTimeout("scope-1", configKeyStandard, firstFetchTimeout)

				val, err := metrics.GetFlexAdvisorResponseErrorsCountForTest(tc.reason)
				assert.NoError(t, err)
				assert.Equal(t, initialVal+float64(tc.expectedInc), val)
			})
		})
	}
}

func TestFlexibilityScope_LastSuccessfulRefreshAt(t *testing.T) {
	now := time.Now()
	later := now.Add(time.Minute)
	testCases := []struct {
		name        string
		initialTime time.Time
		refreshedAt time.Time
		err         error
		wantTime    time.Time
	}{
		{
			name:        "successful refresh - updates lastSuccessfulRefreshAt",
			initialTime: time.Time{},
			refreshedAt: now,
			err:         nil,
			wantTime:    now,
		},
		{
			name:        "failed refresh - doesn't update lastSuccessfulRefreshAt",
			initialTime: now,
			refreshedAt: later,
			err:         fmt.Errorf("refresh error"),
			wantTime:    now,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			scope := newFlexibilityScope(nil, "scope-1", nil, func() {})
			scope.lastSuccessfulRefreshAt = tc.initialTime

			scope.finishRefresh(nil, &inFlightProvisions{}, nil, nil, tc.refreshedAt, tc.err)
			assert.Equal(t, tc.wantTime, scope.getFetchStats().lastSuccessfulRefreshAt)
		})
	}
}

func TestRefreshScope_ComputeClassNoLongerOwned(t *testing.T) {
	const scopeKey = "scope-1"
	computeClassOwnedBy := func(autoscalerName string) crd.CRD {
		return ccc.NewCccCrd(&v1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:        scopeKey,
				Annotations: map[string]string{options.AutoscalerNameAnnotation: autoscalerName},
			},
			Spec: v1.ComputeClassSpec{
				Priorities: []v1.Priority{{MachineType: ptr.To("e2-standard-2"), Spot: ptr.To(true)}},
			},
		}, "", false, crd.TestDefaultDataProvider(), nil)
	}

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		allComputeClasses := lister.NewMockCrdLister([]crd.CRD{computeClassOwnedBy(options.StandardAutoscalerName)})
		standardCALister := lister.NewFilteredCccLister(allComputeClasses, []string{options.StandardAutoscalerName})
		cloudProvider := newMockInstanceConfigCloudProvider([]string{"us-central1-a"}, nil, machinetypes.E2, true, nil)
		optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, adaptivePollingTestManager(false, nil))
		generator := NewInstanceConfigGenerator(ctx, standardCALister, cloudProvider, optionsTracker)
		gceFlexAdvisor := &mockAdviceProvider{}
		gceFlexAdvisor.On("FetchCapacityGuidance").Return(map[string]*api.InstanceAvailability{}, nil).Once()
		fa, err := NewFlexAdvisor(ctx, gceFlexAdvisor, standardCALister, cloudProvider, optionsTracker, nil, nil, withInstanceConfigGenerator(generator))
		require.NoError(t, err)

		// The standard CA owns the ComputeClass: the first refresh calls GCE
		// Flex Advisor.
		require.NoError(t, fa.RegisterFlexibilityScope(scopeKey))
		synctest.Wait()
		scope, found, _ := fa.getScope(scopeKey)
		require.True(t, found)
		require.NoError(t, scope.getFetchStats().lastFetchError)

		// Ownership moves to the solver CA while the scope is still active.
		allComputeClasses.SetCrds([]crd.CRD{computeClassOwnedBy(options.SolverAutoscalerName)})
		time.Sleep(DefaultFastRefreshInterval + time.Second)
		synctest.Wait()

		// The next refresh fails without crashing and without calling GCE Flex
		// Advisor again.
		assert.ErrorContains(t, scope.getFetchStats().lastFetchError, "not calling GCE Flex Advisor")
		gceFlexAdvisor.AssertExpectations(t)
	})
}
