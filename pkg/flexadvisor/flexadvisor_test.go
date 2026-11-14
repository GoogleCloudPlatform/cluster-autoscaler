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
	"errors"
	"fmt"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/api"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podsharding"
	"k8s.io/utils/ptr"
)

// withInstanceConfigGenerator is an Option to set a custom instance config generator, typically for testing.
func withInstanceConfigGenerator(instanceConfigGenerator *instanceConfigGenerator) flexAdvisorConstructorOption {
	return func(f *flexAdvisor) {
		f.instanceConfigGenerator = instanceConfigGenerator
	}
}

type flexAdvisorCacheMetricLabels struct {
	result             metrics.FACacheQueryResult
	cccState           metrics.CccState
	isScaleUpAnyway    *bool
	keyGenerationState metrics.KeyGenerationState
}

type mockFlexAdvisorMetrics struct {
	calledWith []flexAdvisorCacheMetricLabels
}

func (m *mockFlexAdvisorMetrics) IncrementFlexAdvisorCacheQueryCount(result metrics.FACacheQueryResult, cccState metrics.CccState, isScaleUpAnyway *bool, keyGenerationState metrics.KeyGenerationState) {
	m.calledWith = append(m.calledWith, flexAdvisorCacheMetricLabels{
		result:             result,
		cccState:           cccState,
		isScaleUpAnyway:    isScaleUpAnyway,
		keyGenerationState: keyGenerationState,
	})
}

type mockAdviceProvider struct {
	mock.Mock
}

func (m *mockAdviceProvider) FetchCapacityGuidance(ctx context.Context, flexibilityScopeKey string, instanceConfigs map[string]*api.InstanceConfig) (availability map[string]*api.InstanceAvailability, err error) {
	args := m.Called()
	if args.Get(0) != nil {
		if fn, ok := args.Get(0).(func() map[string]*api.InstanceAvailability); ok {
			availability = fn()
		} else {
			availability = args.Get(0).(map[string]*api.InstanceAvailability)
		}
	}
	if args.Get(1) != nil {
		err = args.Get(1).(error)
	}
	return
}

func (m *mockAdviceProvider) SendCapacityDecision(ctx context.Context, decision api.ProvisioningDecisionNotification) (err error) {
	args := m.Called(decision)
	if args.Get(0) != nil {
		err = args.Get(0).(error)
	}
	return
}

// addScopeDataRaceBackgroundJob adds background job that constantly overwrites critical fields on the scope
func addScopeDataRaceBackgroundJob(f *flexAdvisor, flexibilityScopeKey string) {
	// iterates over all fields of map type on the object and overwrites all it's keys
	overwriteAllMapKeys := func(scope *flexibilityScope) {
		val := reflect.ValueOf(scope).Elem()
		for i := 0; i < val.NumField(); i++ {
			field := val.Field(i)
			ptr := unsafe.Pointer(field.UnsafeAddr())
			setableField := reflect.NewAt(field.Type(), ptr).Elem()
			if setableField.Kind() == reflect.Map {
				if !setableField.IsNil() {
					for _, key := range setableField.MapKeys() {
						setableField.SetMapIndex(key, setableField.MapIndex(key))
					}
				}
			}
		}
	}
	// iterates over all object fields and overwrites them
	overwriteAllObjectFields := func(scope *flexibilityScope) {
		val := reflect.ValueOf(scope).Elem()
		for i := 0; i < val.NumField(); i++ {
			field := val.Field(i)
			fieldName := val.Type().Field(i).Name
			fieldType := field.Type().String()
			// don't overwrite mutexes, atomics, channels, or other fields considered const
			if fieldType == "sync.Mutex" || fieldType == "sync.RWMutex" || fieldType == "sync.WaitGroup" || fieldType == "atomic.Bool" || fieldName == "pollingSpeed" || fieldName == "flexibilityScopeKey" || fieldName == "provider" || fieldName == "cancelFunc" || fieldName == "pollingSpeedCh" {
				continue
			}
			ptr := unsafe.Pointer(field.UnsafeAddr())
			setableField := reflect.NewAt(field.Type(), ptr).Elem()
			setableField.Set(setableField)
		}
	}
	go func() {
		for {
			select {
			case <-f.context.Done():
				return
			case <-time.After(10 * time.Millisecond):
				scope, _, _ := f.getScope(flexibilityScopeKey)
				if scope == nil {
					continue
				}
				scope.mutex.Lock()
				overwriteAllMapKeys(scope)
				scope.mutex.Unlock()
			}
		}
	}()
	go func() {
		for {
			select {
			case <-f.context.Done():
				return
			case <-time.After(10 * time.Millisecond):
				scope, _, _ := f.getScope(flexibilityScopeKey)
				if scope == nil {
					continue
				}
				scope.mutex.Lock()
				overwriteAllObjectFields(scope)
				scope.mutex.Unlock()
			}
		}
	}()
}

func TestFlexAdvisor_GetAvailabilitySnapshot(t *testing.T) {
	wantedAvailability := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").Build()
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
		name               string
		initialSetup       func(f *flexAdvisor, p *mockAdviceProvider)
		scopeKeyToCheck    string
		instanceKeyToCheck string
		want               *instanceavailability.Snapshot
	}{
		{
			name: "Scope not found, creates new scope",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Return(nil, nil)
			},
			scopeKeyToCheck:    "non-existent-scope",
			instanceKeyToCheck: "any-key",
			want:               nil,
		},
		{
			name: "Scope found but instance config key not found",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Return(nil, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "non-existent-key",
			want:               nil,
		},
		{
			name: "Scope and instance config found successfully",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				wantedAvailability.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": wantedAvailability,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "InstanceConfig-key-1",
			want:               wantedAvailability.NewSnapshot(),
		},
		{
			name: "Scope is stale, returns nil",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				wantedAvailability.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": wantedAvailability,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				scope, ok, _ := f.getScope("scope-1")
				assert.True(t, ok)

				// Simulate old refresh date
				scope.mutex.Lock()
				scope.lastSuccessfulRefreshAt = f.clock.Now().Add(-1 * time.Hour)
				scope.mutex.Unlock()
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "InstanceConfig-key-1",
			want:               nil,
		},
		{
			name: "data race test",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {

				addScopeDataRaceBackgroundJob(f, "scope-1")

				wantedAvailability.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": wantedAvailability,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))

				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)
				snapShot, err = f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "non-existent-key", firstFetchTimeout)
				assert.Nil(t, snapShot)
				assert.Error(t, err)
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "InstanceConfig-key-1",
			want:               wantedAvailability.NewSnapshot(),
		},
		{
			name: "Recommendations enforcement paused for scope - returns nil",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				wantedAvailability.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": wantedAvailability,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				f.bypassTracker.PauseRecommendationsEnforcement("scope-1")
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "InstanceConfig-key-1",
			want:               nil,
		},
		{
			name: "Recommendations enforcement paused for different scope - returns snapshot",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				wantedAvailability.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": wantedAvailability,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)

				f.bypassTracker.PauseRecommendationsEnforcement("scope-2")
			},
			scopeKeyToCheck:    "scope-1",
			instanceKeyToCheck: "InstanceConfig-key-1",
			want:               wantedAvailability.NewSnapshot(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, []*gke.GkeMig{}, machinetypes.E2, true, nil)
				experimentsManager := experiments.NewMockManager()
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experimentsManager)
				bypassTracker := NewRecommendationsBypassTracker(experimentsManager)
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, bypassTracker)
				assert.NoError(t, err)
				tc.initialSetup(fa, mockProvider)

				result, err := fa.GetAvailabilitySnapshot(tc.scopeKeyToCheck, tc.instanceKeyToCheck)

				if tc.want == nil {
					assert.Error(t, err)
					assert.Nil(t, result, "Wanted fa return nil result")
				} else {
					assert.NoError(t, err)
					result.SetProvider(nil)
					assert.NotNil(t, result, "Wanted fa return non-nil result")
					assert.Equal(t, *tc.want, *result, "The returned value did not match the wanted value")
				}
			})
		})
	}
}

func TestFlexAdvisor_RegisterFlexibilityScope(t *testing.T) {
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "new-scope",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	crd2 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "existing-scope",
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
		name         string
		scopeKey     string
		initialSetup func(f *flexAdvisor, p *mockAdviceProvider)
	}{
		{
			name:     "register for a non existent scope",
			scopeKey: "new-scope",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": api.NewTestInstanceAvailabilityBuilder("new-scope", "InstanceConfig-key-1").Build(),
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
			},
		},
		{
			name:     "register for an existing scope",
			scopeKey: "existing-scope",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": api.NewTestInstanceAvailabilityBuilder("existing-scope", "InstanceConfig-key-1").Build(),
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("existing-scope"))
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("existing-scope", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)
			},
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
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1, crd2}), instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)
				tc.initialSetup(fa, mockProvider)
				assert.NoError(t, fa.RegisterFlexibilityScope(tc.scopeKey))

				result, err := fa.AwaitAvailabilitySnapshotWithTimeout(tc.scopeKey, "InstanceConfig-key-1", firstFetchTimeout)
				assert.NoError(t, err)
				assert.NotNil(t, result)
			})
		})
	}
}

func TestFlexAdvisor_RegisterFlexibilityScopeLimits(t *testing.T) {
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
		name                 string
		experiments          map[string]string
		wantRegisteredScopes int
	}{
		{
			name:                 "limit reached",
			experiments:          map[string]string{experiments.FlexAdvisorMaxActiveScopes: "1"},
			wantRegisteredScopes: 1,
		},
		{
			name:                 "negative value defaults to 50",
			experiments:          map[string]string{experiments.FlexAdvisorMaxActiveScopes: "-1"},
			wantRegisteredScopes: 50,
		},
		{
			name:                 "0 defaults to 50",
			experiments:          map[string]string{experiments.FlexAdvisorMaxActiveScopes: "0"},
			wantRegisteredScopes: 50,
		},
		{
			name:                 "100 uses 100",
			experiments:          map[string]string{experiments.FlexAdvisorMaxActiveScopes: "100"},
			wantRegisteredScopes: 100,
		},
		{
			name:                 "no experiment",
			experiments:          nil,
			wantRegisteredScopes: 50,
		},
		{
			name:                 "invalid experiment value",
			experiments:          map[string]string{experiments.FlexAdvisorMaxActiveScopes: "invalid-value"},
			wantRegisteredScopes: 50,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				var optionsManager experiments.Manager
				if tc.experiments != nil {
					optionsManager = experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.experiments)
				} else {
					optionsManager = experiments.NewMockManager()
				}
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, optionsManager)
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)

				mockProvider.On("FetchCapacityGuidance").Return(nil, nil)

				for i := 0; i < tc.wantRegisteredScopes; i++ {
					err := fa.RegisterFlexibilityScope(fmt.Sprintf("existing-scope-%d", i))
					assert.NoError(t, err, fmt.Sprintf("%d should succeed", i))
				}

				firstErr := fa.RegisterFlexibilityScope(fmt.Sprintf("existing-scope-%d", tc.wantRegisteredScopes))
				assert.Error(t, firstErr)
				assert.Contains(t, firstErr.Error(), "active scope limit of")
			})
		})
	}
}

func TestFlexAdvisor_AwaitInstanceAvailability(t *testing.T) {
	instanceConfig1 := api.NewTestInstanceAvailabilityBuilder("", "InstanceConfig-key-1").Build()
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
		name            string
		scopeKey        string
		instanceKey     string
		initialSetup    func(f *flexAdvisor, p *mockAdviceProvider)
		enabledFeatures map[string]string
		want            *instanceavailability.Snapshot
		wantErr         error
		wantErrContains string
	}{
		{
			name:        "Successful fetch returns correct value",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
			},
			want:    instanceConfig1.NewSnapshot(),
			wantErr: nil,
		},
		{
			name:        "Return the value from cache. No new fetches",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.NoError(t, err)
			},
			want:    instanceConfig1.NewSnapshot(),
			wantErr: nil,
		},
		{
			name:        "Fetch fails and returns an error",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Return(nil, fmt.Errorf("api call failed")).Once()
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:                  InstanceConfigUnavailableReasonFetchError,
				flexibilityScopeKey:     "scope-1",
				lastSuccessfulRefreshAt: time.Time{},
				lastFetchError:          fmt.Errorf("api call failed"),
			},
			wantErrContains: fmt.Sprintf("last refresh resulted in error, not using availability data, flexibilityScopeKey=scope-1, reason=%v, lastSuccessfulRefreshAt=%v, lastRefreshErr=api call failed", InstanceConfigUnavailableReasonFetchError, time.Time{}),
		},
		{
			name:        "Successful fetch but instance key not found",
			scopeKey:    "scope-1",
			instanceKey: "non-existent-key",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").Build(),
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:              InstanceConfigUnavailableReasonInstanceConfigNotPresentInGceResponse,
				flexibilityScopeKey: "scope-1",
				instanceConfigKey:   "non-existent-key",
			},
			wantErrContains: "instanceConfigKey=non-existent-key not present in scope data, flexibilityScopeKey=scope-1",
		},
		{
			name:        "doesn't timeout after 10 seconds",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Run(func(args mock.Arguments) {
					time.Sleep(10 * time.Second)
				}).Return(mockApiResponse, nil).Once()
			},
			want:    instanceConfig1.NewSnapshot(),
			wantErr: nil,
		},
		{
			name:        "times out after 15 seconds",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Run(func(args mock.Arguments) {
					// block execution until end of test
					<-f.context.Done()
				}).Return(nil, fmt.Errorf("GCE timeout")).Once()
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:                  InstanceConfigUnavailableReasonTimeout,
				flexibilityScopeKey:     "scope-1",
				lastSuccessfulRefreshAt: time.Time{},
			},
			wantErrContains: fmt.Sprintf("timeout when waiting for first fetch, no data available, flexibilityScopeKey=scope-1, reason=%v, lastSuccessfulRefreshAt=%v, lastRefreshErr=<nil>", InstanceConfigUnavailableReasonTimeout, time.Time{}),
		},
		{
			name:        "times out after 5 seconds via experiment",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Run(func(args mock.Arguments) {
					select {
					case <-time.After(6 * time.Second):
						panic("waited for longer than 5 seconds, timeout experiment did not work")
					case <-f.context.Done():
					}
				}).Return(nil, fmt.Errorf("GCE timeout")).Once()
			},
			enabledFeatures: map[string]string{
				experiments.FlexAdvisorAwaitInstanceAvailabilityTimeoutSecondsFlag: "5",
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:                  InstanceConfigUnavailableReasonTimeout,
				flexibilityScopeKey:     "scope-1",
				lastSuccessfulRefreshAt: time.Time{},
			},
			wantErrContains: fmt.Sprintf("timeout when waiting for first fetch, no data available, flexibilityScopeKey=scope-1, reason=%v, lastSuccessfulRefreshAt=%v, lastRefreshErr=<nil>", InstanceConfigUnavailableReasonTimeout, time.Time{}),
		},
		{
			name:        "invalid experiment timeout value falls back to 15 seconds",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Run(func(args mock.Arguments) {
					<-f.context.Done()
				}).Return(nil, fmt.Errorf("GCE timeout")).Once()
			},
			enabledFeatures: map[string]string{
				experiments.FlexAdvisorAwaitInstanceAvailabilityTimeoutSecondsFlag: "invalid-value",
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:                  InstanceConfigUnavailableReasonTimeout,
				flexibilityScopeKey:     "scope-1",
				lastSuccessfulRefreshAt: time.Time{},
			},
			wantErrContains: fmt.Sprintf("timeout when waiting for first fetch, no data available, flexibilityScopeKey=scope-1, reason=%v, lastSuccessfulRefreshAt=%v, lastRefreshErr=<nil>", InstanceConfigUnavailableReasonTimeout, time.Time{}),
		},
		{
			name:        "negative experiment timeout value falls back to 15 seconds",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Run(func(args mock.Arguments) {
					<-f.context.Done()
				}).Return(nil, fmt.Errorf("GCE timeout")).Once()
			},
			enabledFeatures: map[string]string{
				experiments.FlexAdvisorAwaitInstanceAvailabilityTimeoutSecondsFlag: "-10",
			},
			want: nil,
			wantErr: InstanceConfigUnavailableError{
				reason:                  InstanceConfigUnavailableReasonTimeout,
				flexibilityScopeKey:     "scope-1",
				lastSuccessfulRefreshAt: time.Time{},
			},
			wantErrContains: fmt.Sprintf("timeout when waiting for first fetch, no data available, flexibilityScopeKey=scope-1, reason=%v, lastSuccessfulRefreshAt=%v, lastRefreshErr=<nil>", InstanceConfigUnavailableReasonTimeout, time.Time{}),
		},
		{
			name:        "Scope is stale, returns error",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.NoError(t, err)

				scope, ok, _ := f.getScope("scope-1")
				assert.True(t, ok)
				scope.mutex.Lock()
				scope.lastSuccessfulRefreshAt = f.clock.Now().Add(-1 * time.Hour)
				scope.mutex.Unlock()
			},
			want:            nil,
			wantErrContains: fmt.Sprintf("scope is stale, not using availability data, flexibilityScopeKey=scope-1, reason=%v", InstanceConfigUnavailableReasonStale),
		},
		{
			name:        "Scope is stale with last refresh error, returns FetchError",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.NoError(t, err)

				scope, ok, _ := f.getScope("scope-1")
				assert.True(t, ok)
				scope.mutex.Lock()
				scope.lastSuccessfulRefreshAt = f.clock.Now().Add(-1 * time.Hour)
				scope.lastErr = fmt.Errorf("subsequent refresh failed")
				scope.mutex.Unlock()
			},
			want:            nil,
			wantErrContains: fmt.Sprintf("last refresh resulted in error, not using availability data, flexibilityScopeKey=scope-1, reason=%v", InstanceConfigUnavailableReasonFetchError),
		},
		{
			name:        "data race test",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {

				addScopeDataRaceBackgroundJob(f, "scope-1")

				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.NoError(t, err)
			},
			want:    instanceConfig1.NewSnapshot(),
			wantErr: nil,
		},
		{
			name:        "Recommendations enforcement paused for scope - returns error immediately without fetching",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				f.bypassTracker.PauseRecommendationsEnforcement("scope-1")
			},
			want:    nil,
			wantErr: fmt.Errorf("recommendations enforcement is paused for flexibilityScopeKey=scope-1"),
		},
		{
			name:        "Recommendations enforcement paused for different scope - returns snapshot",
			scopeKey:    "scope-1",
			instanceKey: "InstanceConfig-key-1",
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				instanceConfig1.SetProvider(nil)
				mockApiResponse := map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": instanceConfig1,
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil).Once()
				f.bypassTracker.PauseRecommendationsEnforcement("scope-2")
			},
			want:    instanceConfig1.NewSnapshot(),
			wantErr: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				mockManager := experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.enabledFeatures)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, mockManager)
				bypassTracker := NewRecommendationsBypassTracker(mockManager)
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, bypassTracker)
				assert.NoError(t, err)
				tc.initialSetup(fa, mockProvider)

				result, err := fa.AwaitAvailabilitySnapshotWithTimeout(tc.scopeKey, tc.instanceKey, getBalancerAwaitTimeout(fa.optionsTracker.ExperimentsManager()))
				if tc.wantErr != nil || tc.wantErrContains != "" {
					assert.Nil(t, result)
					if tc.wantErr != nil {
						assert.Equal(t, tc.wantErr, err)
					}
					if tc.wantErrContains != "" {
						assert.ErrorContains(t, err, tc.wantErrContains)
					}
				} else {
					assert.NotNil(t, result)
					assert.NoError(t, err)
					result.SetProvider(nil)
					assert.Equal(t, *tc.want, *result)
				}
				mockProvider.AssertExpectations(t)
			})
		})
	}
}

func TestFlexAdvisor_RemoveExpiredFlexibilityScopes(t *testing.T) {
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "my-scope",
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
		name             string
		advanceDuration  time.Duration
		addDataRaceJob   bool
		wantScopePresent bool
	}{
		{
			name:             "Scope does not expire before timeout",
			advanceDuration:  4 * time.Minute,
			wantScopePresent: true,
		},
		{
			name:             "Scope expires after timeout",
			advanceDuration:  11 * time.Minute, // More than the 10-minute lifetime
			wantScopePresent: false,
		},
		{
			name:             "data race test",
			advanceDuration:  11 * time.Minute, // More than the 10-minute lifetime
			addDataRaceJob:   true,
			wantScopePresent: false,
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

				if tc.addDataRaceJob {
					addScopeDataRaceBackgroundJob(fa, "my-scope")
				}

				mockProvider.On("FetchCapacityGuidance").Return(func() map[string]*api.InstanceAvailability {
					return map[string]*api.InstanceAvailability{"instance-1": api.NewTestInstanceAvailabilityBuilder("", "instance-1").Build()}
				}, nil)

				// 1. Make the initial call to populate the cache and trigger the first API call.
				_, err = fa.AwaitAvailabilitySnapshotWithTimeout("my-scope", "instance-1", firstFetchTimeout)
				assert.NoError(t, err)

				// 2. Wait for step 1 to finish before incrementing the clock.
				synctest.Wait()

				// 3. Instantly advance the mock clock by the duration specified in the test case.
				time.Sleep(tc.advanceDuration)

				// 4. We have to wait until FlexAdvisor reacts to step 3.
				synctest.Wait()

				// 5. Check if scope is present.
				_, scopePresent, _ := fa.getScope("my-scope")
				assert.Equal(t, tc.wantScopePresent, scopePresent)

				mockProvider.AssertCalled(t, "FetchCapacityGuidance")
				mockProvider.AssertExpectations(t)
			})
		})
	}
}

func TestFlexAdvisor_MarkUsed(t *testing.T) {
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "flex-scope-1",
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
		name                      string
		flexibilityScopeKey       string
		instanceConfigKey         string
		zonalInstancesToProvision map[string]int
		initialSetup              func(*flexAdvisor, *mockAdviceProvider)
		wantInstances             map[string]int
		wantErr                   error
	}{
		{
			name:                      "flexibility scope not found returns error",
			flexibilityScopeKey:       "non-existent-scope",
			instanceConfigKey:         "config-key-1",
			zonalInstancesToProvision: map[string]int{"us-central1-a": 1},
			initialSetup:              func(advisor *flexAdvisor, provider *mockAdviceProvider) {},
			wantErr:                   fmt.Errorf("flexibility scope not found for key: non-existent-scope"),
		},
		{
			name:                      "instance configuration not found returns error",
			flexibilityScopeKey:       "flex-scope-1",
			instanceConfigKey:         "non-existent-config",
			zonalInstancesToProvision: map[string]int{"us-central1-a": 1},
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				p.On("FetchCapacityGuidance").Return(nil, nil)
				assert.NoError(t, f.RegisterFlexibilityScope("flex-scope-1"))
			},
			wantErr: fmt.Errorf("availability data not found for flexibilityScopeKey=flex-scope-1, instanceConfigKey=non-existent-config"),
		},
		{
			name:                      "successfully calls InstanceAvailability.MarkUsed",
			flexibilityScopeKey:       "flex-scope-1",
			instanceConfigKey:         "config-key-1",
			zonalInstancesToProvision: map[string]int{"us-central1-a": 5, "us-central1-b": 3},
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {
				mockApiResponse := map[string]*api.InstanceAvailability{
					"config-key-1": api.NewTestInstanceAvailabilityBuilder("flex-scope-1", "config-key-1").WithZonalInstanceCount(map[string]int{"us-central1-a": 100, "us-central1-b": 50}).Build(),
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				p.On("SendCapacityDecision", mock.AnythingOfType("ProvisioningDecisionNotification")).Return(nil)
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("flex-scope-1", "config-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)
			},
			wantInstances: map[string]int{"us-central1-a": 95, "us-central1-b": 47},
			wantErr:       nil,
		},
		{
			name:                      "data race test",
			flexibilityScopeKey:       "flex-scope-1",
			instanceConfigKey:         "config-key-1",
			zonalInstancesToProvision: map[string]int{"us-central1-a": 5, "us-central1-b": 3},
			initialSetup: func(f *flexAdvisor, p *mockAdviceProvider) {

				addScopeDataRaceBackgroundJob(f, "flex-scope-1")

				mockApiResponse := map[string]*api.InstanceAvailability{
					"config-key-1": api.NewTestInstanceAvailabilityBuilder("flex-scope-1", "config-key-1").WithZonalInstanceCount(map[string]int{"us-central1-a": 100, "us-central1-b": 50}).Build(),
				}
				p.On("FetchCapacityGuidance").Return(mockApiResponse, nil)
				p.On("SendCapacityDecision", mock.AnythingOfType("ProvisioningDecisionNotification")).Return(nil)
				snapShot, err := f.AwaitAvailabilitySnapshotWithTimeout("flex-scope-1", "config-key-1", firstFetchTimeout)
				assert.NotNil(t, snapShot)
				assert.Nil(t, err)
			},
			wantInstances: map[string]int{"us-central1-a": 95, "us-central1-b": 47},
			wantErr:       nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				provider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
				fa, err := NewFlexAdvisor(ctx, provider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)

				assert.NoError(t, err)
				tc.initialSetup(fa, provider)

				err = fa.MarkUsed(tc.flexibilityScopeKey, tc.instanceConfigKey, "", "", tc.zonalInstancesToProvision)
				if tc.wantErr != nil {
					assert.Equal(t, tc.wantErr, err)
				} else {
					got, getErr := fa.GetAvailabilitySnapshot(tc.flexibilityScopeKey, tc.instanceConfigKey)
					assert.NoError(t, getErr)
					for zone, wantCount := range tc.wantInstances {
						gotZone, _ := got.MaxAvailableInstances(zone)
						assert.Equal(t, wantCount, gotZone)
					}
				}
			})
		})
	}
}

func TestFlexAdvisor_IncrementFlexAdvisorCacheQueryCount(t *testing.T) {
	testCases := []struct {
		name                string
		metricType          metrics.FACacheQueryResult
		flexibilityScopeKey string
		instanceConfigKey   string
		cappedKeysMap       map[string]bool
		initialSetup        func(fa *flexAdvisor)
		wantLabels          flexAdvisorCacheMetricLabels
	}{
		{
			name:                "non existent flexibilityScopeKey - issues metric without additional parameters",
			metricType:          metrics.FACacheMissNoInstanceConfigKey,
			flexibilityScopeKey: "non-existent-scope",
			initialSetup:        func(fa *flexAdvisor) {},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				isScaleUpAnyway:    nil,
				keyGenerationState: "",
			},
		},
		{
			name:          "flexibilityScopeKey exists, key was not generated",
			metricType:    metrics.FACacheMissNoInstanceConfigKey,
			cappedKeysMap: map[string]bool{},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				isScaleUpAnyway:    ptr.To(false),
				keyGenerationState: metrics.KeyGenerationStateNotGenerated,
			},
		},
		{
			name:          "flexibilityScopeKey exists, key was generated, not capped",
			metricType:    metrics.FACacheMissNoInstanceConfigKey,
			cappedKeysMap: map[string]bool{"key-1": false},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				isScaleUpAnyway:    ptr.To(false),
				keyGenerationState: metrics.KeyGenerationStateGeneratedAndSent,
			},
		},
		{
			name:          "flexibilityScopeKey exists, key was generated and capped",
			metricType:    metrics.FACacheMissNoInstanceConfigKey,
			cappedKeysMap: map[string]bool{"key-1": true},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				isScaleUpAnyway:    ptr.To(false),
				keyGenerationState: metrics.KeyGenerationStateGeneratedButCapped,
			},
		},
		{
			name:                "CCC is scaleUpAnyway",
			metricType:          metrics.FACacheMissNoInstanceConfigKey,
			flexibilityScopeKey: "ccc-scale-up-anyway",
			cappedKeysMap:       map[string]bool{},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				isScaleUpAnyway:    ptr.To(true),
				keyGenerationState: metrics.KeyGenerationStateNotGenerated,
			},
		},
		{
			name:          "FACacheHit includes additional parameters",
			metricType:    metrics.FACacheHit,
			cappedKeysMap: map[string]bool{"key-1": false},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheHit,
				isScaleUpAnyway:    nil,
				keyGenerationState: "",
			},
		},
		{
			name:                "PredefinedComputeClass",
			metricType:          metrics.FACacheMissNoInstanceConfigKey,
			flexibilityScopeKey: "Scale-Out",
			cappedKeysMap:       map[string]bool{},
			wantLabels: flexAdvisorCacheMetricLabels{
				result:             metrics.FACacheMissNoInstanceConfigKey,
				cccState:           metrics.CccStateEmpty,
				isScaleUpAnyway:    ptr.To(false),
				keyGenerationState: metrics.KeyGenerationStateNotGenerated,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := &mockAdviceProvider{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			crdLister := lister.NewMockCrdLister([]crd.CRD{
				crd.NewTestCrd(crd.WithName("scope-1")),
				crd.NewTestCrd(crd.WithScaleUpAnyway(), crd.WithName("ccc-scale-up-anyway")),
			})
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			fa, err := NewFlexAdvisor(ctx, mockProvider, crdLister, newMockInstanceConfigCloudProvider(nil, nil, machinetypes.E2, true, nil), optionsTracker, nil, nil)
			assert.NoError(t, err)

			addScopeDataRaceBackgroundJob(fa, "scope-1")
			addScopeDataRaceBackgroundJob(fa, "ccc-scale-up-anyway")
			addScopeDataRaceBackgroundJob(fa, "Scale-Out")

			assert.NoError(t, fa.RegisterFlexibilityScope("scope-1"))
			assert.NoError(t, fa.RegisterFlexibilityScope("ccc-scale-up-anyway"))
			assert.NoError(t, fa.RegisterFlexibilityScope("Scale-Out"))

			mockMetrics := &mockFlexAdvisorMetrics{}
			fa.metrics = mockMetrics

			if tc.cappedKeysMap != nil {
				scope, ok, _ := fa.getScope("scope-1")
				assert.True(t, ok, "scope-1 not found")
				scope.mutex.Lock()
				scope.cappedKeysMap = tc.cappedKeysMap
				scope.mutex.Unlock()
			}

			flexibilityScopeKey := "scope-1"
			if tc.flexibilityScopeKey != "" {
				flexibilityScopeKey = tc.flexibilityScopeKey
			}
			instanceConfigKey := "key-1"
			if tc.instanceConfigKey != "" {
				instanceConfigKey = tc.instanceConfigKey
			}
			fa.IncrementFlexAdvisorCacheQueryCount(tc.metricType, flexibilityScopeKey, instanceConfigKey)

			assert.Equal(t, []flexAdvisorCacheMetricLabels{tc.wantLabels}, mockMetrics.calledWith)
		})
	}
}

func TestIsFlexAdvisorTPUEnabled(t *testing.T) {
	testCases := []struct {
		name      string
		boolFlags map[string]bool
		want      bool
	}{
		{
			name: "both disabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorTPUEnabledFlag:      false,
				experiments.FlexAdvisorTPUMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "only flag enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorTPUEnabledFlag:      true,
				experiments.FlexAdvisorTPUMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "only version enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorTPUEnabledFlag:      false,
				experiments.FlexAdvisorTPUMinCAVersionFlag: true,
			},
			want: false,
		},
		{
			name: "both enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorTPUEnabledFlag:      true,
				experiments.FlexAdvisorTPUMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			got := isFlexAdvisorTPUEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorZoneTypesEnabled(t *testing.T) {
	testCases := []struct {
		name      string
		boolFlags map[string]bool
		want      bool
	}{
		{
			name:      "no flags (defaults to true)",
			boolFlags: map[string]bool{},
			want:      true,
		},
		{
			name: "both disabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      false,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: false,
			},
			want: false,
		},

		{
			name: "only flag enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "only version enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      false,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			want: false,
		},
		{
			name: "both enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			got := isFlexAdvisorZoneTypesEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorMinCpuPlatformSupportEnabled(t *testing.T) {

	testCases := []struct {
		name      string
		boolFlags map[string]bool
		want      bool
	}{
		{
			name:      "no flags (defaults to true)",
			boolFlags: map[string]bool{},
			want:      true,
		},
		{
			name: "both disabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorMinCpuPlatformEnabledFlag:      false,
				experiments.FlexAdvisorMinCpuPlatformMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "only flag enabled (failsafe is true for version)",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorMinCpuPlatformEnabledFlag:      true,
				experiments.FlexAdvisorMinCpuPlatformMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "only version enabled (failsafe is true for flag)",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorMinCpuPlatformEnabledFlag:      false,
				experiments.FlexAdvisorMinCpuPlatformMinCAVersionFlag: true,
			},
			want: false,
		},
		{
			name: "both enabled",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorMinCpuPlatformEnabledFlag:      true,
				experiments.FlexAdvisorMinCpuPlatformMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			got := isFlexAdvisorMinCpuPlatformSupportEnabled(manager)

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorProcessingEnabled(t *testing.T) {
	testCases := []struct {
		name        string
		boolFlags   map[string]bool
		stringFlags map[string]string
		nilManager  bool
		want        bool
	}{
		{
			name:       "nil manager - defaults to true",
			nilManager: true,
			want:       true,
		},
		{
			name: "nothing set - returns true",
			want: true,
		},
		{
			name: "FlexAdvisor::EnableProcessing off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::ProcessingMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "both enabled - returns true",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag:      true,
				experiments.FlexAdvisorProcessingMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && (tc.boolFlags != nil || tc.stringFlags != nil) {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, tc.stringFlags)
			}
			got := IsFlexAdvisorProcessingEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorGeneratorMachineErrorsCacheEnabled(t *testing.T) {
	testCases := []struct {
		name        string
		boolFlags   map[string]bool
		stringFlags map[string]string
		nilManager  bool
		want        bool
	}{
		{
			name:       "nil manager - defaults to true",
			nilManager: true,
			want:       true,
		},
		{
			name: "nothing set - returns true",
			want: true,
		},
		{
			name: "GeneratorMachineErrorsCache enabled off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorGeneratorMachineErrorsCacheEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "GeneratorMachineErrorsCacheMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorGeneratorMachineErrorsCacheMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "both enabled - returns true",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorGeneratorMachineErrorsCacheEnabledFlag:      true,
				experiments.FlexAdvisorGeneratorMachineErrorsCacheMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && (tc.boolFlags != nil || tc.stringFlags != nil) {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, tc.stringFlags)
			}
			got := isFlexAdvisorGeneratorMachineErrorsCacheEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorDebugLogsEnabled(t *testing.T) {
	testCases := map[string]struct {
		boolFlags  map[string]bool
		nilManager bool
		want       bool
	}{
		"nil manager - defaults to false": {
			nilManager: true,
			want:       false,
		},
		"nothing set - defaults to false": {
			want: false,
		},
		"debug logs flag set to false - returns false": {
			boolFlags: map[string]bool{
				experiments.FlexAdvisorEnableDebugLogsFlag: false,
			},
			want: false,
		},
		"debug logs flag set to true - returns true": {
			boolFlags: map[string]bool{
				experiments.FlexAdvisorEnableDebugLogsFlag: true,
			},
			want: true,
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && tc.boolFlags != nil {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, nil)
			}
			got := isFlexAdvisorDebugLogsEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorPCCSupportEnabled(t *testing.T) {
	testCases := []struct {
		name        string
		boolFlags   map[string]bool
		stringFlags map[string]string
		nilManager  bool
		want        bool
	}{
		{
			name:       "nil manager - defaults to true",
			nilManager: true,
			want:       true,
		},
		{
			name: "nothing set - returns true",
			want: true,
		},
		{
			name: "PCCSupport enabled off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPCCSupportEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "PCCSupportMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPCCSupportMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "both enabled - returns true",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPCCSupportEnabledFlag:      true,
				experiments.FlexAdvisorPCCSupportMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && (tc.boolFlags != nil || tc.stringFlags != nil) {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, tc.stringFlags)
			}
			got := IsFlexAdvisorPCCSupportEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFlexAdvisor_IsStale(t *testing.T) {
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
		name        string
		stringFlags map[string]string
		refreshTime func(now time.Time) time.Time
		clockStep   time.Duration
		want        bool
	}{
		{
			name: "scope never successfully refreshed - not stale",
			want: false,
		},
		{
			name: "scope refreshed recently - not stale",
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 0,
			want:      false,
		},
		{
			name: "scope refreshed before threshold - not stale",
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 29 * time.Second,
			want:      false,
		},
		{
			name: "scope stale refreshed after the threshold - stale",
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 31 * time.Second,
			want:      true,
		},
		{
			name: "experiment threshold 15s, checked after 10s - not stale",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "15",
			},
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 10 * time.Second,
			want:      false,
		},
		{
			name: "experiment threshold 15s, checked after 16s - stale",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "15",
			},
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 16 * time.Second,
			want:      true,
		},
		{
			name: "experiment threshold 60s, checked after 45s - not stale",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "60",
			},
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 45 * time.Second,
			want:      false,
		},
		{
			name: "experiment threshold 60s, checked after 65s - stale",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "60",
			},
			refreshTime: func(now time.Time) time.Time {
				return now
			},
			clockStep: 65 * time.Second,
			want:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mockProvider := &mockAdviceProvider{}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, true, nil)
				manager := experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
				fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{crd1}), instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)

				scope := newFlexibilityScope(nil, "scope-1", manager, func() {})
				scope.firstFetchFinished.Store(true)
				if tc.refreshTime != nil {
					scope.lastSuccessfulRefreshAt = tc.refreshTime(time.Now())
				}
				fa.rwMutex.Lock()
				fa.scopes["scope-1"] = scope
				fa.rwMutex.Unlock()

				if tc.clockStep > 0 {
					time.Sleep(tc.clockStep)
				}

				_, err = fa.awaitFirstFetch("scope-1", "InstanceConfig-key-1", 0)
				var unavailableErr InstanceConfigUnavailableError
				got := errors.As(err, &unavailableErr) && unavailableErr.reason == InstanceConfigUnavailableReasonStale
				assert.Equal(t, tc.want, got)
			})
		})
	}
}

func TestIsFlexAdvisorReservationSpecificMigsProcessingEnabled(t *testing.T) {
	testCases := []struct {
		name        string
		boolFlags   map[string]bool
		stringFlags map[string]string
		nilManager  bool
		want        bool
	}{
		{
			name:       "nil manager - defaults to true",
			nilManager: true,
			want:       true,
		},
		{
			name: "nothing set - returns true",
			want: true,
		},
		{
			name: "FlexAdvisor::EnableReservationSpecificMigsProcessing off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorEnableReservationSpecificMigsProcessingFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::EnableReservationSpecificMigsProcessingMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorEnableReservationSpecificMigsProcessingMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "both enabled - returns true",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorEnableReservationSpecificMigsProcessingFlag:             true,
				experiments.FlexAdvisorEnableReservationSpecificMigsProcessingMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && (tc.boolFlags != nil || tc.stringFlags != nil) {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, tc.stringFlags)
			}
			got := isFlexAdvisorReservationSpecificMigsProcessingEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFlexAdvisor_PodFamilyScope_CccStateAndScaleUpAnyway(t *testing.T) {
	staleGeneralPurposeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:            rules.GeneralPurposePodFamily,
			ResourceVersion: "rv-1",
		},
		Spec: v1.ComputeClassSpec{
			WhenUnsatisfiable: "ScaleUpAnyway",
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	updatedGeneralPurposeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:            rules.GeneralPurposePodFamily,
			ResourceVersion: "rv-2",
		},
		Spec: v1.ComputeClassSpec{
			WhenUnsatisfiable: "ScaleUpAnyway",
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	testCases := []struct {
		name                string
		scopeKey            string
		autopilotEnabled    bool
		payPerPodEnabled    bool
		wantCccState        metrics.CccState
		wantIsScaleUpAnyway *bool
	}{
		{
			name:                "Autopilot with PayPerPodFleetEfficiency enabled treats autopilot-fake-ccc-general-purpose as synthetic podFamily scope",
			scopeKey:            ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			wantCccState:        metrics.CccStateEmpty,
			wantIsScaleUpAnyway: ptr.To(false),
		},
		{
			name:                "Autopilot with PayPerPodFleetEfficiency enabled uses custom general-purpose CRD from lister",
			scopeKey:            rules.GeneralPurposePodFamily,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			wantCccState:        metrics.CccStateStale,
			wantIsScaleUpAnyway: ptr.To(true),
		},
		{
			name:                "Standard cluster with PayPerPodFleetEfficiency enabled uses custom general-purpose CRD from lister",
			scopeKey:            rules.GeneralPurposePodFamily,
			autopilotEnabled:    false,
			payPerPodEnabled:    true,
			wantCccState:        metrics.CccStateStale,
			wantIsScaleUpAnyway: ptr.To(true),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockProvider := &mockAdviceProvider{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil, withAutopilotEnabled(tc.autopilotEnabled))
			boolFlags := map[string]bool{
				experiments.PayPerPodFleetEfficiencyEnabledFlag: true,
			}
			if tc.payPerPodEnabled {
				boolFlags[experiments.PayPerPodFleetEfficiencyMinCAVersionFlag] = true
			}
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, nil))
			fa, err := NewFlexAdvisor(ctx, mockProvider, lister.NewMockCrdLister([]crd.CRD{updatedGeneralPurposeCrd}), instanceConfigCloudProvider, optionsTracker, nil, nil)
			assert.NoError(t, err)

			scope := newFlexibilityScope(nil, tc.scopeKey, optionsTracker.ExperimentsManager(), func() {})
			scope.generatedUsing = staleGeneralPurposeCrd

			assert.Equal(t, tc.wantCccState, fa.cccState(scope))
			assert.Equal(t, tc.wantIsScaleUpAnyway, fa.isScaleUpAnyway(scope))
		})
	}
}

func TestGetRefreshIntervalForPollingSpeed(t *testing.T) {
	testCases := []struct {
		name        string
		nilManager  bool
		speed       pollingSpeed
		stringFlags map[string]string
		want        time.Duration
	}{
		{
			name:       "nil manager fast polling - returns default 10s",
			nilManager: true,
			speed:      pollingSpeedFast,
			want:       10 * time.Second,
		},
		{
			name:       "nil manager slow polling - returns default 10s",
			nilManager: true,
			speed:      pollingSpeedSlow,
			want:       10 * time.Second,
		},
		{
			name:        "no experiment fast polling - returns default 10s",
			speed:       pollingSpeedFast,
			stringFlags: nil,
			want:        10 * time.Second,
		},
		{
			name:        "no experiment slow polling - returns default 20s",
			speed:       pollingSpeedSlow,
			stringFlags: nil,
			want:        20 * time.Second,
		},
		{
			name:  "custom valid fast interval 5s - returns 5s",
			speed: pollingSpeedFast,
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "5",
			},
			want: 5 * time.Second,
		},
		{
			name:  "custom valid fast interval 20s - returns 20s",
			speed: pollingSpeedFast,
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "20",
			},
			want: 20 * time.Second,
		},
		{
			name:  "custom valid slow interval 45s - returns 45s",
			speed: pollingSpeedSlow,
			stringFlags: map[string]string{
				experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "45",
			},
			want: 45 * time.Second,
		},
		{
			name:  "invalid polling speed with custom fast interval 5s - evaluates ScopeRefreshIntervalSecondsFlag and returns 5s",
			speed: pollingSpeed(99),
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag:        "5",
				experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "45",
			},
			want: 5 * time.Second,
		},
		{
			name:  "zero fast interval value - falls back to default 10s",
			speed: pollingSpeedFast,
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "0",
			},
			want: 10 * time.Second,
		},
		{
			name:  "negative fast interval value - falls back to default 10s",
			speed: pollingSpeedFast,
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "-5",
			},
			want: 10 * time.Second,
		},
		{
			name:  "invalid unparseable fast interval value - falls back to default 10s",
			speed: pollingSpeedFast,
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "not-a-number",
			},
			want: 10 * time.Second,
		},
		{
			name:  "zero slow interval value - falls back to default 20s",
			speed: pollingSpeedSlow,
			stringFlags: map[string]string{
				experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "0",
			},
			want: 20 * time.Second,
		},
		{
			name:  "negative slow interval value - falls back to default 20s",
			speed: pollingSpeedSlow,
			stringFlags: map[string]string{
				experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "-5",
			},
			want: 20 * time.Second,
		},
		{
			name:  "slow interval with duration suffix 20s (non-integer) - falls back to default 20s",
			speed: pollingSpeedSlow,
			stringFlags: map[string]string{
				experiments.FlexAdvisorAdaptivePollingSlowIntervalSecondsFlag: "20s",
			},
			want: 20 * time.Second,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
			}
			got := getRefreshIntervalForPollingSpeed(manager, tc.speed)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFlexAdvisorScopeStalenessThreshold(t *testing.T) {
	testCases := []struct {
		name              string
		nilOptionsTracker bool
		nilManager        bool
		stringFlags       map[string]string
		want              time.Duration
	}{
		{
			name:              "nil optionsTracker returns default 30s",
			nilOptionsTracker: true,
			want:              30 * time.Second,
		},
		{
			name:       "nil experimentsManager returns default 30s",
			nilManager: true,
			want:       30 * time.Second,
		},
		{
			name:        "no experiment returns default 30s",
			stringFlags: nil,
			want:        30 * time.Second,
		},
		{
			name: "custom valid threshold 45s",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "45",
			},
			want: 45 * time.Second,
		},
		{
			name: "refresh interval increased to 20s adapts default staleness threshold to 60s (3*20s)",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "20",
			},
			want: 60 * time.Second,
		},
		{
			name: "explicit threshold smaller than or equal to refresh interval is respected",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag:    "20",
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "15",
			},
			want: 15 * time.Second,
		},
		{
			name: "zero value falls back to default 30s",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "0",
			},
			want: 30 * time.Second,
		},
		{
			name: "negative value falls back to default 30s",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "-10",
			},
			want: 30 * time.Second,
		},
		{
			name: "invalid value falls back to default 30s",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeStalenessThresholdSecondsFlag: "xyz",
			},
			want: 30 * time.Second,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var optionsTracker *optstracking.OptionsTracker
			if !tc.nilOptionsTracker {
				var manager experiments.Manager
				if !tc.nilManager {
					manager = experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
				}
				optionsTracker = optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			}
			fa := &flexAdvisor{
				optionsTracker: optionsTracker,
			}
			got := fa.getScopeStalenessThreshold()
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFlexAdvisorScopeTtl(t *testing.T) {
	testCases := []struct {
		name              string
		nilOptionsTracker bool
		nilManager        bool
		stringFlags       map[string]string
		want              time.Duration
	}{
		{
			name:              "nil optionsTracker returns default 10m",
			nilOptionsTracker: true,
			want:              10 * time.Minute,
		},
		{
			name:       "nil experimentsManager returns default 10m",
			nilManager: true,
			want:       10 * time.Minute,
		},
		{
			name:        "no experiment returns default 10m",
			stringFlags: nil,
			want:        10 * time.Minute,
		},
		{
			name: "custom valid interval 5m (300s)",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeKeepAliveSecondsFlag: "300",
			},
			want: 5 * time.Minute,
		},
		{
			name: "zero value falls back to default 10m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeKeepAliveSecondsFlag: "0",
			},
			want: 10 * time.Minute,
		},
		{
			name: "negative value falls back to default 10m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeKeepAliveSecondsFlag: "-60",
			},
			want: 10 * time.Minute,
		},
		{
			name: "invalid value falls back to default 10m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorScopeKeepAliveSecondsFlag: "invalid",
			},
			want: 10 * time.Minute,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var optionsTracker *optstracking.OptionsTracker
			if !tc.nilOptionsTracker {
				var manager experiments.Manager
				if !tc.nilManager {
					manager = experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
				}
				optionsTracker = optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			}
			fa := &flexAdvisor{
				optionsTracker: optionsTracker,
			}
			got := fa.activeScopeTtl()
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIsFlexAdvisorRecommendationsBypassEnabled(t *testing.T) {
	testCases := []struct {
		name        string
		boolFlags   map[string]bool
		stringFlags map[string]string
		nilManager  bool
		want        bool
	}{
		{
			name:       "nil manager - defaults to true",
			nilManager: true,
			want:       true,
		},
		{
			name: "nothing set - returns true",
			want: true,
		},
		{
			name: "FlexAdvisor::EnableProcessing off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::ProcessingMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::ScaleUpLimiterTracker off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorScaleUpLimiterTrackerEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::ScaleUpLimiterTrackerMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorScaleUpLimiterTrackerMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::RecommendationsBypassEnabled off - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorRecommendationsBypassEnabledFlag: false,
			},
			want: false,
		},
		{
			name: "FlexAdvisor::RecommendationsBypassMinCAVersion doesn't match - returns false",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorRecommendationsBypassMinCAVersionFlag: false,
			},
			want: false,
		},
		{
			name: "all flags enabled - returns true",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag:                 true,
				experiments.FlexAdvisorProcessingMinCAVersionFlag:            true,
				experiments.FlexAdvisorScaleUpLimiterTrackerEnabledFlag:      true,
				experiments.FlexAdvisorScaleUpLimiterTrackerMinCAVersionFlag: true,
				experiments.FlexAdvisorRecommendationsBypassEnabledFlag:      true,
				experiments.FlexAdvisorRecommendationsBypassMinCAVersionFlag: true,
			},
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager experiments.Manager
			if tc.nilManager && (tc.boolFlags != nil || tc.stringFlags != nil) {
				t.Fatalf("Invalid usage: nilManager cannot be set along with experiments")
			}
			if !tc.nilManager {
				manager = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, tc.stringFlags)
			}
			got := isFlexAdvisorRecommendationsBypassEnabled(manager)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFlexAdvisor_BumpScopeTtl_AndReadMethodsDoNotUpdateKeepAlive(t *testing.T) {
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
		name            string
		action          func(t *testing.T, f *flexAdvisor)
		wantScopeExists bool
		wantActiveFor   time.Duration
	}{
		{
			name: "GetInstanceAvailability on existing scope - keep-alive untouched",
			action: func(t *testing.T, f *flexAdvisor) {
				_, err := f.GetAvailabilitySnapshot("scope-1", "InstanceConfig-key-1")
				assert.NoError(t, err)
			},
			wantScopeExists: true,
			wantActiveFor:   7 * time.Minute,
		},
		{
			name: "AwaitInstanceAvailabilityWithTimeout on existing scope - keep-alive untouched",
			action: func(t *testing.T, f *flexAdvisor) {
				_, _ = f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
			},
			wantScopeExists: true,
			wantActiveFor:   7 * time.Minute,
		},
		{
			name: "BumpScopeTtl on existing scope - keep-alive extended back to 10m",
			action: func(t *testing.T, f *flexAdvisor) {
				assert.NoError(t, f.BumpScopeTtl("scope-1"))
			},
			wantScopeExists: true,
			wantActiveFor:   10 * time.Minute,
		},
		{
			name: "bumpScopeTtl with cooldownScopeTtl on existing scope - keep-alive set to 5m",
			action: func(t *testing.T, f *flexAdvisor) {
				assert.NotNil(t, f.bumpScopeTtl("scope-1", f.cooldownScopeTtl()))
			},
			wantScopeExists: true,
			wantActiveFor:   5 * time.Minute,
		},
		{
			name: "BumpScopeTtl on non-existent scope - returns error without registering scope",
			action: func(t *testing.T, f *flexAdvisor) {
				err := f.BumpScopeTtl("non-existent-scope")
				assert.EqualError(t, err, "flexibility scope not found for key: non-existent-scope")
				_, exists, _ := f.getScope("non-existent-scope")
				assert.False(t, exists)
			},
			wantScopeExists: true,
			wantActiveFor:   7 * time.Minute,
		},
		{
			name: "RegisterFlexibilityScope on existing scope - keep-alive extended back to 10m",
			action: func(t *testing.T, f *flexAdvisor) {
				assert.NoError(t, f.RegisterFlexibilityScope("scope-1"))
			},
			wantScopeExists: true,
			wantActiveFor:   10 * time.Minute,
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

				availability := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").Build()
				availability.SetProvider(nil)
				mockProvider.On("FetchCapacityGuidance").Return(map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": availability,
				}, nil)

				assert.NoError(t, fa.RegisterFlexibilityScope("scope-1"))
				synctest.Wait()

				// Advance 3 minutes into the 10-minute keep-alive window.
				time.Sleep(3 * time.Minute)
				synctest.Wait()

				tc.action(t, fa)

				fa.rwMutex.RLock()
				activeUntil, found := fa.scopesActiveUntil["scope-1"]
				now := fa.clock.Now()
				fa.rwMutex.RUnlock()

				assert.Equal(t, tc.wantScopeExists, found)
				assert.Equal(t, tc.wantActiveFor, activeUntil.Sub(now))
			})
		})
	}
}

func TestFlexAdvisor_UnifiedGetAndAwaitWithTimeout(t *testing.T) {
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "scope-1"},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	testCases := []struct {
		name           string
		fetchDelay     time.Duration
		fetchErr       error
		call           func(t *testing.T, f *flexAdvisor) (*instanceavailability.Snapshot, error)
		wantErrSubstr  string
		wantElapsed    time.Duration
		wantSnapshotOk bool
	}{
		{
			name:       "GetAvailabilitySnapshot on cold scope with fetch in flight - returns error immediately without blocking",
			fetchDelay: 2 * time.Second,
			call: func(t *testing.T, f *flexAdvisor) (*instanceavailability.Snapshot, error) {
				return f.GetAvailabilitySnapshot("scope-1", "InstanceConfig-key-1")
			},
			wantErrSubstr:  "timeout when waiting for first fetch",
			wantElapsed:    0,
			wantSnapshotOk: false,
		},
		{
			name:       "AwaitAvailabilitySnapshotWithTimeout with 15s timeout on cold scope with 2s fetch - blocks for 2s and returns snapshot",
			fetchDelay: 2 * time.Second,
			call: func(t *testing.T, f *flexAdvisor) (*instanceavailability.Snapshot, error) {
				return f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", firstFetchTimeout)
			},
			wantElapsed:    2 * time.Second,
			wantSnapshotOk: true,
		},
		{
			name:       "AwaitAvailabilitySnapshotWithTimeout with 0s timeout - returns error immediately without blocking",
			fetchDelay: 2 * time.Second,
			call: func(t *testing.T, f *flexAdvisor) (*instanceavailability.Snapshot, error) {
				return f.AwaitAvailabilitySnapshotWithTimeout("scope-1", "InstanceConfig-key-1", 0)
			},
			wantErrSubstr:  "timeout when waiting for first fetch",
			wantElapsed:    0,
			wantSnapshotOk: false,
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

				availability := api.NewTestInstanceAvailabilityBuilder("scope-1", "InstanceConfig-key-1").Build()
				availability.SetProvider(nil)
				mockProvider.On("FetchCapacityGuidance").Run(func(mock.Arguments) {
					select {
					case <-time.After(tc.fetchDelay):
					case <-ctx.Done():
					}
				}).Return(map[string]*api.InstanceAvailability{
					"InstanceConfig-key-1": availability,
				}, tc.fetchErr)

				assert.NoError(t, fa.RegisterFlexibilityScope("scope-1"))

				start := time.Now()
				snap, callErr := tc.call(t, fa)
				elapsed := time.Since(start)

				assert.Equal(t, tc.wantElapsed, elapsed)
				if tc.wantErrSubstr != "" {
					assert.ErrorContains(t, callErr, tc.wantErrSubstr)
					assert.Nil(t, snap)
				} else {
					assert.NoError(t, callErr)
					assert.Equal(t, tc.wantSnapshotOk, snap != nil)
				}
			})
		})
	}
}

func TestGetFlexAdvisorSchedulingMode(t *testing.T) {
	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
		want               SchedulingMode
	}{
		{
			name:               "nil manager - defaults to shard-based",
			experimentsManager: nil,
			want:               SchedulingModeShardBased,
		},
		{
			name:               "unset flag - defaults to shard-based",
			experimentsManager: experiments.NewMockManager(),
			want:               SchedulingModeShardBased,
		},
		{
			name: "explicit classic mode - returns classic",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: "classic",
			}),
			want: SchedulingModeClassic,
		},
		{
			name: "explicit late mode - returns late",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: "late",
			}),
			want: SchedulingModeLate,
		},
		{
			name: "explicit shard-based mode - returns shard-based",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: "shard-based",
			}),
			want: SchedulingModeShardBased,
		},
		{
			name: "invalid mode value - falls back to shard-based",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: "invalid-mode",
			}),
			want: SchedulingModeShardBased,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, GetFlexAdvisorSchedulingMode(tc.experimentsManager))
			assert.Equal(t, tc.want == SchedulingModeShardBased, IsFlexAdvisorShardBasedScheduling(tc.experimentsManager))
		})
	}
}

func TestIsFlexAdvisorShardBasedSchedulingPrefetchEnabled(t *testing.T) {
	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
		want               bool
	}{
		{
			name:               "nil manager - defaults to true",
			experimentsManager: nil,
			want:               true,
		},
		{
			name:               "unset flag - defaults to true",
			experimentsManager: experiments.NewMockManager(),
			want:               true,
		},
		{
			name: "flag explicitly enabled - returns true",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.FlexAdvisorShardBasedSchedulingPrefetchEnabledFlag: true,
			}, nil),
			want: true,
		},
		{
			name: "flag disabled - returns false",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.FlexAdvisorShardBasedSchedulingPrefetchEnabledFlag: false,
			}, nil),
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isFlexAdvisorShardBasedSchedulingPrefetchEnabled(tc.experimentsManager))
		})
	}
}

func TestFlexAdvisor_CooldownScopeTtl(t *testing.T) {
	testCases := []struct {
		name              string
		nilOptionsTracker bool
		nilManager        bool
		stringFlags       map[string]string
		want              time.Duration
	}{
		{
			name:              "nil optionsTracker - returns default 5m",
			nilOptionsTracker: true,
			want:              5 * time.Minute,
		},
		{
			name:       "nil experimentsManager - returns default 5m",
			nilManager: true,
			want:       5 * time.Minute,
		},
		{
			name:        "unset flag - returns default 5m",
			stringFlags: nil,
			want:        5 * time.Minute,
		},
		{
			name: "custom valid interval 120s - returns 2m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "120",
			},
			want: 120 * time.Second,
		},
		{
			name: "zero value - falls back to default 5m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "0",
			},
			want: 5 * time.Minute,
		},
		{
			name: "negative value - falls back to default 5m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "-30",
			},
			want: 5 * time.Minute,
		},
		{
			name: "invalid value - falls back to default 5m",
			stringFlags: map[string]string{
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "invalid",
			},
			want: 5 * time.Minute,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var optionsTracker *optstracking.OptionsTracker
			if !tc.nilOptionsTracker {
				var manager experiments.Manager
				if !tc.nilManager {
					manager = experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
				}
				optionsTracker = optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			}
			fa := &flexAdvisor{optionsTracker: optionsTracker}
			assert.Equal(t, tc.want, fa.cooldownScopeTtl())
		})
	}
}

func TestFlexAdvisor_ActivateAndDeactivateFastPolling(t *testing.T) {
	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
		sleepBeforeAction  time.Duration
		initialSpeed       *pollingSpeed
		action             func(fa *flexAdvisor)
		registerScope      bool
		reRegisterAfter    bool
		wantPollingSpeed   pollingSpeed
		wantTtl            time.Duration
	}{
		{
			name: "ActivateFastPolling in shard-based mode after cooldown - switches scope to pollingSpeedFast and restores 10m keep-alive",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			action: func(fa *flexAdvisor) {
				fa.DeactivateFastPolling(testScopeKey)
				fa.ActivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedFast,
			wantTtl:          DefaultKeepAliveInterval,
		},
		{
			name:               "ActivateFastPolling in default mode (shard-based) - switches scope to pollingSpeedFast and restores 10m keep-alive",
			experimentsManager: experiments.NewMockManager(),
			action: func(fa *flexAdvisor) {
				fa.DeactivateFastPolling(testScopeKey)
				fa.ActivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedFast,
			wantTtl:          DefaultKeepAliveInterval,
		},
		{
			name:               "DeactivateFastPolling in default mode (shard-based) - switches to pollingSpeedSlow and updates scope TTL to default 5m cooldown",
			experimentsManager: experiments.NewMockManager(),
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
				fa.DeactivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          defaultShardBasedSchedulingCooldown,
		},
		{
			name: "ActivateFastPolling in explicit late scheduling mode - no-op, keeps pollingSpeedFast and leaves TTL untouched",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeLate),
			}),
			sleepBeforeAction: 2 * time.Minute,
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedFast,
			wantTtl:          8 * time.Minute,
		},
		{
			name: "ActivateFastPolling in classic scheduling mode - no-op, keeps pollingSpeedFast and leaves TTL untouched",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeClassic),
			}),
			sleepBeforeAction: 2 * time.Minute,
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedFast,
			wantTtl:          8 * time.Minute,
		},
		{
			name: "DeactivateFastPolling in shard-based mode - switches to pollingSpeedSlow and updates scope TTL to default 5m cooldown",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
				fa.DeactivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          defaultShardBasedSchedulingCooldown,
		},
		{
			name: "DeactivateFastPolling in shard-based mode with custom 120s cooldown - updates scope TTL to 120s",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag:                      string(SchedulingModeShardBased),
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "120",
			}),
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
				fa.DeactivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          120 * time.Second,
		},
		{
			name: "DeactivateFastPolling in shard-based mode with non-positive cooldown - falls back to default 5m cooldown",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag:                      string(SchedulingModeShardBased),
				experiments.FlexAdvisorShardBasedSchedulingCooldownSecondsFlag: "0",
			}),
			action:           func(fa *flexAdvisor) { fa.DeactivateFastPolling(testScopeKey) },
			registerScope:    true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          defaultShardBasedSchedulingCooldown,
		},
		{
			name: "DeactivateFastPolling in explicit late scheduling mode - no-op, keeps pollingSpeedFast and leaves TTL untouched",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeLate),
			}),
			sleepBeforeAction: 2 * time.Minute,
			action:            func(fa *flexAdvisor) { fa.DeactivateFastPolling(testScopeKey) },
			registerScope:     true,
			wantPollingSpeed:  pollingSpeedFast,
			wantTtl:           8 * time.Minute,
		},
		{
			name: "DeactivateFastPolling in classic scheduling mode - no-op, keeps pollingSpeedFast and leaves TTL untouched",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeClassic),
			}),
			sleepBeforeAction: 2 * time.Minute,
			action:            func(fa *flexAdvisor) { fa.DeactivateFastPolling(testScopeKey) },
			registerScope:     true,
			wantPollingSpeed:  pollingSpeedFast,
			wantTtl:           8 * time.Minute,
		},
		{
			name: "DeactivateFastPolling in shard-based mode followed by re-registration - restores 10m keep-alive",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			action:           func(fa *flexAdvisor) { fa.DeactivateFastPolling(testScopeKey) },
			registerScope:    true,
			reRegisterAfter:  true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          DefaultKeepAliveInterval,
		},
		{
			name: "ActivateFastPolling when FlexAdvisorProcessing is disabled - no-op on speed and TTL",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag: false,
			}, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			sleepBeforeAction: 2 * time.Minute,
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedSlow,
			wantTtl:          8 * time.Minute,
		},
		{
			name: "DeactivateFastPolling when FlexAdvisorProcessing is disabled - no-op on speed and TTL",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.FlexAdvisorProcessingEnabledFlag: false,
			}, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			sleepBeforeAction: 2 * time.Minute,
			initialSpeed:      new(pollingSpeedFast),
			action: func(fa *flexAdvisor) {
				fa.DeactivateFastPolling(testScopeKey)
			},
			registerScope:    true,
			wantPollingSpeed: pollingSpeedFast,
			wantTtl:          8 * time.Minute,
		},
		{
			name: "ActivateFastPolling and DeactivateFastPolling on unregistered scope - no-op without inserting scope",
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, nil, map[string]string{
				experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
			}),
			action: func(fa *flexAdvisor) {
				fa.ActivateFastPolling(testScopeKey)
				fa.DeactivateFastPolling(testScopeKey)
			},
			registerScope: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()

				fa, mockProvider := newTestFlexAdvisorWithServer(t, ctx, tc.experimentsManager)
				mockProvider.On("FetchCapacityGuidance").Return(testAvailabilityResponse(), nil).Maybe()

				if tc.registerScope {
					assert.NoError(t, fa.RegisterFlexibilityScope(testScopeKey))
					synctest.Wait()
					if tc.initialSpeed != nil {
						scope, _, _ := fa.getScope(testScopeKey)
						scope.setPollingSpeed(*tc.initialSpeed)
					}
					if tc.sleepBeforeAction > 0 {
						time.Sleep(tc.sleepBeforeAction)
						synctest.Wait()
					}
				}

				now := fa.clock.Now()
				tc.action(fa)

				if tc.reRegisterAfter {
					assert.NoError(t, fa.RegisterFlexibilityScope(testScopeKey))
				}

				fa.rwMutex.RLock()
				scope, exists := fa.scopes[testScopeKey]
				activeUntil, hasTtl := fa.scopesActiveUntil[testScopeKey]
				var gotPollingSpeed pollingSpeed
				if scope != nil {
					gotPollingSpeed = scope.getPollingSpeed()
				}
				fa.rwMutex.RUnlock()

				if !tc.registerScope {
					assert.False(t, exists)
					assert.False(t, hasTtl)
					return
				}
				assert.True(t, exists)
				assert.Equal(t, tc.wantPollingSpeed, gotPollingSpeed)
				assert.Equal(t, now.Add(tc.wantTtl), activeUntil)
			})
		})
	}
}

func TestFlexAdvisor_ShardProcessorLazyPrefetchLifecycle(t *testing.T) {
	makeCrd := func(name string) crd.CRD {
		return ccc.NewCccCrd(&v1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1.ComputeClassSpec{Priorities: []v1.Priority{{MachineType: ptr.To("e2-standard-2")}}},
		}, "", false, crd.TestDefaultDataProvider(), nil)
	}

	testCases := []struct {
		name            string
		prefetchEnabled bool
		incomingShards  []*podsharding.PodShard
		wantPrefetched  bool
	}{
		{
			name:            "prefetch enabled with scope-2 next - stays absent during loop, registers in slow polling with active TTL on scale-up end, promotes to fast on next loop",
			prefetchEnabled: true,
			incomingShards:  []*podsharding.PodShard{cccShard("scope-1"), cccShard("scope-2"), cccShard("scope-3")},
			wantPrefetched:  true,
		},
		{
			name:            "prefetch enabled with non-scope provreq shard next - does not skip ahead to register scope-2",
			prefetchEnabled: true,
			incomingShards:  []*podsharding.PodShard{cccShard("scope-1"), provReqShard("scope-pr"), cccShard("scope-2")},
			wantPrefetched:  false,
		},
		{
			name:            "prefetch disabled - does not register scope-2 on scale-up end",
			prefetchEnabled: false,
			incomingShards:  []*podsharding.PodShard{cccShard("scope-1"), cccShard("scope-2")},
			wantPrefetched:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				em := experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
					experiments.FlexAdvisorShardBasedSchedulingPrefetchEnabledFlag: tc.prefetchEnabled,
				}, map[string]string{
					experiments.FlexAdvisorSchedulingModeFlag: string(SchedulingModeShardBased),
				})
				cccLister := lister.NewMockCrdLister([]crd.CRD{makeCrd("scope-1"), makeCrd("scope-2"), makeCrd("scope-3")})
				mockProvider := &mockAdviceProvider{}
				mockProvider.On("FetchCapacityGuidance").Return(testAvailabilityResponse(), nil).Maybe()
				instanceConfigCloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
				optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em)
				fa, err := NewFlexAdvisor(ctx, mockProvider, cccLister, instanceConfigCloudProvider, optionsTracker, nil, nil)
				assert.NoError(t, err)

				sp := NewShardProcessor(fa, cccLister, em)
				sp.ProcessIncomingShards(tc.incomingShards)
				synctest.Wait()

				// During the active loop only scope-1 is registered (fast polling).
				fa.rwMutex.RLock()
				s1, s1Exists := fa.scopes["scope-1"]
				_, s2ExistsDuringLoop := fa.scopes["scope-2"]
				_, s3ExistsDuringLoop := fa.scopes["scope-3"]
				fa.rwMutex.RUnlock()
				require.True(t, s1Exists)
				assert.Equal(t, pollingSpeedFast, s1.getPollingSpeed())
				assert.False(t, s2ExistsDuringLoop)
				assert.False(t, s3ExistsDuringLoop)

				// End of active scale-up: deactivate scope-1, then run OnScaleUpEnd twice (Salvo pass check).
				endTime := fa.clock.Now()
				fa.DeactivateFastPolling("scope-1")
				sp.OnScaleUpEnd()
				sp.OnScaleUpEnd()
				synctest.Wait()

				fa.rwMutex.RLock()
				s1After, s1AfterExists := fa.scopes["scope-1"]
				s1TtlAfter := fa.scopesActiveUntil["scope-1"].Sub(endTime)
				s2After, s2Exists := fa.scopes["scope-2"]
				s2TtlAfter := fa.scopesActiveUntil["scope-2"].Sub(endTime)
				_, s3Exists := fa.scopes["scope-3"]
				fa.rwMutex.RUnlock()

				require.True(t, s1AfterExists)
				assert.Equal(t, pollingSpeedSlow, s1After.getPollingSpeed())
				assert.Equal(t, defaultShardBasedSchedulingCooldown, s1TtlAfter)
				assert.False(t, s3Exists)
				require.Equal(t, tc.wantPrefetched, s2Exists)
				if tc.wantPrefetched {
					assert.Equal(t, pollingSpeedSlow, s2After.getPollingSpeed())
					assert.Equal(t, DefaultKeepAliveInterval, s2TtlAfter)

					// Next loop selects scope-2 and promotes it from slow to fast polling.
					sp.ProcessIncomingShards([]*podsharding.PodShard{cccShard("scope-2"), cccShard("scope-1")})
					synctest.Wait()
					assert.Equal(t, pollingSpeedFast, s2After.getPollingSpeed())
				}
			})
		})
	}
}
