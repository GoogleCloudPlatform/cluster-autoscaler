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

package activity

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestNewConfigMapStore(t *testing.T) {
	client := fake.NewSimpleClientset()

	for _, tc := range []struct {
		desc     string
		name     string
		wantName string
	}{
		{
			desc:     "empty name defaults to DefaultStateConfigMapName",
			wantName: DefaultStateConfigMapName,
		},
		{
			desc:     "custom name is preserved",
			name:     "custom-cm",
			wantName: "custom-cm",
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got := NewConfigMapStore(client, metav1.NamespaceSystem, tc.name)
			if got == nil || got.name != tc.wantName {
				t.Errorf("NewConfigMapStore() [%s] = %+v, want non-nil with name %q", tc.desc, got, tc.wantName)
			}
		})
	}
}

func TestNewConfigMapStoreInvalidArgs(t *testing.T) {
	client := fake.NewSimpleClientset()

	for _, tc := range []struct {
		desc      string
		client    kubernetes.Interface
		namespace string
	}{
		{
			desc:      "nil client returns nil",
			namespace: metav1.NamespaceSystem,
		},
		{
			desc:   "empty namespace returns nil",
			client: client,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			if got := NewConfigMapStore(tc.client, tc.namespace, ""); got != nil {
				t.Errorf("NewConfigMapStore() [%s] = %+v, want nil", tc.desc, got)
			}
		})
	}
}

func TestConfigMapStoreNilReceiver(t *testing.T) {
	var store *ConfigMapStore
	if state, err := store.load(t.Context()); state != nil || err != nil {
		t.Errorf("(*ConfigMapStore)(nil).load() = (%+v, %v), want (nil, nil)", state, err)
	}
	if err := store.save(t.Context(), PersistedState{}); err != nil {
		t.Errorf("(*ConfigMapStore)(nil).save() = %v, want nil", err)
	}
}

func TestConfigMapStoreSaveAndLoad(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	firstState := PersistedState{
		Version:           stateSchemaVersion,
		LastHeartbeatTime: t0,
		Workloads: map[string]map[string]PersistedEntry{
			ekFamily: {
				"": {
					LastActivityTime:     t0.Add(-2 * time.Hour),
					LastTrigger:          TriggerCPUSpike,
					LastRecordedCPUMilli: 16000,
					FirstSeen:            t0.Add(-25 * time.Hour),
					Stage:                1,
				},
				testWorkloadID: {
					LastRecordedCPUMilli: 8000,
					FirstSeen:            t0.Add(-80 * time.Hour),
					Stage:                2,
				},
			},
		},
	}
	secondState := PersistedState{
		Version:           stateSchemaVersion,
		LastHeartbeatTime: t0.Add(time.Hour),
		Workloads: map[string]map[string]PersistedEntry{
			ekFamily: {
				"": {
					LastActivityTime:     t0.Add(30 * time.Minute),
					LastTrigger:          TriggerPodScheduled,
					LastRecordedCPUMilli: 24000,
					FirstSeen:            t0.Add(-25 * time.Hour),
				},
			},
			e4aFamily: {
				testWorkloadID: {
					FirstSeen: t0.Add(-30 * time.Hour),
					Stage:     1,
				},
			},
		},
	}

	for _, tc := range []struct {
		desc      string
		saves     []PersistedState
		wantJSON  string
		wantState *PersistedState
	}{
		{
			desc: "load when ConfigMap does not exist returns nil",
		},
		{
			desc:      "save then load returns saved state",
			saves:     []PersistedState{firstState},
			wantJSON:  `{"version":1,"lastHeartbeatTime":"2026-10-01T12:00:00Z","workloads":{"ek":{"":{"lastActivityTime":"2026-10-01T10:00:00Z","lastTrigger":"cpu_spike","lastRecordedCpuMilli":16000,"firstSeen":"2026-09-30T11:00:00Z","stage":1},"NoSchedule:group:one":{"lastRecordedCpuMilli":8000,"firstSeen":"2026-09-28T04:00:00Z","stage":2}}}}`,
			wantState: &firstState,
		},
		{
			desc:      "multiple saves then load returns latest state",
			saves:     []PersistedState{firstState, secondState},
			wantJSON:  `{"version":1,"lastHeartbeatTime":"2026-10-01T13:00:00Z","workloads":{"e4a":{"NoSchedule:group:one":{"firstSeen":"2026-09-30T06:00:00Z","stage":1}},"ek":{"":{"lastActivityTime":"2026-10-01T12:30:00Z","lastTrigger":"pod_scheduled","lastRecordedCpuMilli":24000,"firstSeen":"2026-09-30T11:00:00Z"}}}}`,
			wantState: &secondState,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)
			for i, s := range tc.saves {
				if err := store.save(t.Context(), s); err != nil {
					t.Fatalf("store.save() [%s] step %d failed: %v", tc.desc, i, err)
				}
			}

			var gotJSON string
			cm, err := client.CoreV1().ConfigMaps(metav1.NamespaceSystem).Get(t.Context(), DefaultStateConfigMapName, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("ConfigMaps.Get() [%s] failed: %v", tc.desc, err)
			}
			if cm != nil {
				gotJSON = cm.Data[stateDataKey]
			}
			if diff := cmp.Diff(tc.wantJSON, gotJSON); diff != "" {
				t.Errorf("store.save() [%s] ConfigMap JSON diff (-want +got):\n%s", tc.desc, diff)
			}

			got, err := store.load(t.Context())
			if err != nil {
				t.Fatalf("store.load() [%s] failed: %v", tc.desc, err)
			}
			if diff := cmp.Diff(tc.wantState, got); diff != "" {
				t.Errorf("store.load() [%s] diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestConfigMapStoreSavePreservesUnrelatedFields(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	existing := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   metav1.NamespaceSystem,
			Name:        DefaultStateConfigMapName,
			Annotations: map[string]string{"keep": "true"},
		},
		Data: map[string]string{"other": "preserve"},
	}
	client := fake.NewSimpleClientset(existing)
	store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)

	wantState := PersistedState{
		Version:           stateSchemaVersion,
		LastHeartbeatTime: t0,
	}
	if err := store.save(t.Context(), wantState); err != nil {
		t.Fatalf("store.save() failed: %v", err)
	}
	got, err := store.load(t.Context())
	if err != nil {
		t.Errorf("store.load() failed: %v", err)
	} else if diff := cmp.Diff(&wantState, got); diff != "" {
		t.Errorf("store.load() diff (-want +got):\n%s", diff)
	}
	cm, err := client.CoreV1().ConfigMaps(metav1.NamespaceSystem).Get(t.Context(), DefaultStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("ConfigMaps.Get() failed: %v", err)
	}
	if cm.Annotations["keep"] != "true" || cm.Data["other"] != "preserve" {
		t.Errorf("store.save() ConfigMap annotations = %v, data = %v; want annotations[%q] = %q and data[%q] = %q",
			cm.Annotations, cm.Data, "keep", "true", "other", "preserve")
	}
}

func TestConfigMapStoreLoadEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		desc    string
		cm      *apiv1.ConfigMap
		getErr  error
		wantErr bool
	}{
		{
			desc: "empty data returns nil without error",
			cm: &apiv1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
			},
		},
		{
			desc: "corrupt JSON returns error",
			cm: &apiv1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
				Data:       map[string]string{stateDataKey: "{not-json"},
			},
			wantErr: true,
		},
		{
			desc: "unsupported schema version is ignored without error",
			cm: &apiv1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
				Data:       map[string]string{stateDataKey: `{"version":999}`},
			},
		},
		{
			desc:    "API error is returned",
			getErr:  apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultStateConfigMapName, nil),
			wantErr: true,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			var objs []runtime.Object
			if tc.cm != nil {
				objs = append(objs, tc.cm)
			}
			client := fake.NewSimpleClientset(objs...)
			if tc.getErr != nil {
				client.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tc.getErr
				})
			}
			store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)
			got, err := store.load(t.Context())
			if (err != nil) != tc.wantErr {
				t.Fatalf("store.load() [%s] err = %v, wantErr=%v", tc.desc, err, tc.wantErr)
			}
			if got != nil {
				t.Errorf("store.load() [%s] = %+v, want nil", tc.desc, got)
			}
		})
	}
}

func TestConfigMapStoreSaveErrors(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	forbiddenErr := apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultStateConfigMapName, nil)
	existing := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
	}

	for _, tc := range []struct {
		desc     string
		existing *apiv1.ConfigMap
		failVerb string
	}{
		{
			desc:     "get error returns error",
			failVerb: "get",
		},
		{
			desc:     "create error returns error",
			failVerb: "create",
		},
		{
			desc:     "update error returns error",
			existing: existing,
			failVerb: "update",
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			var objs []runtime.Object
			if tc.existing != nil {
				objs = append(objs, tc.existing.DeepCopy())
			}
			client := fake.NewSimpleClientset(objs...)
			client.PrependReactor(tc.failVerb, "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, forbiddenErr
			})

			store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)
			err := store.save(t.Context(), PersistedState{LastHeartbeatTime: t0})
			if !apierrors.IsForbidden(err) {
				t.Errorf("store.save() [%s] err = %v, want Forbidden error", tc.desc, err)
			}
		})
	}
}
