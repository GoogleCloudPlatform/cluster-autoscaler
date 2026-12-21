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
	"context"
	"encoding/json"
	"fmt"
	"time"

	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
)

const (
	// DefaultStateConfigMapName is the ConfigMap used to persist lookahead activity and decay state
	// across Cluster Autoscaler restarts.
	DefaultStateConfigMapName = "cluster-autoscaler-lookahead-activity"

	stateDataKey       = "state.json"
	stateSchemaVersion = 1
	stateOpTimeout     = 5 * time.Second
)

// ConfigMapStore persists lookahead activity and decay state in a Kubernetes ConfigMap.
type ConfigMapStore struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

// NewConfigMapStore returns a ConfigMapStore for namespace/name, or nil if client is nil or
// namespace is empty. Empty name defaults to DefaultStateConfigMapName.
func NewConfigMapStore(client kubernetes.Interface, namespace, name string) *ConfigMapStore {
	if client == nil || namespace == "" {
		return nil
	}
	if name == "" {
		name = DefaultStateConfigMapName
	}
	return &ConfigMapStore{
		client:    client,
		namespace: namespace,
		name:      name,
	}
}

// PersistedState defines the JSON schema stored under the state.json key of the
// lookahead activity ConfigMap.
type PersistedState struct {
	// Version is the schema version of the persisted payload. Payloads with an unsupported
	// version are ignored on load.
	Version int `json:"version"`
	// LastHeartbeatTime is the UTC timestamp of the last successful ConfigMap write.
	LastHeartbeatTime time.Time `json:"lastHeartbeatTime"`
	// Workloads maps machineFamily -> workloadID -> persisted activity and decay state.
	Workloads map[string]map[string]PersistedEntry `json:"workloads,omitempty"`
}

// PersistedEntry holds the persisted activity and decay state for a single
// (machineFamily, workloadID) pair.
type PersistedEntry struct {
	// LastActivityTime is the timestamp of the most recent recorded activity signal.
	LastActivityTime time.Time `json:"lastActivityTime,omitzero"`
	// LastTrigger identifies the activity signal that produced LastActivityTime.
	LastTrigger Trigger `json:"lastTrigger,omitempty"`
	// LastRecordedCPUMilli is the last observed smoothed CPU baseline in millicores.
	LastRecordedCPUMilli int64 `json:"lastRecordedCpuMilli,omitempty"`
	// FirstSeen is when the workload separation was first observed by DecayController, used as
	// the inactivity anchor when LastActivityTime is zero.
	FirstSeen time.Time `json:"firstSeen,omitzero"`
	// Stage is the current 0-indexed decay stage (0 = full capacity).
	Stage int `json:"stage,omitempty"`
}

func (s *ConfigMapStore) load(ctx context.Context) (*PersistedState, error) {
	if s == nil {
		return nil, nil
	}
	opCtx, cancel := context.WithTimeout(ctx, stateOpTimeout)
	defer cancel()

	cm, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(opCtx, s.name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting ConfigMap %s/%s: %w", s.namespace, s.name, err)
	}
	raw, ok := cm.Data[stateDataKey]
	if !ok || raw == "" {
		return nil, nil
	}
	var state PersistedState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return nil, fmt.Errorf("unmarshaling state from ConfigMap %s/%s: %w", s.namespace, s.name, err)
	}
	if state.Version != stateSchemaVersion {
		klog.Warningf("%s Ignoring state with unsupported version %d in ConfigMap %s/%s", decayLogPrefix, state.Version, s.namespace, s.name)
		return nil, nil
	}
	return &state, nil
}

func (s *ConfigMapStore) save(ctx context.Context, state PersistedState) error {
	if s == nil {
		return nil
	}
	state.Version = stateSchemaVersion
	encoded, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshaling lookahead activity state: %w", err)
	}

	opCtx, cancel := context.WithTimeout(ctx, stateOpTimeout)
	defer cancel()

	cms := s.client.CoreV1().ConfigMaps(s.namespace)
	existing, err := cms.Get(opCtx, s.name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("getting ConfigMap %s/%s for update: %w", s.namespace, s.name, err)
		}
		cm := &apiv1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: s.namespace,
				Name:      s.name,
			},
			Data: map[string]string{
				stateDataKey: string(encoded),
			},
		}
		if _, err := cms.Create(opCtx, cm, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("creating ConfigMap %s/%s: %w", s.namespace, s.name, err)
		}
		return nil
	}

	updated := existing.DeepCopy()
	if updated.Data == nil {
		updated.Data = map[string]string{}
	}
	updated.Data[stateDataKey] = string(encoded)
	if _, err := cms.Update(opCtx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("updating ConfigMap %s/%s: %w", s.namespace, s.name, err)
	}
	return nil
}
