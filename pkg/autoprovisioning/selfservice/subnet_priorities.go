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

package selfservice

import (
	"encoding/json"
	"slices"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	container "google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/klog/v2"
)

// SubnetPrioritiesKey is the self-service metadata key storing the
// JSON-encoded ordered list of SubnetPriorityEntry.
const SubnetPrioritiesKey = "internal.subnet-priorities"

// SubnetPriorityEntry represents an ordered candidate subnetwork and
// optional secondary pod range.
type SubnetPriorityEntry struct {
	Subnetwork string `json:"subnetwork"`
	PodRange   string `json:"podRange,omitempty"`
}

// EncodeSubnetPriorities normalizes and serializes non-empty subnet
// priority entries into Metadata.
func EncodeSubnetPriorities(entries []SubnetPriorityEntry) Metadata {
	normalized := make([]SubnetPriorityEntry, 0, len(entries))
	for _, entry := range entries {
		subnet := normalizeResourceName(entry.Subnetwork)
		if subnet == "" {
			continue
		}
		normalized = append(normalized, SubnetPriorityEntry{
			Subnetwork: subnet,
			PodRange:   entry.PodRange,
		})
	}
	if len(normalized) == 0 {
		return nil
	}

	bytes, err := json.Marshal(normalized)
	if err != nil {
		klog.Errorf("Error marshalling subnet priorities: %v", err)
		return nil
	}
	return Metadata{
		SubnetPrioritiesKey: string(bytes),
	}
}

// DecodeSubnetPriorities deserializes subnet priority entries from Metadata.
func DecodeSubnetPriorities(m Metadata) []SubnetPriorityEntry {
	if len(m) == 0 {
		return nil
	}
	raw := m[SubnetPrioritiesKey]
	if raw == "" {
		return nil
	}

	var entries []SubnetPriorityEntry
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		klog.Errorf("Error unmarshalling subnet priorities: %v", err)
		return nil
	}
	return entries
}

// UsesSubnetworkPrioritiesList reports whether entries require the GKE
// NodeNetworkConfig.SubnetworkPriorities list API (more than one entry or an
// omitted PodRange) rather than the public single Subnetwork and PodRange
// fields.
func UsesSubnetworkPrioritiesList(entries []SubnetPriorityEntry) bool {
	if len(entries) == 0 {
		return false
	}
	return len(entries) > 1 || entries[0].PodRange == ""
}

type subnetPriorities struct {
	internalFeatureDefaultImplementation
}

func newSubnetPriorities() feature {
	return &subnetPriorities{}
}

func (f *subnetPriorities) FromNodepool(np *container.NodePool) Metadata {
	if np == nil || np.NetworkConfig == nil || np.NetworkConfig.Subnetwork == "" {
		return nil
	}
	// Pools created without subnetwork_priorities (manually, or via the
	// single-entry public Subnetwork/PodRange path) are pinned to one
	// subnetwork and pod range. ClusterTranslator replaces this with the
	// stored SubnetworkPriorities list when present.
	return EncodeSubnetPriorities([]SubnetPriorityEntry{{
		Subnetwork: np.NetworkConfig.Subnetwork,
		PodRange:   np.NetworkConfig.PodRange,
	}})
}

func (f *subnetPriorities) FromLabelRequirements(_ podrequirements.LabelRequirements) Metadata {
	return nil
}

func (f *subnetPriorities) FromCccSpec(spec v1.ComputeClassSpec) Metadata {
	if spec.NetworkConfig == nil || len(spec.NetworkConfig.SubnetPriorities) == 0 {
		return nil
	}

	entries := make([]SubnetPriorityEntry, 0, len(spec.NetworkConfig.SubnetPriorities))
	for _, sp := range spec.NetworkConfig.SubnetPriorities {
		entries = append(entries, SubnetPriorityEntry{
			Subnetwork: sp.Name,
			PodRange:   sp.PodRange,
		})
	}
	return EncodeSubnetPriorities(entries)
}

func (f *subnetPriorities) FromPriority(_ v1.Priority) Metadata {
	return nil
}

func (f *subnetPriorities) ToNodePoolLabels(_ map[string]string, _ Metadata) {}

func (f *subnetPriorities) ToNodepool(np *container.NodePool, m Metadata) {
	if np == nil {
		return
	}
	entries := DecodeSubnetPriorities(m)
	if len(entries) == 0 || UsesSubnetworkPrioritiesList(entries) {
		// Multi-entry lists and omitted podRange are translated onto
		// NodeNetworkConfig by ClusterTranslator.
		return
	}

	if np.NetworkConfig == nil {
		np.NetworkConfig = &container.NodeNetworkConfig{}
	}
	np.NetworkConfig.Subnetwork = entries[0].Subnetwork
	if !slices.Contains(np.NetworkConfig.ForceSendFields, "Subnetwork") {
		np.NetworkConfig.ForceSendFields = append(np.NetworkConfig.ForceSendFields, "Subnetwork")
	}
	np.NetworkConfig.PodRange = entries[0].PodRange
	if !slices.Contains(np.NetworkConfig.ForceSendFields, "PodRange") {
		np.NetworkConfig.ForceSendFields = append(np.NetworkConfig.ForceSendFields, "PodRange")
	}
}
