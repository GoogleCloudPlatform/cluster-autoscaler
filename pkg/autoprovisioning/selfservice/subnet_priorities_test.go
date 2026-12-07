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
	"testing"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	container "google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
)

func TestSubnetPriorities(t *testing.T) {
	feature := newSubnetPriorities()

	t.Run("FromCccSpec - empty", func(t *testing.T) {
		spec := v1.ComputeClassSpec{}
		assert.Nil(t, feature.FromCccSpec(spec))
	})

	t.Run("FromCccSpec - empty subnet priorities", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				SubnetPriorities: []v1.SubnetPriority{},
			},
		}
		assert.Nil(t, feature.FromCccSpec(spec))
	})

	t.Run("FromCccSpec - single entry with subnet and podRange", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				SubnetPriorities: []v1.SubnetPriority{
					{
						Name:     "subnet-a",
						PodRange: "pod-range-a",
					},
				},
			},
		}
		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"subnet-a","podRange":"pod-range-a"}]`,
		}, feature.FromCccSpec(spec))
	})

	t.Run("FromCccSpec - single entry with omitted podRange", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				SubnetPriorities: []v1.SubnetPriority{
					{
						Name: "subnet-a",
					},
				},
			},
		}
		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"subnet-a"}]`,
		}, feature.FromCccSpec(spec))
	})

	t.Run("FromCccSpec - multiple entries preserve exact order and distinct podRanges", func(t *testing.T) {
		specBA := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				SubnetPriorities: []v1.SubnetPriority{
					{Name: "subnet-b"},
					{Name: "subnet-a", PodRange: "pods-1"},
					{Name: "subnet-a", PodRange: "pods-2"},
					{Name: "subnet-a"},
				},
			},
		}
		specAB := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				SubnetPriorities: []v1.SubnetPriority{
					{Name: "subnet-a", PodRange: "pods-1"},
					{Name: "subnet-b"},
					{Name: "subnet-a", PodRange: "pods-2"},
					{Name: "subnet-a"},
				},
			},
		}

		gotBA := feature.FromCccSpec(specBA)
		gotAB := feature.FromCccSpec(specAB)
		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"subnet-b"},{"subnetwork":"subnet-a","podRange":"pods-1"},{"subnetwork":"subnet-a","podRange":"pods-2"},{"subnetwork":"subnet-a"}]`,
		}, gotBA)
		assert.NotEqual(t, gotBA, gotAB)
	})

	t.Run("EncodeSubnetPriorities and DecodeSubnetPriorities round-trip and normalize URIs", func(t *testing.T) {
		encoded := EncodeSubnetPriorities([]SubnetPriorityEntry{
			{Subnetwork: "projects/my-project/regions/us-central1/subnetworks/subnet-1", PodRange: "pods-1"},
			{Subnetwork: "subnet-2"},
			{Subnetwork: ""},
		})
		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"subnet-1","podRange":"pods-1"},{"subnetwork":"subnet-2"}]`,
		}, encoded)

		decoded := DecodeSubnetPriorities(encoded)
		assert.Equal(t, []SubnetPriorityEntry{
			{Subnetwork: "subnet-1", PodRange: "pods-1"},
			{Subnetwork: "subnet-2"},
		}, decoded)
	})

	t.Run("DecodeSubnetPriorities - empty or invalid metadata returns nil", func(t *testing.T) {
		assert.Nil(t, DecodeSubnetPriorities(nil))
		assert.Nil(t, DecodeSubnetPriorities(Metadata{}))
		assert.Nil(t, DecodeSubnetPriorities(Metadata{SubnetPrioritiesKey: "not-json"}))
	})

	t.Run("UsesSubnetworkPrioritiesList", func(t *testing.T) {
		assert.False(t, UsesSubnetworkPrioritiesList(nil))
		assert.False(t, UsesSubnetworkPrioritiesList([]SubnetPriorityEntry{
			{Subnetwork: "subnet-a", PodRange: "pods-a"},
		}))
		assert.True(t, UsesSubnetworkPrioritiesList([]SubnetPriorityEntry{
			{Subnetwork: "subnet-a"},
		}))
		assert.True(t, UsesSubnetworkPrioritiesList([]SubnetPriorityEntry{
			{Subnetwork: "subnet-a", PodRange: "pods-a"},
			{Subnetwork: "subnet-b", PodRange: "pods-b"},
		}))
	})

	t.Run("FromNodepool - nil or missing Subnetwork returns nil", func(t *testing.T) {
		assert.Nil(t, feature.FromNodepool(nil))
		assert.Nil(t, feature.FromNodepool(&container.NodePool{}))
		assert.Nil(t, feature.FromNodepool(&container.NodePool{
			NetworkConfig: &container.NodeNetworkConfig{
				PodRange: "my-pod-range",
			},
		}))
	})

	t.Run("FromNodepool - derives single entry from Subnetwork and PodRange", func(t *testing.T) {
		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"test-subnet","podRange":"test-pod-range"}]`,
		}, feature.FromNodepool(&container.NodePool{
			NetworkConfig: &container.NodeNetworkConfig{
				Subnetwork: "test-subnet",
				PodRange:   "test-pod-range",
			},
		}))

		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"my-subnet","podRange":"my-pod-range"}]`,
		}, feature.FromNodepool(&container.NodePool{
			NetworkConfig: &container.NodeNetworkConfig{
				Subnetwork: "projects/my-project/regions/us-central1/subnetworks/my-subnet",
				PodRange:   "my-pod-range",
			},
		}))

		assert.Equal(t, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"my-subnet"}]`,
		}, feature.FromNodepool(&container.NodePool{
			NetworkConfig: &container.NodeNetworkConfig{
				Subnetwork: "projects/my-project/regions/us-central1/subnetworks/my-subnet",
			},
		}))
	})

	t.Run("ToNodepool - single entry with podRange sets public Subnetwork and PodRange", func(t *testing.T) {
		metadata := Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"test-subnet","podRange":"test-pod-range"}]`,
		}
		assert.NotPanics(t, func() {
			feature.ToNodepool(nil, metadata)
		})

		np := &container.NodePool{}
		feature.ToNodepool(np, metadata)
		require.NotNil(t, np.NetworkConfig)
		assert.Equal(t, "test-subnet", np.NetworkConfig.Subnetwork)
		assert.Equal(t, "test-pod-range", np.NetworkConfig.PodRange)
		assert.Equal(t, []string{"Subnetwork", "PodRange"}, np.NetworkConfig.ForceSendFields)

		// Appends without duplicating ForceSendFields.
		npExisting := &container.NodePool{
			NetworkConfig: &container.NodeNetworkConfig{
				ForceSendFields: []string{"Subnetwork", "OtherField"},
			},
		}
		feature.ToNodepool(npExisting, metadata)
		assert.Equal(t, []string{"Subnetwork", "OtherField", "PodRange"}, npExisting.NetworkConfig.ForceSendFields)
	})

	t.Run("ToNodepool - multi-entry or omitted podRange defers to internal translator", func(t *testing.T) {
		npOmitted := &container.NodePool{}
		feature.ToNodepool(npOmitted, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"test-subnet"}]`,
		})
		assert.Nil(t, npOmitted.NetworkConfig)

		npMulti := &container.NodePool{}
		feature.ToNodepool(npMulti, Metadata{
			SubnetPrioritiesKey: `[{"subnetwork":"subnet-a","podRange":"pods-a"},{"subnetwork":"subnet-b","podRange":"pods-b"}]`,
		})
		assert.Nil(t, npMulti.NetworkConfig)
	})

	t.Run("FromPriority - returns nil", func(t *testing.T) {
		assert.Nil(t, feature.FromPriority(v1.Priority{}))
	})

	t.Run("FromLabelRequirements - returns nil", func(t *testing.T) {
		assert.Nil(t, feature.FromLabelRequirements(podrequirements.LabelRequirements{}))
	})

	t.Run("ToNodePoolLabels - no op", func(t *testing.T) {
		labels := map[string]string{"foo": "bar"}
		feature.ToNodePoolLabels(labels, Metadata{SubnetPrioritiesKey: `[{"subnetwork":"test"}]`})
		assert.Equal(t, map[string]string{"foo": "bar"}, labels)
	})
}
