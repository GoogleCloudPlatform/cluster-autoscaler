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

package machinetypes

import (
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
)

var (
	supportedTpuTypes = []string{
		labels.TpuV3DeviceValue,
		labels.TpuV3SliceValue,
		labels.TpuV4LiteDeviceValue,
		labels.TpuV4PodsliceValue,
		labels.TpuV5LiteDeviceValue,
		labels.TpuV5LitePodsliceValue,
		labels.TpuV5PSliceValue,
		labels.TpuV6ESliceValue,
		labels.Tpu7xValue,
		labels.Tpu7Value,
		labels.Tpu8iValue,
	}
	napSupportedTpuTypes = map[string]struct{}{
		labels.TpuV3DeviceValue:       {},
		labels.TpuV3SliceValue:        {},
		labels.TpuV4LiteDeviceValue:   {},
		labels.TpuV4PodsliceValue:     {},
		labels.TpuV5LiteDeviceValue:   {},
		labels.TpuV5LitePodsliceValue: {},
		labels.TpuV5PSliceValue:       {},
		labels.TpuV6ESliceValue:       {},
		labels.Tpu7xValue:             {},
		labels.Tpu7Value:              {},
		labels.Tpu8iValue:             {},
	}
	fixedTpuCount = map[string]int64{
		"ct3-hightpu-4t":    4,
		"ct3p-hightpu-4t":   4,
		"ct4l-hightpu-4t":   4,
		"ct4p-hightpu-4t":   4,
		"ct5l-hightpu-1t":   1,
		"ct5l-hightpu-4t":   4,
		"ct5l-hightpu-8t":   8,
		"ct5lp-hightpu-1t":  1,
		"ct5lp-hightpu-4t":  4,
		"ct5lp-hightpu-8t":  8,
		"ct5p-hightpu-4t":   4,
		"ct6e-standard-1t":  1,
		"ct6e-standard-4t":  4,
		"ct6e-standard-8t":  8,
		"tpu7x-standard-1t": 1,
		"tpu7x-standard-4t": 4,
		"tpu7x-ultranet-4t": 4,
		"tpu7-standard-1t":  1,
		"tpu7-standard-4t":  4,
		// tpu8i is bare metal only: 1 node = 1 host with 2 chips, 2 nodes per board.
		"tpu8i-standard-2t-metal": 2,
	}
	singleHostTopologyMap = map[string]string{
		"ct3-hightpu-4t": "2x2",
		// ct3p-hightpu-4t doesn't support single host topology
		"ct4l-hightpu-4t":   "2x2",
		"ct4p-hightpu-4t":   "2x2x1",
		"ct5l-hightpu-1t":   "1x1",
		"ct5l-hightpu-4t":   "2x2",
		"ct5l-hightpu-8t":   "2x4",
		"ct5lp-hightpu-1t":  "1x1",
		"ct5lp-hightpu-4t":  "2x2",
		"ct5lp-hightpu-8t":  "2x4",
		"ct5p-hightpu-4t":   "2x2x1",
		"ct6e-standard-1t":  "1x1",
		"ct6e-standard-4t":  "2x2",
		"ct6e-standard-8t":  "2x4",
		"tpu7x-standard-1t": "1x1x1",
		"tpu7x-standard-4t": "2x2x1",
		"tpu7x-ultranet-4t": "2x2x1",
		"tpu7-standard-1t":  "1x1x1",
		"tpu7-standard-4t":  "2x2x1",
		// tpu8i-standard-2t-metal has no single-host topology: GCE has no 2x1x1 slice, so the
		// smallest slice is 4x1x1 (one board, 2 nodes) and every tpu8i node pool is multi-host.
	}
	maxTpuCount = map[string]int64{
		labels.TpuV3DeviceValue:       4,
		labels.TpuV3SliceValue:        4,
		labels.TpuV4LiteDeviceValue:   4,
		labels.TpuV4PodsliceValue:     4,
		labels.TpuV5LiteDeviceValue:   8,
		labels.TpuV5LitePodsliceValue: 8,
		labels.TpuV5PSliceValue:       4,
		labels.TpuV6ESliceValue:       8,
		labels.Tpu7xValue:             4,
		labels.Tpu7Value:              4,
		labels.Tpu8iValue:             2,
	}
	machineFamilyForTpuType = map[string]MachineFamily{
		labels.TpuV3DeviceValue:       CT3,
		labels.TpuV3SliceValue:        CT3P,
		labels.TpuV4LiteDeviceValue:   CT4L,
		labels.TpuV4PodsliceValue:     CT4P,
		labels.TpuV5LiteDeviceValue:   CT5L,
		labels.TpuV5LitePodsliceValue: CT5LP,
		labels.TpuV5PSliceValue:       CT5P,
		labels.TpuV6ESliceValue:       CT6E,
		labels.Tpu7xValue:             TPU7X,
		labels.Tpu7Value:              TPU7,
		labels.Tpu8iValue:             TPU8I,
	}
)

// onboardDeprecatedTPU returns the hard-coded configuration of the named TPU type.
func onboardDeprecatedTPU(name string) *TPU {
	_, napSupported := napSupportedTpuTypes[name]
	return &TPU{
		name:            name,
		isNAPSupported:  napSupported,
		maxChipsPerNode: maxTpuCount[name],
	}
}

// backfillDeprecatedTPUSpecs sets the TPU spec of the family's machine types from the hard-coded
// TPU config.
//
// It is a no-op for non-TPU families and for machine types without a hard-coded TPU count.
func backfillDeprecatedTPUSpecs(family *MachineFamily) {
	if family.supportedTPU == nil {
		return
	}
	for _, machineTypes := range []map[string]MachineType{family.autoprovisionedMachineTypes, family.otherMachineTypes} {
		for name, mt := range machineTypes {
			if count, found := fixedTpuCount[name]; found {
				machineTypes[name] = mt.withTPU(family.supportedTPU.name, count, singleHostTopologyMap[name])
			}
		}
	}
}
