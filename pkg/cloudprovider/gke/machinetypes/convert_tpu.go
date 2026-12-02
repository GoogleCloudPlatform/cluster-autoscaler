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
	"errors"
	"fmt"

	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/utils/ptr"
)

// validateAccelerators checks the accelerators of a family and of its machine types.
//
// Only TPU accelerators are converted from the MachineConfig CRD. Any other accelerator,
// including one with an unset or unspecified provider type, fails with
// errAcceleratorsNotSupported, so that the family keeps its hard-coded configuration, if it has
// one, instead of silently losing its accelerator support.
func validateAccelerators(mf *mcv1.MachineFamily) error {
	var tpuType string
	for _, acc := range mf.Accelerators {
		if providerType := ptr.Deref(acc.ProviderType, ""); providerType != "tpu" {
			return fmt.Errorf("%w: accelerator %q has provider type %q", errAcceleratorsNotSupported, acc.Name, providerType)
		}
		if acc.Name == "" {
			return errors.New("TPU accelerator name is required")
		}
		// CA assumes a single TPU type per family (see TpuTypeForMachineFamily).
		if tpuType != "" && tpuType != acc.Name {
			return fmt.Errorf("family lists multiple TPU types (%q and %q), want at most 1", tpuType, acc.Name)
		}
		tpuType = acc.Name
	}
	for _, mt := range mf.MachineTypes {
		if err := validateTPU(mt.Resources.Accelerator, tpuType); err != nil {
			return fmt.Errorf("invalid accelerator of machine type %q: %w", mt.Name, err)
		}
	}
	return nil
}

// validateTPU checks that spec, if set, matches familyTPUType and has a positive fixed count
// matching its single-host topology.
func validateTPU(spec *mcv1.AcceleratorSpec, familyTPUType string) error {
	if spec == nil {
		return nil
	}
	if spec.Name == "" {
		return errors.New("accelerator name is required")
	}
	if spec.Name != familyTPUType {
		return fmt.Errorf("%w: accelerator %q is not a TPU listed by the family", errAcceleratorsNotSupported, spec.Name)
	}
	if spec.FixedCount <= 0 {
		return fmt.Errorf("accelerator %q requires fixed count > 0, got %d", spec.Name, spec.FixedCount)
	}
	topology := singleHostTopology(spec)
	if topology == "" {
		return nil
	}
	chips, err := numChipsFromTopology(topology)
	if err != nil {
		return err
	}
	if chips != spec.FixedCount {
		return fmt.Errorf("single-host topology %q has %d chips, want fixed count %d", topology, chips, spec.FixedCount)
	}
	return nil
}

// extractTPU returns the TPU type listed by the family, or nil if it has no TPU accelerators.
//
// When the same TPU is listed more than once, it is NAP-supported if any entry says so. The maximum
// number of chips per node is the largest fixed count of the family's machine types with that TPU,
// or the largest accelerator configuration count if no machine type has it.
func extractTPU(mf *mcv1.MachineFamily) *TPU {
	if len(mf.Accelerators) == 0 {
		return nil
	}
	tpu := &TPU{name: mf.Accelerators[0].Name}
	var maxFixedCount int64
	for _, mt := range mf.MachineTypes {
		if spec := mt.Resources.Accelerator; spec != nil && spec.Name == tpu.name {
			maxFixedCount = max(maxFixedCount, spec.FixedCount)
		}
	}
	var maxConfigCount int64
	for _, acc := range mf.Accelerators {
		tpu.isNAPSupported = tpu.isNAPSupported || !ptr.Deref(acc.NAPDisabled, false)
		for _, cfg := range acc.Configurations {
			maxConfigCount = max(maxConfigCount, cfg.Count)
		}
	}
	if maxFixedCount > 0 {
		tpu.maxChipsPerNode = maxFixedCount
	} else {
		tpu.maxChipsPerNode = maxConfigCount
	}
	return tpu
}

// singleHostTopology returns the single-host TPU topology of spec, or "" if it has none.
func singleHostTopology(spec *mcv1.AcceleratorSpec) string {
	if spec.TpuConfig == nil {
		return ""
	}
	return ptr.Deref(spec.TpuConfig.SingleHostTopology, "")
}
