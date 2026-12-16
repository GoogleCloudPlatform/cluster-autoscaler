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
	"fmt"
	"maps"
	"slices"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	labels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/klog/v2"
)

const (
	// DefaultThreadPerCore defines the default number of threads per core
	DefaultThreadPerCore int64 = 2
)

// MachineFamilyPricingInfo defines the machine family specific pricing information.
// These values apply to all machines in the family unless the machine has overrides
// which don't follow family pricing
type MachineFamilyPricingInfo struct {
	CpuPricePerHour           float64
	MemoryPricePerHourPerGb   float64
	LocalSsdPricePerHourPerGb float64
	PreemptibleDiscount       float64
}

// Constraints contain parameters that can limit the set of compatible machine types from a given machine family.
type Constraints struct {
	CpuPlatform               CpuPlatform
	GpuType                   string
	TpuType                   string
	DiskType                  string
	ExplicitMachineTypes      []string
	AllExplicitTypesAllowed   bool
	ConfidentialNodeType      string
	ConfidentialNodesRequired bool
}

// String returns a human-readable representation of the constraints.
func (c Constraints) String() string {
	return fmt.Sprintf("CPU platform: %q, GPU type: %q, TPU type: %q, disk type: %q", CpuPlatformDebugName(c.CpuPlatform), c.GpuType, c.TpuType, c.DiskType)
}

func (c Constraints) isNoConstraints() bool {
	return c.CpuPlatform == AnyPlatform &&
		c.GpuType == "" &&
		c.TpuType == "" &&
		c.DiskType == "" &&
		len(c.ExplicitMachineTypes) == 0 &&
		c.AllExplicitTypesAllowed &&
		c.ConfidentialNodeType == "" &&
		!c.ConfidentialNodesRequired
}

// NoConstraints is a constraint object compatible with every machine type. It should be passed to family methods to
// ensure every machine type is returned.
var NoConstraints = Constraints{
	CpuPlatform:               AnyPlatform,
	GpuType:                   "",
	TpuType:                   "",
	AllExplicitTypesAllowed:   true,
	ConfidentialNodesRequired: false,
}

// UnknownMachineType is a placeholder representing unknown machine type
var UnknownMachineType = NewMachineTypeInfo("unknown-machine-type", 0, 0)

// UsagePolicy specifies how a MachineFamily configuration can be used.
type UsagePolicy struct {
	// Whether to use the machine properties.
	MachineProperties bool
	// Whether to use machine weights.
	Weights bool
}

// MachineFamily contains information about a machine family.
type MachineFamily struct {
	name string
	// usagePolicy specifies how the configuration within this object can be used.
	// Nil value means no usage restriction.
	usagePolicy *UsagePolicy
	// systemArchitecture defines the system architecture associated with the machine family
	systemArchitecture gce.SystemArchitecture
	// autoprovisionedMachineTypes contains the types of machines from this family that can be used for autoprovisioning.
	autoprovisionedMachineTypes map[string]MachineType
	// otherMachineTypes contains the types of machines from this family that cannot be used for autoprovisioning.
	otherMachineTypes map[string]MachineType
	// pricingInfo contains the standard pricing information applicable to the machine family
	pricingInfo MachineFamilyPricingInfo
	// customPricingInfo contains the pricing information for custom machines applicable to machine family
	customPricingInfo *MachineFamilyPricingInfo
	// supportedCpuPlatforms contains CPU platform requirements for every autoprovisioned machine type that is
	// not present in supportedCpuPlatformsOverrides. Typically most of the machine types within a single family have the
	// same requirements, but some families have different requirements for certain machine types. This field caters to
	// the typical use case, while supportedCpuPlatformsOverrides allows handling the other families as well. Technically
	// we could just define the requirements per-machine-type in the first place, but that would lead to a lot of repeated
	// code in the typical case.
	supportedCpuPlatforms CpuPlatformRequirements
	// supportedGpuTypes contains GPU types supported by all autoprovisioned machine types from the family.
	supportedGpuTypes map[string]Gpu
	// supportedTPU is the TPU type supported by all autoprovisioned machine types from the family,
	// or nil if the family does not support TPUs.
	supportedTPU *TPU
	// supportCompactPlacement defines if the machine family supports compact placement
	supportCompactPlacement bool
	// maxCompactPlacementNodes defines the maximum number of nodes in node pool for compact placement
	maxCompactPlacementNodes int64
	// nonDefaultThreadsPerCore defines the number of threads per core where the value
	// defers from the default value for the machine family
	nonDefaultThreadsPerCore *int64
	// supportConfidentialNodes defines if the machine family supports Confidential Nodes
	supportConfidentialNodes bool
	// supportConfidentialNodeTypes defines the Confidential Node types supported by the machine family
	// Information is taken from go/confidential-node-ccc
	// In the future this should be retreived from GCE instead of hard-coded here
	supportConfidentialNodeTypes map[string]bool
	// supportedBootDiskTypes contains disk types supported by all autoprovisioned machine types from the family.
	// Hyperdisk Extreme and Hyperdisk Throughput cannot be boot disks.
	// For more details, see gkecl/1044834/comment/6b7b5ffd_f94b92d9/
	supportedBootDiskTypes map[string]bool
	// supportedAttachDiskTypes contains disk types that can be attached to all machine types from the family.
	// For more details, see gkecl/1463324
	supportedAttachDiskTypes map[string]ConfidentialMode
	// defaultDiskType should be in sync with persistent_disk_config.default_persistent_disk_type
	// ref: http://google3/configs/cloud/cluster/vmfamilies/sot/textproto/common_metadata/vm_family_metadata/
	defaultDiskType string
	// supportHugepageSize1g defines if the machine family supports 1-gigabyte-sized huge pages.
	supportHugepageSize1g bool
	// supportNestedVirtualization defines if the machine family supports nested virtualization.
	supportNestedVirtualization bool
	// numaAlignmentUnsupported defines if the machine family NOT support NUMA Alignment used by Kubelet Topology manager and Memory manager.
	// SoT: http://google3/configs/cloud/cluster/vmfamilies/sot/gen_rules/gke/overrides/machine_family_overrides.textproto
	numaAlignmentUnsupported bool
	// supportsAcceleratorSlice defines if the machine family supports GCE accelerator slices.
	// Slice is a group of VMs with specified accelerator topology that enables high performant
	// connectivity between accelerators to run jobs distributed among multiple VMs.
	supportsAcceleratorSlice bool
	// dwsDisabled defines if the machine family supports DWS so we can disable the accelerator
	// support for a whole family. The Cluster Autoscaler makes a silent assumption that only one
	// machine family is equipped with each type of a certain accelerator, so a machine family
	//  disablement is equal to disabling DWS support for a certain accelerator.
	// Note that there should not be a case where you disable DWS manually for all machine types in
	// a certain family, instead you should add this variable to the family definition.
	dwsDisabled bool
	// draComputeDomainAutoDetection specifies whether Cluster Autoscaler should try to automatically detect
	// if ComputeDomain DRA Devices should be predicted, based on the existence of specific DeviceClasses.
	// Details: go/dra-nap-computedomains
	draComputeDomainAutoDetection bool
	resizableConfig               *ResizableMachineFamilyConfig
	// allMachineTypes contains all machine types from this family.
	// It is used to avoid memory allocations and computations in AllMachineTypes().
	allMachineTypes map[string]MachineType
}

// ConfidentialMode acts as an enum for confidential disk support.
type ConfidentialMode string

var (
	ConfidentialOnlyMode    = ConfidentialMode("ConfidentialOnly")
	NonConfidentialOnlyMode = ConfidentialMode("NonConfidentialOnly")
	UnspecifiedMode         = ConfidentialMode("Unspecified")
)

// Name returns the name of the machine family.
func (f MachineFamily) Name() string {
	return f.name
}

// SubBlockHostCount returns the number of hosts in one reservation sub-block of the machine family,
// and false if it is not known.
func (f MachineFamily) SubBlockHostCount() (int64, bool) {
	count, found := subBlockHostCounts[f.name]
	return count, found
}

// Equal checks whether f is the same as otherFamily.
func (f MachineFamily) Equal(otherFamily MachineFamily) bool {
	return f.In(otherFamily)
}

// In checks whether f is one of otherFamilies.
func (f MachineFamily) In(otherFamilies ...MachineFamily) bool {
	for _, otherFamily := range otherFamilies {
		if f.name == otherFamily.name {
			return true
		}
	}
	return false
}

func (d *MachineFamily) ListSupportedDisks(isConfidentialNode bool) []string {
	supportedDisks := []string{}

	for diskType, confidentialMode := range d.supportedAttachDiskTypes {
		// Skip disks whose confidential mode does not match the node's confidentiality.
		// Disks with an unspecified confidential mode are supported by both confidential and non-confidential nodes.
		switch {
		case confidentialMode == NonConfidentialOnlyMode && isConfidentialNode:
			continue
		case confidentialMode == ConfidentialOnlyMode && !isConfidentialNode:
			continue
		default:
			supportedDisks = append(supportedDisks, diskType)
		}
	}
	return supportedDisks
}

// AreConstraintsSupported returns whether the given constraints are supported by any autoprovisioned machine type from this family.
func (f MachineFamily) AreConstraintsSupported(constraints Constraints) bool {
	return len(f.AutoprovisionedMachineTypes(constraints)) > 0
}

// IsPlatformSupported returns whether the given CPU platform is supported by any autoprovisioned machine type from this family,
// scoped to the explicit machine types if any are provided.
func (f MachineFamily) IsPlatformSupported(cpuPlatform CpuPlatform, machineTypes ...string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: cpuPlatform, GpuType: "", ExplicitMachineTypes: machineTypes})
}

// IsDiskTypeSupported returns whether the given disk type is supported by any machine type in the machine family,
// scoped to the explicit machine types if any are provided.
func (f MachineFamily) IsDiskTypeSupported(diskType string, machineTypes ...string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: AnyPlatform, DiskType: diskType, ExplicitMachineTypes: machineTypes})
}

// AreMachineTypesSupported returns whether any of the provided machine types is supported in the machine family.
func (f MachineFamily) AreMachineTypesSupported(machineTypes []string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: AnyPlatform, ExplicitMachineTypes: machineTypes, AllExplicitTypesAllowed: true})
}

// IsDiskTypeSupportedForMachineType returns whether the given disk type is supported by the provided machine type, if given.
func (f MachineFamily) IsDiskTypeSupportedForMachineType(diskType string, machineType string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: AnyPlatform, DiskType: diskType, ExplicitMachineTypes: []string{machineType}})
}

// IsDwsDisabled returns whether the given machine family has DWS supported turned off for the whole family.
func (f MachineFamily) IsDwsDisabled() bool {
	return f.dwsDisabled
}

// IsGpuTypeSupported returns whether the given GPU type is supported by any autoprovisioned machine type from this family.
func (f MachineFamily) IsGpuTypeSupported(gpuType string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: AnyPlatform, GpuType: gpuType, AllExplicitTypesAllowed: true})
}

// IsTpuTypeSupported returns whether the given TPU type is supported by any autoprovisioned machine type from this family.
func (f MachineFamily) IsTpuTypeSupported(tpuType string) bool {
	return f.AreConstraintsSupported(Constraints{CpuPlatform: AnyPlatform, TpuType: tpuType, AllExplicitTypesAllowed: true})
}

// IsTpuSupported returns whether machine family supports TPU.
func (f MachineFamily) IsTpuSupported() bool {
	return f.supportedTPU != nil
}

// IsCompactPlacementSupported returns whether the given machine family supports compact placement
func (f MachineFamily) IsCompactPlacementSupported() bool {
	return f.supportCompactPlacement
}

// IsHugepageSize1gSupported returns whether the given machine family supports 1-gigabyte-sized huge pages.
func (f MachineFamily) IsHugepageSize1gSupported() bool {
	return f.supportHugepageSize1g
}

// IsNestedVirtualizationSupported returns whether the given machine family supports nested virtualization.
func (f MachineFamily) IsNestedVirtualizationSupported() bool {
	return f.supportNestedVirtualization
}

// IsNumaAlignmentSupported returns whether the given machine family supports NUMA Alignment used by Kubelet Topology manager and Memory manager.
func (f MachineFamily) IsNumaAlignmentSupported() bool {
	return !f.numaAlignmentUnsupported
}

// MaxCompactPlacementNodes returns the maximum number of nodes for compact placement if the machine family supports compact placement
// and the value for maxCompactPlacementNodes is set.
func (f MachineFamily) MaxCompactPlacementNodes() (int64, error) {
	if !f.supportCompactPlacement {
		return 0, fmt.Errorf("machine family %q does not support compact placement", f.Name())
	}
	return f.maxCompactPlacementNodes, nil
}

// IsConfidentialNodesSupported returns whether the given machine family supports confidential nodes.
func (f MachineFamily) IsConfidentialNodesSupported() bool {
	// 1. Fallback: Check if legacy family-level CVM support is explicitly enabled.
	if f.supportConfidentialNodes {
		return true
	}
	// 2. Standard: Check if family supports any modern technology-specific CVM profiles.
	if len(f.supportConfidentialNodeTypes) > 0 {
		return true
	}
	// 3. Override: Check if CVM is explicitly enabled via type-level overrides on individual shapes.
	for _, mt := range f.AllMachineTypes(NoConstraints) {
		if mt.confidentialNodeCfg != nil && len(mt.confidentialNodeCfg.supportConfidentialNodeTypes) > 0 {
			return true
		}
	}
	return false
}

func (f MachineFamily) PricingInfo() MachineFamilyPricingInfo {
	return f.pricingInfo
}

func (f MachineFamily) CustomPricingInfo() *MachineFamilyPricingInfo {
	return f.customPricingInfo
}

// Clone creates a shallow copy of the MachineFamily, but allocates new maps
// for its MachineTypes. This allows the caller to safely mutate the MachineType
// entries without affecting the original object.
func (f MachineFamily) Clone() MachineFamily {
	if len(f.autoprovisionedMachineTypes) > 0 {
		newAuto := make(map[string]MachineType, len(f.autoprovisionedMachineTypes))
		for k, v := range f.autoprovisionedMachineTypes {
			newAuto[k] = v
		}
		f.autoprovisionedMachineTypes = newAuto
	}

	if len(f.otherMachineTypes) > 0 {
		newOther := make(map[string]MachineType, len(f.otherMachineTypes))
		for k, v := range f.otherMachineTypes {
			newOther[k] = v
		}
		f.otherMachineTypes = newOther
	}

	f.precomputeAllMachineTypes()
	return f
}

// ApplyPricing is only called for weights-only mode and applies a pricing update onto the current MachineFamily.
// Because the CRD conversion lacks context during a weights-only parse, it drops all incoming machine types
// exclusively into otherMachineTypes. We iterate through them and route the pricing data to the correct map
// based on where the machine type actually lives in the fallback cache.
func (f *MachineFamily) ApplyPricing(pricing MachineFamily) {
	f.pricingInfo = pricing.pricingInfo
	f.customPricingInfo = pricing.customPricingInfo

	for mtName, mfMt := range pricing.otherMachineTypes {
		if mt, ok := f.autoprovisionedMachineTypes[mtName]; ok {
			mt.priceInfo = mfMt.priceInfo
			f.autoprovisionedMachineTypes[mtName] = mt
		} else if mt, ok := f.otherMachineTypes[mtName]; ok {
			mt.priceInfo = mfMt.priceInfo
			f.otherMachineTypes[mtName] = mt
		}
	}

	f.precomputeAllMachineTypes()
}

// precomputeAllMachineTypes precomputes data that is frequently used but doesn't change.
func (f *MachineFamily) precomputeAllMachineTypes() {
	f.allMachineTypes = make(map[string]MachineType, len(f.autoprovisionedMachineTypes)+len(f.otherMachineTypes))
	for k, v := range f.autoprovisionedMachineTypes {
		f.allMachineTypes[k] = v
	}
	for k, v := range f.otherMachineTypes {
		f.allMachineTypes[k] = v
	}
}

// DefaultAutoprovisionedBootDiskType returns the default disk type for NAP
func (f MachineFamily) DefaultAutoprovisionedBootDiskType(machineType string) string {
	if val, ok := f.autoprovisionedMachineTypes[machineType]; ok {
		if val.defaultDiskOverride != "" {
			return val.defaultDiskOverride
		}
	}
	return f.defaultDiskType
}

// AutoprovisionedMachineTypes returns predefined autoprovisioned machine types
// as well as custom unknown ones from this family suitable for a given set of constraints.
func (f MachineFamily) AutoprovisionedMachineTypes(constraints Constraints) map[string]MachineType {
	result := make(map[string]MachineType)
	predefinedAutoprovisionedMachineTypes := f.supportedMachineTypes(f.autoprovisionedMachineTypes, constraints)
	explicitlySetCustomMachineTypes := f.explicitlySetCustomMachineTypes(constraints)

	for machineTypeName, machineTypeInfo := range predefinedAutoprovisionedMachineTypes {
		result[machineTypeName] = machineTypeInfo
	}
	for machineTypeName, machineTypeInfo := range explicitlySetCustomMachineTypes {
		result[machineTypeName] = machineTypeInfo
	}

	return result
}

// explicitlySetCustomMachineTypes returns custom theoretically supported machine types from this family suitable for a given set of constraints.
// Those types are taken from ExplicitMachineTypes values in constraints.
func (f MachineFamily) explicitlySetCustomMachineTypes(constraints Constraints) map[string]MachineType {
	if len(constraints.ExplicitMachineTypes) == 0 {
		return map[string]MachineType{}
	}

	validCustomMachineTypes := make(map[string]MachineType)
	for _, machineTypeName := range constraints.ExplicitMachineTypes {
		// Skip if not custom machine type.
		if !gce.IsCustomMachine(machineTypeName) {
			continue
		}
		machineFamilyName, err := gce.GetMachineFamily(machineTypeName)
		if err != nil {
			klog.Warningf("Failed to get machine family name from machine type %q: %v", machineTypeName, err)
			continue
		}
		// Skip if the machine family does not match the machine type.
		if machineFamilyName != f.name {
			continue

		}
		// Some custom types are predefined.
		machineType, found := f.AllMachineTypes(NoConstraints)[machineTypeName]
		if !found {
			machineType, err = ToCustomMachineType(machineTypeName)
			if err != nil {
				klog.Warningf("Failed to get machine type object from machine type name %q: %v", machineTypeName, err)
				continue
			}
		}
		validCustomMachineTypes[machineType.Name] = machineType
	}

	return f.supportedMachineTypes(validCustomMachineTypes, constraints)
}

// AllMachineTypes returns all predefined machine types from this family suitable for a given CPU set of constraints.
// It does not include custom machine types from constraints.ExplicitMachineTypes;
// use AllMachineTypesWithCustom when custom machine types should be included.
func (f MachineFamily) AllMachineTypes(constraints Constraints) map[string]MachineType {
	if f.allMachineTypes == nil {
		if len(f.autoprovisionedMachineTypes) > 0 || len(f.otherMachineTypes) > 0 {
			panic(fmt.Sprintf("MachineFamily %q has nil allMachineTypes but contains %d+%d types. Ensure precomputeAllMachineTypes() is called after initialization.", f.name, len(f.autoprovisionedMachineTypes), len(f.otherMachineTypes)))
		}
	}
	if constraints.isNoConstraints() {
		return f.allMachineTypes
	}

	return f.supportedMachineTypes(f.allMachineTypes, constraints)
}

// AllMachineTypesWithCustom returns predefined machine types as well as custom
// machine types from constraints.ExplicitMachineTypes in this family suitable
// for a given set of constraints.
func (f MachineFamily) AllMachineTypesWithCustom(constraints Constraints) map[string]MachineType {
	machineTypes := f.AllMachineTypes(constraints)
	if len(constraints.ExplicitMachineTypes) == 0 {
		return machineTypes
	}

	// Non-empty ExplicitMachineTypes bypasses the shared f.allMachineTypes map
	// in AllMachineTypes, so machineTypes is a fresh, non-nil map safe to mutate.
	maps.Copy(machineTypes, f.explicitlySetCustomMachineTypes(constraints))
	return machineTypes
}

// SupportedGpuTypes returns gpu types supported by all the machine types in this family
func (f MachineFamily) SupportedGpuTypes() map[string]Gpu {
	return f.supportedGpuTypes
}

func (f MachineFamily) supportedMachineTypes(machineTypes map[string]MachineType, constraints Constraints) map[string]MachineType {
	var result = map[string]MachineType{}
	for _, machineType := range machineTypes {
		if constraints.rejectedByExplicitMachineConstraint(machineType) {
			continue
		}
		supportedPlatforms := f.supportedCpuPlatforms
		if overridePlatforms, found := machineType.cpuPlatformRequirementsOverrides(); found {
			supportedPlatforms = overridePlatforms
		}
		if !supportedPlatforms.validate(constraints.CpuPlatform) {
			continue
		}

		if constraints.GpuType != "" {
			overrideGpuType, found := machineType.gpuOverride()
			if found {
				if overrideGpuType.gpu.Name() != constraints.GpuType {
					continue
				}
			} else if _, found := f.supportedGpuTypes[constraints.GpuType]; !found {
				continue
			}
		}

		if constraints.TpuType != "" {
			if f.supportedTPU == nil || f.supportedTPU.name != constraints.TpuType {
				continue
			}
		}

		if constraints.DiskType != "" {
			if machineType.supportedDisksOverride == nil { // if we didn't override the default for all
				if !f.supportedBootDiskTypes[constraints.DiskType] {
					continue
				}
			} else { // if the defaults are overriden
				if !slices.Contains(*machineType.supportedDisksOverride, constraints.DiskType) {
					continue
				}
			}
		}

		// CVM support validation:
		if constraints.ConfidentialNodeType != "" {
			if !machineType.IsConfidentialNodeTypeSupported(constraints.ConfidentialNodeType) {
				continue
			}
		} else if constraints.ConfidentialNodesRequired {
			if !machineType.IsConfidentialNodesSupported() {
				continue
			}
		}

		result[machineType.Name] = machineType
	}
	return result
}

func (c Constraints) rejectedByExplicitMachineConstraint(machine MachineType) bool {
	if len(c.ExplicitMachineTypes) == 0 {
		return machine.explicitReqOnly && !c.AllExplicitTypesAllowed
	}
	for _, mt := range c.ExplicitMachineTypes {
		if mt == machine.Name {
			return false
		}
	}
	return true
}

// CustomAutoprovisionedMachineTypes returns custom machine types from this family suitable for autoprovisioning for
// a given set of constraints.
func (f MachineFamily) CustomAutoprovisionedMachineTypes(constraints Constraints) map[string]MachineType {
	var result = map[string]MachineType{}
	allTypes := f.AutoprovisionedMachineTypes(constraints)
	for _, machineType := range allTypes {
		if gce.IsCustomMachine(machineType.Name) {
			result[machineType.Name] = machineType
		}
	}
	return result
}

// LargestAutoprovisionedMachineType returns the largest machine type (for a given set of constraints) suitable for autoprovisioning
// from this machine family.
func (f MachineFamily) LargestAutoprovisionedMachineType(constraints Constraints) MachineType {
	return Largest(f.AutoprovisionedMachineTypes(constraints))
}

// LargestMachineType returns the largest machine type (for a given set of constraints) from this machine family.
func (f MachineFamily) LargestMachineType(constraints Constraints) MachineType {
	return Largest(f.AllMachineTypes(constraints))
}

// SystemArchitecture returns the system architecture of the machine family
func (f MachineFamily) SystemArchitecture() gce.SystemArchitecture {
	return f.systemArchitecture
}

// IsAcceleratorSliceSupported returns whether the machine family supports accelerator slice
func (f MachineFamily) IsAcceleratorSliceSupported() bool {
	return f.supportsAcceleratorSlice
}

// IsAcceleRequiresBYOResourcePolicy returns whether the machine family requires BYO resource (workload) policy
func (f MachineFamily) RequiresBYOResourcePolicy() bool {
	return f.supportsAcceleratorSlice
}

// IsGpuAcceleratorSliceSupported returns whether the machine family supports accelerator slice and supports GPU
func (f MachineFamily) IsGpuAcceleratorSliceSupported() bool {
	return f.supportsAcceleratorSlice && len(f.supportedGpuTypes) > 0
}

// IsConfidentialNodeTypeSupported returns whether the machine family supports a given confidential node type
func (f MachineFamily) IsConfidentialNodeTypeSupported(confidentialNodeType string) bool {
	// 1. Check family-level modern configurations
	if f.supportConfidentialNodeTypes != nil && f.supportConfidentialNodeTypes[confidentialNodeType] {
		return true
	}
	// 2. Check family-level legacy configurations (SEV fallback)
	if f.supportConfidentialNodes && confidentialNodeType == labels.SEVConfidentialNodeTypeValue {
		return true
	}
	// 3. Check if any predefined shape in the family explicitly supports it
	for _, mt := range f.AllMachineTypes(NoConstraints) {
		if mt.confidentialNodeCfg != nil && mt.confidentialNodeCfg.supportConfidentialNodeTypes != nil && mt.confidentialNodeCfg.supportConfidentialNodeTypes[confidentialNodeType] {
			return true
		}
	}
	return false
}

// DraComputeDomainAutoDetection returns whether Cluster Autoscaler should try to automatically detect
// if ComputeDomain DRA Devices should be predicted, based on the existence of specific DeviceClasses.
// Details: go/dra-nap-computedomains
func (f MachineFamily) DraComputeDomainAutoDetection() bool {
	return f.draComputeDomainAutoDetection
}

// IsResizable returns whether the machine family is resizable.
func (f MachineFamily) IsResizable() bool {
	return f.resizableConfig != nil
}

// ResizableConfig returns the resizable config for the machine family.
func (f MachineFamily) ResizableConfig() *ResizableMachineFamilyConfig {
	return f.resizableConfig
}

// ThreadsPerCore returns the threads per core for the machine family
func (f MachineFamily) threadsPerCore() int64 {
	if f.nonDefaultThreadsPerCore == nil {
		return DefaultThreadPerCore
	}
	return *f.nonDefaultThreadsPerCore
}
