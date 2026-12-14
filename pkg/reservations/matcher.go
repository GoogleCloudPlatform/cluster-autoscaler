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

package reservations

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/reservation"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"
)

// notMatchingLogLimit is the maximum number of "not matching" reservation logs
// emitted per single MatchingUnusedReservations call.
const notMatchingLogLimit = 20

const (
	ssdNVME = "NVME"
	ssdSCSI = "SCSI"
)

// bareMetalAcceleratorSuffix is what GCE appends to the accelerator type of aggregate reservations
// that hold bare metal machine types, e.g. "tpu8i-metal".
const bareMetalAcceleratorSuffix = "-metal"

const (
	ZoneNotMatching                          = "zones mismatch, requested %s, reservation at %s"
	MachineTypeNotMatching                   = "machine type mismatch, requested %s, reservation has %s"
	MinCpuPlatformNotMatching                = "min cpu platform mismatch, requested %s, reservation has %s"
	AcceleratorNotMatching                   = "accelerator mismatch, requested %d chips of %s, reservation has %d chips of %s"
	AcceleratorMissing                       = "accelerator mismatch, requested %d chips of %s, but it's missing from reservation"
	AcceleratorNotRequested                  = "accelerator mismatch, reservation has %d chips of %s, but it's not requested"
	LocalSsdNotMatching                      = "local SSD mismatch, requested %d GB %s SSD, reservation has %d GB %s SSD"
	LocalSsdMissing                          = "local SSD mismatch, requested %d GB %s SSD, but it's missing from reservation"
	LocalSsdTypeNotSupported                 = "reservation local SSD interface is not supported: %s"
	TpuRequestNotSupported                   = "requested TPU is not supported: %s"
	MalformedTpuTopology                     = "requested TPU topology is malformed: %s"
	MultiHostTPURequestedSingleHostAvailable = "requested multihost TPU, reservation has singlehost"
	SingleHostTPURequestedMultihostAvailable = "requested singlehost TPU, reservation has multihost"
	TpuAcceleratorMissing                    = "requested TPU accelerator %s, but it's missing from reservation"
	NodeGroupNotConvertibleToMig             = "Nodegroup - %v cannot be converted to MIG"
	TPUShapeMissing                          = "node group has no TPU type (%q) or topology (%q), required to match an aggregate reservation"
	TPUCountInvalid                          = "invalid TPU count %d for machine type %s: %v"
	InstancePropertiesMissing                = "reservation is missing specific reservation instance properties"
)

// MatchingUnusedReservations sums up all the unused reservations that match the given node group
func MatchingUnusedReservations(provider machineConfigProvider, nodegroup cloudprovider.NodeGroup, reservations []*reservation.Reservation, localSSDDiskSizeProvider localssdsize.LocalSSDSizeProvider, allowAggregate bool) int {
	_, availableCount := matchingUnusedReservations(provider, nodegroup, reservations, localSSDDiskSizeProvider, allowAggregate)
	return availableCount
}

func matchingUnusedReservations(provider machineConfigProvider, nodegroup cloudprovider.NodeGroup, reservations []*reservation.Reservation, localSSDDiskSizeProvider localssdsize.LocalSSDSizeProvider, allowAggregate bool) ([]*reservation.Reservation, int) {
	var matched []*reservation.Reservation
	availableCount := 0
	notMatchingLogQuota := klogx.NewLoggingQuota(notMatchingLogLimit)
	for _, rsv := range reservations {
		ok, reasons, nodeShape := reservationMatch(provider, nodegroup, rsv, localSSDDiskSizeProvider, allowAggregate)
		if !ok {
			klogx.V(4).UpTo(notMatchingLogQuota).Infof("Not matching node shape %+v against %v reservation: %q", nodeShape, rsv.Name, reasons)
			continue
		}
		var reservationCount int
		if IsAggregateReservation(rsv) {
			// reservationMatch guarantees nodegroup is a *gke.GkeMig.
			reservationCount = aggregateAvailableNodes(provider, nodegroup.(*gke.GkeMig), rsv)
		} else {
			reservationCount = int(rsv.SpecificReservation.AvailableCount)
		}
		if reservationCount > 0 {
			matched = append(matched, rsv)
		}
		availableCount += reservationCount
		klog.V(4).Infof("Matching reservation found: nodegroup=%s, reservation=%s, availableCount=%d", nodegroup.Id(), rsv.Name, reservationCount)
	}
	klogx.V(4).Over(notMatchingLogQuota).Infof("Not matching nodegroup %s against %d other reservations", nodegroup.Id(), -notMatchingLogQuota.Left())

	if availableCount > 0 {
		klog.V(4).Infof("MatchingUnusedReservations found: nodegroup=%s, availableCount=%d", nodegroup.Id(), availableCount)
	}

	return matched, availableCount
}

// aggregateAvailableNodes returns the number of VMs of the MIG's TPU shape that fit in the
// available chips of a matching aggregate reservation. A TPU slice is provisioned atomically, so
// only whole slices are counted: for multi-host shapes, chips that don't form a full slice don't
// contribute any VMs.
func aggregateAvailableNodes(provider machineConfigProvider, mig *gke.GkeMig, rsv *reservation.Reservation) int {
	mcp := provider.MachineConfigProvider()
	chipsPerVM, err := mcp.GetTpuCountForMachineType(mig.Spec().MachineType)
	if err != nil || chipsPerVM <= 0 {
		return 0
	}
	chipsPerSlice, err := mcp.NumChipsFromTopology(mig.Spec().TpuTopology)
	if err != nil || chipsPerSlice < chipsPerVM {
		return 0
	}
	var availableChips int64
	for _, res := range rsv.AggregateReservation.AvailableResources {
		availableChips += res.AcceleratorCount
	}
	vmsPerSlice := chipsPerSlice / chipsPerVM
	return int(availableChips / chipsPerSlice * vmsPerSlice)
}

// reservationMatch checks if the nodegroup matches reservation.
// https://cloud.google.com/compute/docs/instances/reservations-overview#vm-properties
func reservationMatch(provider machineConfigProvider, nodegroup cloudprovider.NodeGroup, rsv *reservation.Reservation, localSSDDiskSizeProvider localssdsize.LocalSSDSizeProvider, allowAggregate bool) (bool, []string, NodeShape) {
	mig, ok := nodegroup.(*gke.GkeMig)

	if !ok {
		reason := fmt.Sprintf(NodeGroupNotConvertibleToMig, nodegroup.Debug(context.TODO()))
		klog.Error(reason)
		return false, []string{reason}, NodeShape{}
	}

	nodeShape := NodeShape{
		MachineType:    mig.Spec().MachineType,
		MinCpuPlatform: mig.Spec().MinCpuPlatform,
		Accelerators:   map[string]machinetypes.PhysicalGpuCount{},
		LocalSSDSizes:  map[string]int64{},
		Zone:           mig.GceRef().Zone,
	}

	if ok, reason := gceclient.IsReservationUsable(rsv, allowAggregate); !ok {
		return false, []string{string(reason)}, nodeShape
	}

	if ok, reason := mig.IsReservationCompatible(rsv); !ok {
		return false, []string{reason}, nodeShape
	}

	if IsAggregateReservation(rsv) {
		reasons := aggregateReservationNoMatchReasons(provider, mig, rsv, nodeShape.Zone)
		return len(reasons) == 0, reasons, nodeShape
	}

	for _, a := range mig.Spec().Accelerators {
		nodeShape.Accelerators[a.AcceleratorType] = machinetypes.PhysicalGpuCount(a.AcceleratorCount)
	}

	localSSDSizeInGiB := int64(localSSDDiskSizeProvider.SSDSizeInGiB(nodeShape.MachineType))
	nodeShape.LocalSSDSizes[ssdSCSI] = int64(mig.GetSCSILLocalSSDCount()) * localSSDSizeInGiB
	nodeShape.LocalSSDSizes[ssdNVME] = int64(mig.GetNVMELocalSSDCount()) * localSSDSizeInGiB

	reasons := MatchSpecificReservationShapeWithReasons(provider, rsv, nodeShape, true)
	return len(reasons) == 0, reasons, nodeShape
}

type NodeShape struct {
	MachineType    string
	MinCpuPlatform string
	LocalSSDSizes  map[string]int64
	Accelerators   map[string]machinetypes.PhysicalGpuCount
	Zone           string
}

// MatchSpecificReservationShape determines whether reservation matches specific machine shape including accelerator and local SSD including reasoning when they don't match.
func MatchSpecificReservationShapeWithReasons(provider machineConfigProvider, rsv *reservation.Reservation, nodeShape NodeShape, acceleratorStrictRequests bool) []string {
	if rsv.SpecificReservation == nil || rsv.SpecificReservation.InstanceProperties == nil {
		return []string{InstancePropertiesMissing}
	}
	ip := rsv.SpecificReservation.InstanceProperties

	var noMatchReasons []string

	// Compare Zone.
	if rsvZone := gceclient.GetReservationZone(rsv); nodeShape.Zone != rsvZone {
		noMatchReasons = append(noMatchReasons, fmt.Sprintf(ZoneNotMatching, nodeShape.Zone, rsvZone))
	}

	// Compare Machine Type.
	if nodeShape.MachineType != ip.MachineType {
		noMatchReasons = append(noMatchReasons, fmt.Sprintf(MachineTypeNotMatching, nodeShape.MachineType, ip.MachineType))
	}

	// Compare Minimum CPU platform.
	instanceMinCPUPlatform := provider.MachineConfigProvider().GetOrDefaultMinCPUPlatform(nodeShape.MachineType, nodeShape.MinCpuPlatform)
	rsvMinCPUPlatform := provider.MachineConfigProvider().GetOrDefaultMinCPUPlatform(nodeShape.MachineType, ip.MinCPUPlatform)
	if instanceMinCPUPlatform != rsvMinCPUPlatform {
		noMatchReasons = append(noMatchReasons, fmt.Sprintf(MinCpuPlatformNotMatching, instanceMinCPUPlatform, rsvMinCPUPlatform))
	}

	// Compare GPU type and count.
	rsvAccelerators := map[string]machinetypes.PhysicalGpuCount{}
	for _, ga := range ip.GuestAccelerators {
		rsvAccelerators[ga.AcceleratorType] = machinetypes.PhysicalGpuCount(ga.AcceleratorCount)
	}

	for acceleratorType, acceleratorCount := range nodeShape.Accelerators {
		rsvAcceleratorCount, acceleratorAvailable := rsvAccelerators[acceleratorType]
		if !acceleratorAvailable {
			noMatchReasons = append(noMatchReasons, fmt.Sprintf(AcceleratorMissing, acceleratorCount, acceleratorType))
			continue
		}

		if rsvAcceleratorCount != acceleratorCount {
			noMatchReasons = append(noMatchReasons, fmt.Sprintf(AcceleratorNotMatching, acceleratorCount, acceleratorType, rsvAcceleratorCount, acceleratorType))
		}
	}

	// If strict matching enabled - verify that all the resources present in reservation were requested by the node shape
	if acceleratorStrictRequests {
		for acceleratorType, rsvAcceleratorCount := range rsvAccelerators {
			_, acceleratorRequested := nodeShape.Accelerators[acceleratorType]
			if !acceleratorRequested {
				noMatchReasons = append(noMatchReasons, fmt.Sprintf(AcceleratorNotRequested, rsvAcceleratorCount, acceleratorType))
			}
		}
	}

	// Compare Local SSD type and count.
	for localSSDInterface, localSSDSize := range nodeShape.LocalSSDSizes {
		// Size of zero indicates that there's no local SSD
		if localSSDSize == 0 {
			continue
		}

		rsvLocalSSDSize := getTotalLocalSSDSize(ip, localSSDInterface)
		if rsvLocalSSDSize == 0 {
			noMatchReasons = append(noMatchReasons, fmt.Sprintf(LocalSsdMissing, localSSDSize, localSSDInterface))
			continue
		}

		if localSSDSize != rsvLocalSSDSize {
			noMatchReasons = append(noMatchReasons, fmt.Sprintf(LocalSsdNotMatching, localSSDSize, localSSDInterface, rsvLocalSSDSize, localSSDInterface))
		}
	}

	// Prevent usage of unsupported local SSD interfaces
	for _, ssd := range ip.LocalSSDs {
		if ssd.Interface != ssdNVME && ssd.Interface != ssdSCSI {
			noMatchReasons = append(noMatchReasons, fmt.Sprintf(LocalSsdTypeNotSupported, ssd.Interface))
		}
	}

	return noMatchReasons
}

type machineConfigProvider interface {
	MachineConfigProvider() *machinetypes.MachineConfigProvider
}

// aggregateReservationNoMatchReasons returns the reasons an aggregate reservation doesn't match
// the TPU shape of the MIG in migZone. Returns nil if it matches.
func aggregateReservationNoMatchReasons(provider machineConfigProvider, mig *gke.GkeMig, rsv *reservation.Reservation, migZone string) []string {
	if rsvZone := gceclient.GetReservationZone(rsv); migZone != rsvZone {
		return []string{fmt.Sprintf(ZoneNotMatching, migZone, rsvZone)}
	}
	tpuType, tpuTopology := mig.Spec().TpuType, mig.Spec().TpuTopology
	if tpuType == "" || tpuTopology == "" {
		return []string{fmt.Sprintf(TPUShapeMissing, tpuType, tpuTopology)}
	}
	tpuCount, err := provider.MachineConfigProvider().GetTpuCountForMachineType(mig.Spec().MachineType)
	if err != nil || tpuCount <= 0 {
		return []string{fmt.Sprintf(TPUCountInvalid, tpuCount, mig.Spec().MachineType, err)}
	}
	return MatchAggregateReservationShapeWithReasons(provider, rsv, tpuType, tpuTopology, tpuCount, mig.Spec().MachineType)
}

// MatchAggregateReservationShapeWithReasons determines whether aggregate reservation is matching
// a given TPU shape while including reasoning when they don't match.
//
// machineType is the machine type that would consume the reservation. If it's empty or doesn't
// belong to a family of tpuType, every machine type with tpuCount chips in the families of
// tpuType is considered; a family where none has that many chips is considered with all its
// machine types.
func MatchAggregateReservationShapeWithReasons(provider machineConfigProvider, rsv *reservation.Reservation, tpuType string, tpuTopology string, tpuCount int64, machineType string) []string {
	tpuRequest := fmt.Sprintf("{%s, %s, %d}", tpuType, tpuTopology, tpuCount)
	if !IsAggregateReservation(rsv) {
		return []string{fmt.Sprintf(TpuAcceleratorMissing, tpuRequest)}
	}

	agg := rsv.AggregateReservation
	if agg.WorkloadType == tpu.WorkloadTypeBatch || agg.WorkloadType == tpu.WorkloadTypeServing {
		isMultihost, err := provider.MachineConfigProvider().IsMultiHostTpuPodslice(tpuType, tpuTopology, tpuCount)
		if err != nil {
			klog.V(5).Infof("Failed to determine TPU topology: %v", err)
			return []string{fmt.Sprintf(TpuRequestNotSupported, tpuRequest)}
		}

		isBatchRsv := rsv.AggregateReservation.WorkloadType == tpu.WorkloadTypeBatch
		if isMultihost && !isBatchRsv {
			return []string{MultiHostTPURequestedSingleHostAvailable}
		}

		if !isMultihost && isBatchRsv {
			return []string{SingleHostTPURequestedMultihostAvailable}
		}
	}

	tpuFamilies := provider.MachineConfigProvider().MachineFamiliesForTPUType(tpuType)
	if !slices.ContainsFunc(tpuFamilies, func(family machinetypes.MachineFamily) bool {
		_, found := family.AllMachineTypes(machinetypes.NoConstraints)[machineType]
		return found
	}) {
		// A machine type from outside the families of tpuType can't tell which accelerator name applies.
		machineType = ""
	}
	chipsRequired, err := provider.MachineConfigProvider().NumChipsFromTopology(tpuTopology)
	if err != nil {
		klog.V(5).Infof("Failed to determine amount of chips required for TPU topology (%s): %v", tpuTopology, err)
		return []string{fmt.Sprintf(MalformedTpuTopology, tpuTopology)}
	}

	// Match against the total reserved resources rather than the currently available ones: this
	// checks whether the reservation can ever host the requested slice, not whether it has free
	// capacity right now. A reservation fully consumed by the slices it was meant for (e.g. by a
	// ComputeClass minimum capacity covering the whole reservation) is still compatible.
	resources := agg.ReservedResources
	checkChipCount := true
	if len(resources) == 0 {
		// Reservations returned only by ListConsumableReservations don't report reserved
		// resources. Available resources can only prove that a slice fits, never that it
		// doesn't (the reservation may be partially consumed), so only the machine family
		// is verified.
		resources = agg.AvailableResources
		checkChipCount = false
	}

	for _, resource := range resources {
		rsvMachineFamily, ok := tpu.GetTpuMachineFamilyFromUrl(resource.AcceleratorType)
		if !ok {
			klog.V(5).Infof("Unable to get TPU machine family for accelerator URL: %s", resource.AcceleratorType)
			continue
		}

		if !slices.ContainsFunc(tpuFamilies, func(family machinetypes.MachineFamily) bool {
			names := aggregateAcceleratorNames(provider.MachineConfigProvider(), family, machineType, tpuCount)
			return slices.Contains(names, rsvMachineFamily)
		}) {
			continue
		}

		if checkChipCount && chipsRequired > resource.AcceleratorCount {
			continue
		}

		return nil
	}

	return []string{fmt.Sprintf(TpuAcceleratorMissing, tpuRequest)}
}

// aggregateAcceleratorNames returns the accelerator type names that aggregate reservations of
// family report: the family name for VM machine types, and the family name with a "-metal" suffix
// for bare metal ones, unless the name already has it.
//
// If machineType is set, only that machine type counts, and no name is returned for a family that
// doesn't have it. Otherwise the machine types of family with tpuCount chips count, or all of
// them if none has that many chips.
func aggregateAcceleratorNames(mcp *machinetypes.MachineConfigProvider, family machinetypes.MachineFamily, machineType string, tpuCount int64) []string {
	name := family.Name()
	bareMetalName := name
	if !strings.HasSuffix(name, bareMetalAcceleratorSuffix) {
		bareMetalName = name + bareMetalAcceleratorSuffix
	}
	machineTypes := family.AllMachineTypes(machinetypes.NoConstraints)
	if machineType != "" {
		if _, found := machineTypes[machineType]; !found {
			return nil
		}
		if machinetypes.IsBareMetal(machineType) {
			return []string{bareMetalName}
		}
		return []string{name}
	}

	var hasBareMetal, hasVM bool
	record := func(candidate string) {
		if machinetypes.IsBareMetal(candidate) {
			hasBareMetal = true
		} else {
			hasVM = true
		}
	}
	for candidate := range machineTypes {
		if count, err := mcp.GetTpuCountForMachineType(candidate); err != nil || count != tpuCount {
			continue
		}
		record(candidate)
	}
	if !hasBareMetal && !hasVM {
		// No machine type has tpuCount chips, e.g. because tpuCount is 0: a ComputeClass rule can
		// leave the chip count unset.
		for candidate := range machineTypes {
			record(candidate)
		}
	}
	switch {
	case !hasBareMetal:
		return []string{name}
	case hasVM && bareMetalName != name:
		return []string{name, bareMetalName}
	default:
		return []string{bareMetalName}
	}
}
