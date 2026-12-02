/*
Copyright 2026 Google LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ccc_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/api/compute/v1"
	k8sapimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status/validator/conditions"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

// TestCCCAggregateReservationStatus verifies that a ComputeClass targeting a TPU aggregate
// reservation is reported as misconfigured only when the reservation can never host the requested
// slice, and not when the reservation is consumed by the slices it was meant for (e.g. by a
// ComputeClass minimum capacity covering the whole reservation).
func TestCCCAggregateReservationStatus(t *testing.T) {
	const (
		project = "test-project"
		zone    = "us-central1-b"
		rsvName = "tpu-aggregate"
		// tpu7x 4x4x4 slice: 64 chips, 16 hosts with 4 chips each.
		tpuType     = "tpu7x"
		tpuTopology = "4x4x4"
		sliceChips  = 64
	)

	testCases := []struct {
		name string
		// acceleratorFamily is the accelerator type of the reservation.
		acceleratorFamily string
		reservedChips     int64
		inUseChips        int64
		// wantMisconfigReason is the expected CrdMisconfigured reason, "" if healthy.
		wantMisconfigReason string
	}{
		{
			name:              "unused_reservation",
			acceleratorFamily: tpuType,
			reservedChips:     2 * sliceChips,
		},
		{
			name:              "fully_consumed_reservation",
			acceleratorFamily: tpuType,
			reservedChips:     2 * sliceChips,
			inUseChips:        2 * sliceChips,
		},
		{
			// E.g. a few degraded hosts left unused: not enough for another slice.
			name:              "less_than_a_slice_available",
			acceleratorFamily: tpuType,
			reservedChips:     2 * sliceChips,
			inUseChips:        sliceChips + 12,
		},
		{
			name:                "reservation_smaller_than_a_slice",
			acceleratorFamily:   tpuType,
			reservedChips:       sliceChips / 2,
			wantMisconfigReason: conditions.ReservationUnusableReason,
		},
		{
			name:                "different_tpu_family",
			acceleratorFamily:   "ct6e",
			reservedChips:       2 * sliceChips,
			wantMisconfigReason: conditions.ReservationUnusableReason,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cccName := "tpu-ccc"
			crdObj := ccc.NewComputeClassBuilder(cccName).
				WithNapEnabled().
				WithPriorities(v1.Priority{
					MachineFamily: ptr.To(tpuType),
					Tpu: &v1.TPU{
						Type:     tpuType,
						Count:    4,
						Topology: tpuTopology,
					},
					Reservations: &v1.Reservations{
						Affinity: v1.SpecificAffinity,
						Specific: []v1.SpecificReservation{{
							Name:    rsvName,
							Project: project,
						}},
					},
				}).
				Build()

			rsv := reservations.NewV1(rsvName, zone, reservations.WithProject(project))
			rsv.SpecificReservation = nil
			acceleratorType := fmt.Sprintf("projects/%s/zones/%s/acceleratorTypes/%s", project, zone, tc.acceleratorFamily)
			rsv.AggregateReservation = &compute.AllocationAggregateReservation{
				WorkloadType:      tpu.WorkloadTypeBatch,
				ReservedResources: []*compute.AllocationAggregateReservationReservedResourceInfo{chips(acceleratorType, tc.reservedChips)},
				InUseResources:    []*compute.AllocationAggregateReservationReservedResourceInfo{chips(acceleratorType, tc.inUseChips)},
			}

			testConfig := integration.NewTestConfig().
				WithNodePools(integration.DefaultNodePool()).
				WithCccCrds(crdObj).
				AddReservation(project, rsv).
				WithOverrides(
					integration.WithEnhancedCrdStatusReporting(false),
					integration.WithCccNodeAutoprovisioningEnabled(),
				)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				infra := integration.SetupInfrastructure(ctx, t)

				autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
				assert.NoError(t, err)
				defer integration_synctest.TearDown(cancel)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)

				updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, cccName, metav1.GetOptions{})
				assert.NoError(t, err)
				conds := updatedCCC.Status.Conditions

				misconfigCond := k8sapimeta.FindStatusCondition(conds, conditions.CrdMisconfiguredCondition)
				healthCond := k8sapimeta.FindStatusCondition(conds, conditions.HealthCondition)
				if !assert.NotNil(t, healthCond, "Health condition should be present") {
					return
				}
				if tc.wantMisconfigReason == "" {
					assert.Nil(t, misconfigCond, "unexpected CrdMisconfigured condition: %+v", misconfigCond)
					assert.Equal(t, metav1.ConditionTrue, healthCond.Status)
					return
				}
				if assert.NotNil(t, misconfigCond, "CrdMisconfigured condition should be present") {
					assert.Equal(t, metav1.ConditionTrue, misconfigCond.Status)
					assert.Equal(t, tc.wantMisconfigReason, misconfigCond.Reason)
				}
				assert.Equal(t, metav1.ConditionFalse, healthCond.Status)
			})
		})
	}
}

// chips returns an aggregate reservation resource entry of count accelerators of acceleratorType.
func chips(acceleratorType string, count int64) *compute.AllocationAggregateReservationReservedResourceInfo {
	return &compute.AllocationAggregateReservationReservedResourceInfo{
		Accelerator: &compute.AllocationAggregateReservationReservedResourceInfoAccelerator{
			AcceleratorType:  acceleratorType,
			AcceleratorCount: count,
		},
	}
}
