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
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/dynamicresources"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	ccc_builder "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/gpu"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestA5XAcceleratorSliceNAPWithComputeDomainAndDenseReservation verifies NAP scale-up for an
// A5X 1x72 accelerator slice (18 nodes x 4 nvidia-vr200 GPUs) backed by a DENSE reservation
// sub-block and pods requesting a DRA ComputeDomain channel claim.
func TestA5XAcceleratorSliceNAPWithComputeDomainAndDenseReservation(t *testing.T) {
	cc := ccc_builder.NewComputeClassBuilder("a5x-ccc").
		WithNodePoolAutoCreation(true).
		WithPriorities(v1.Priority{
			MachineType: ptr.To("a5x-highgpu-4g-metal"),
			Gpu:         &v1.GPU{Type: labels.NvidiaVR200, Count: 4, DriverVersion: "default"},
			Placement:   &v1.Placement{PolicyName: "a5x-nvl72-policy"},
			Reservations: &v1.Reservations{
				Affinity: v1.SpecificAffinity,
				Specific: []v1.SpecificReservation{{
					Name:    "a5x-dense-res",
					Project: integration.DefaultProject(),
					Zones:   []string{"us-central1-b"},
					ReservationBlock: &v1.ReservationBlock{
						Name:                "block-1",
						ReservationSubBlock: &v1.ReservationSubBlock{Name: "sub-block-A"},
					},
				}},
			},
		}).
		Build()

	testConfig := integration.NewTestConfig().
		WithExperiments(experiments.ResourcePolicyPullerFlag).
		WithOverrides(
			integration.WithDraEnabled(),
			integration.WithAutoProvisioningEnabled(),
			integration.WithCompactPlacementEnabled(true),
			integration.WithSpecificTypeReservationMatchEnabled(true),
			integration.WithReservationSubBlockDeduplicationEnabled(true),
		).
		WithClusterOverrides(
			integration.WithClusterAutoProvisioningEnabled(),
			integration.WithClusterResourceLimits([]*gke_api_beta.ResourceLimit{
				{ResourceType: "cpu", Maximum: 100000},
				{ResourceType: "memory", Maximum: 100000000},
				{ResourceType: labels.NvidiaVR200, Maximum: 1000},
			}),
		).
		WithCccCrds(cc).
		AddReservation(
			integration.DefaultProject(),
			reservations.NewV1(
				"a5x-dense-res", "us-central1-b",
				reservations.WithMachine("a5x-highgpu-4g-metal"),
				reservations.WithGuestAccelerators(reservations.BuildReservationAccelerators(labels.NvidiaVR200, 4)),
				reservations.WithProject(integration.DefaultProject()),
				reservations.WithAvailableCount(18),
				reservations.WithDeploymentType(string(gke.DeploymentTypeDense)),
			),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		createComputeDomainDeviceClasses(ctx, t, infra)
		infra.Fakes.GceService.WithResourcePolicies(&gceclient.GceResourcePolicy{
			Name:   "a5x-nvl72-policy",
			Status: "READY",
			WorkloadPolicy: gceclient.WorkloadPolicy{
				AcceleratorTopology:     "1x72",
				AcceleratorTopologyMode: "AUTO_CONNECT",
			},
		})
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		var acceleratorTypes []*compute.AcceleratorType
		for _, z := range integration.DefaultZones {
			acceleratorTypes = append(acceleratorTypes, &compute.AcceleratorType{
				Name:                    labels.NvidiaVR200,
				Zone:                    z,
				MaximumCardsPerInstance: 4,
			})
		}
		infra.Fakes.GceService.WithAcceleratorTypes(&compute.AcceleratorTypeList{Items: acceleratorTypes})

		for i := range 18 {
			claimName := fmt.Sprintf("a5x-cd-claim-%d", i)
			createComputeDomainClaim(ctx, t, infra, claimName)
			p := tu.BuildTestPod(fmt.Sprintf("a5x-pod-%d", i), 4000, 16000, tu.MarkUnschedulable(),
				pod.WithCCC("a5x-ccc"),
				pod.WithResource(gpu.ResourceNvidiaGPU, "4", "4"),
				pod.WithToleration(gpu.ResourceNvidiaGPU, apiv1.TolerationOpExists, apiv1.TaintEffectNoSchedule),
				pod.WithTolerationValue(apiv1.LabelArchStable, apiv1.TolerationOpEqual, string(gce.Arm64), apiv1.TaintEffectNoSchedule),
				tu.WithResourceClaim("compute-domain-channel", claimName, ""),
			)
			infra.Fakes.K8s.AddPod(p)
		}

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		nps := infra.Fakes.GkeService.GetAutoprovisionedNodePools()
		require.Len(t, nps, 1, "expected 1 autoprovisioned A5X NVL72 slice node pool")
		np := nps[0]
		assert.Equal(t, "a5x-highgpu-4g-metal", np.Config.MachineType)
		assert.Equal(t, machinetypes.DiskTypeHyperdiskBalanced, np.Config.DiskType)
		require.NotNil(t, np.PlacementPolicy)
		assert.Equal(t, "a5x-nvl72-policy", np.PlacementPolicy.PolicyName)
		require.NotNil(t, np.Config.ReservationAffinity)
		assert.Equal(t, []string{"a5x-dense-res/reservationBlocks/block-1/reservationSubBlocks/sub-block-A"}, np.Config.ReservationAffinity.Values)

		assertReservationInUseCount(t, infra, "a5x-dense-res", 18)

		nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		require.Len(t, nodes.Items, 18)
		assert.Equal(t, string(gce.Arm64), nodes.Items[0].Labels[apiv1.LabelArchStable])
		assert.Equal(t, labels.NvidiaVR200, nodes.Items[0].Labels[labels.GPULabel])
		gpuCap := nodes.Items[0].Status.Capacity[gpu.ResourceNvidiaGPU]
		assert.Equal(t, int64(4), gpuCap.Value())
		cpuCap := nodes.Items[0].Status.Capacity[apiv1.ResourceCPU]
		assert.Equal(t, int64(176), cpuCap.Value())
	})
}

func createComputeDomainDeviceClasses(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) {
	t.Helper()
	classes := []*resourceapi.DeviceClass{
		{
			ObjectMeta: metav1.ObjectMeta{Name: dynamicresources.ComputeDomainChannelDeviceClassName},
			Spec: resourceapi.DeviceClassSpec{
				Selectors: []resourceapi.DeviceSelector{{
					CEL: &resourceapi.CELDeviceSelector{
						Expression: fmt.Sprintf(`device.driver == %q && device.attributes[%q].type == %q`,
							dynamicresources.ComputeDomainDriver, dynamicresources.ComputeDomainDriver, dynamicresources.ComputeDomainChannelDeviceType),
					},
				}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: dynamicresources.ComputeDomainDaemonDeviceClassName},
			Spec: resourceapi.DeviceClassSpec{
				Selectors: []resourceapi.DeviceSelector{{
					CEL: &resourceapi.CELDeviceSelector{
						Expression: fmt.Sprintf(`device.driver == %q && device.attributes[%q].type == %q`,
							dynamicresources.ComputeDomainDriver, dynamicresources.ComputeDomainDriver, dynamicresources.ComputeDomainDaemonDeviceType),
					},
				}},
			},
		},
	}
	for _, dc := range classes {
		_, err := infra.Fakes.KubeClient.ResourceV1().DeviceClasses().Create(ctx, dc, metav1.CreateOptions{})
		require.NoError(t, err)
	}
}

func createComputeDomainClaim(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, name string) {
	t.Helper()
	claim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "compute-domain-channel",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: dynamicresources.ComputeDomainChannelDeviceClassName,
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
					},
				}},
			},
		},
	}
	_, err := infra.Fakes.KubeClient.ResourceV1().ResourceClaims("default").Create(ctx, claim, metav1.CreateOptions{})
	require.NoError(t, err)
}
