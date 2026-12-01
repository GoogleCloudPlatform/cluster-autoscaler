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

package inmemory

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gcev1 "google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gceinternal "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestStorageNodeAffinityScopingStandardCluster verifies end-to-end scale-up on
// a Standard cluster with E4OnManagedNodes and AutopilotE4Stateful enabled:
//  1. A plain Standard PVC pod scales up a custom machine type node pool whose
//     nodes lack disk-type.gke.io/* labels (b/576630747).
//  2. Alongside it, Autopilot-managed general-purpose ComputeClass pods
//     (both On-Demand autopilot and Spot autopilot-spot) still receive
//     disk-type.gke.io/pd-balanced=true filtering so CA avoids E4 pools that
//     only support Hyperdisk and scales/provisions PD-compatible pools instead.
func TestStorageNodeAffinityScopingStandardCluster(t *testing.T) {
	const (
		zone               = "us-central1-a"
		customPoolName     = "custom-e2-pool"
		customMachineType  = "e2-custom-4-16384"
		autopilotE4Pool    = "autopilot-e4-pool"
		autopilotE2Pool    = "autopilot-e2-pool"
		spotE4Pool         = "autopilot-spot-e4-pool"
		spotE2Pool         = "autopilot-spot-e2-pool"
		pdStorageClassName = "standard-rwo"
	)

	customPool := integration.DefaultNodePoolBuilder(customPoolName).
		WithMachineType(customMachineType).
		WithLocations(zone).
		WithSize(0).
		WithMax(3).
		WithLabel("test-pool", "custom").
		WithTaints(&gke_api_beta.NodeTaint{Key: "test-pool", Value: "custom", Effect: "NO_SCHEDULE"}).
		Build()

	// Existing Autopilot-managed E4 pools (Hyperdisk-only) and E2 pools (PD-capable).
	// With AutopilotE4PrioritizationMinCAVersionFlag enabled, E4 is prioritized ahead
	// of E2 in general-purpose ComputeClass rules; disk-type.gke.io/pd-balanced=true
	// injection forces CA to skip the E4 pools and scale the PD-capable E2 pools.
	apE4Pool := integration.EmptyNodePool(autopilotE4Pool).
		WithMachineType("e4-standard-4").
		WithLocations(zone).
		WithMax(3).
		WithCCCLabel("autopilot").
		WithCCCTaint("autopilot").
		WithLabel(gkelabels.ManagedNodeLabel, "true").
		WithLabel(gkelabels.SupportedDiskTypeKey("hyperdisk-balanced"), "true").
		Build()

	apE2Pool := integration.EmptyNodePool(autopilotE2Pool).
		WithMachineType("e2-standard-4").
		WithLocations(zone).
		WithMax(3).
		WithCCCLabel("autopilot").
		WithCCCTaint("autopilot").
		WithLabel(gkelabels.ManagedNodeLabel, "true").
		WithLabel(gkelabels.SupportedDiskTypeKey("pd-balanced"), "true").
		Build()

	apSpotE4Pool := integration.EmptyNodePool(spotE4Pool).
		WithMachineType("e4-standard-4").
		WithLocations(zone).
		WithMax(3).
		WithCCCLabel("autopilot-spot").
		WithCCCTaint("autopilot-spot").
		WithSpot().
		WithLabel(gkelabels.ManagedNodeLabel, "true").
		WithLabel(gkelabels.SupportedDiskTypeKey("hyperdisk-balanced"), "true").
		Build()

	apSpotE2Pool := integration.EmptyNodePool(spotE2Pool).
		WithMachineType("e2-standard-4").
		WithLocations(zone).
		WithMax(3).
		WithCCCLabel("autopilot-spot").
		WithCCCTaint("autopilot-spot").
		WithSpot().
		WithLabel(gkelabels.ManagedNodeLabel, "true").
		WithLabel(gkelabels.SupportedDiskTypeKey("pd-balanced"), "true").
		Build()

	autopilotCC := ccc.NewComputeClassBuilder("autopilot").
		WithAutopilot(true).
		WithNapEnabled().
		WithPriorities(v1.Priority{
			PodFamily: ptr.To(rules.GeneralPurposePodFamily),
		}).
		Build()

	autopilotSpotCC := ccc.NewComputeClassBuilder("autopilot-spot").
		WithAutopilot(true).
		WithNapEnabled().
		WithPriorities(v1.Priority{
			PodFamily: ptr.To(rules.GeneralPurposePodFamily),
			Spot:      ptr.To(true),
		}).
		Build()

	testConfig := integration.NewTestConfig().
		WithOverrides(
			func(o *options.AutoscalingOptions) *options.AutoscalingOptions {
				o.MachineSerenityLabelsEnabled = true
				o.E4OnManagedNodesEnabled = true
				return o
			},
		).
		WithExperimentOverrides(nil, map[string]string{
			experiments.AutopilotE4MinVersionFlag:                 "0.0.0",
			experiments.AutopilotE4StatefulMinCAVersionFlag:       "0.0.0",
			experiments.AutopilotE4PrioritizationMinCAVersionFlag: "0.0.0",
			experiments.E4OnManagedNodesMinCAVersionFlag:          "0.0.0",
		}).
		WithClusterOverrides(
			integration.WithClusterZones(zone),
		).
		WithNodePools(customPool, apE4Pool, apE2Pool, apSpotE4Pool, apSpotE2Pool).
		WithCccCrds(autopilotCC, autopilotSpotCC)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)

		_, err := infra.Fakes.KubeClient.StorageV1().StorageClasses().Create(ctx, &storagev1.StorageClass{
			ObjectMeta:        metav1.ObjectMeta{Name: pdStorageClassName},
			Provisioner:       "pd.csi.storage.gke.io",
			Parameters:        map[string]string{"type": "pd-balanced"},
			VolumeBindingMode: ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		for _, pvcName := range []string{"std-pd-pvc", "ap-pd-pvc", "ap-spot-pd-pvc"} {
			_, err := infra.Fakes.KubeClient.CoreV1().PersistentVolumeClaims("default").Create(ctx, &apiv1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: "default"},
				Spec: apiv1.PersistentVolumeClaimSpec{
					StorageClassName: ptr.To(pdStorageClassName),
				},
			}, metav1.CreateOptions{})
			require.NoError(t, err)
		}

		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)
		// Start and sync the fake scheduler's InformerFactory so VolumeBinding sees the StorageClass and PVCs.
		infra.Fakes.InformerFactory.Start(ctx.Done())
		infra.Fakes.InformerFactory.WaitForCacheSync(ctx.Done())

		// Verify StorageNodeAffinityPodListProcessor gating is actually active in this cluster.
		cp, ok := autoscaler.CloudProvider.(processors.ProcessorsCloudProvider)
		require.True(t, ok, "expected CloudProvider to implement ProcessorsCloudProvider")
		require.True(t, cp.IsMachineSerenityLabelsEnabled(), "expected MachineSerenityLabelsEnabled to be true")
		require.True(t, cp.IsE4StatefulEnabledInAutopilot(), "expected IsE4StatefulEnabledInAutopilot to be true")

		infra.Fakes.GceService.AddCustomMachineType(&gcev1.MachineType{
			Name:      customMachineType,
			GuestCpus: 4,
			MemoryMb:  16384,
			Zone:      zone,
		})

		// Seed 1 running node in the custom machine type pool (matching the 1->N
		// scale-up path where CA uses the real existing node lacking serenity labels).
		customMigRef := gceinternal.GceRef{
			Project: "test-project",
			Zone:    zone,
			Name:    customPoolName,
		}
		require.NoError(t, infra.Fakes.GceService.ResizeMig(ctx, customMigRef, 1))
		time.Sleep(10 * time.Minute)

		// Verify the initial custom machine type node lacks disk-type.gke.io/* labels,
		// and occupy it so the incoming Standard PVC pod must trigger 1->2 scale-up.
		initialNodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		require.Len(t, initialNodes.Items, 1)
		for k := range initialNodes.Items[0].Labels {
			assert.False(t, strings.HasPrefix(k, gkelabels.SupportedDiskTypeLabelPrefix),
				"expected custom machine type node to lack serenity disk labels, found %q", k)
		}

		fillerPod := tu.BuildTestPod("custom-filler", 2500, 2000,
			pod.WithNodeSelector(map[string]string{"test-pool": "custom"}),
			pod.WithTolerations(apiv1.Toleration{Key: "test-pool", Operator: apiv1.TolerationOpEqual, Value: "custom", Effect: apiv1.TaintEffectNoSchedule}),
		)
		infra.Fakes.K8s.AddPod(fillerPod)
		infra.Fakes.RunScheduler(ctx, t)

		withPVC := func(pvcName string) func(*apiv1.Pod) {
			return func(p *apiv1.Pod) {
				p.Spec.Volumes = append(p.Spec.Volumes, apiv1.Volume{
					Name: "data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
					},
				})
			}
		}

		// 1. Plain Standard PVC pod targeting the custom machine type pool (no ComputeClass).
		stdPod := tu.BuildTestPod("std-pd-pod", 2500, 2000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{"test-pool": "custom"}),
			pod.WithTolerations(apiv1.Toleration{Key: "test-pool", Operator: apiv1.TolerationOpEqual, Value: "custom", Effect: apiv1.TaintEffectNoSchedule}),
			withPVC("std-pd-pvc"),
		)
		// 2. Autopilot ComputeClass PVC pod (must get pd-balanced filtering and avoid E4).
		apPod := tu.BuildTestPod("ap-pd-pod", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{gkelabels.ComputeClassLabel: "autopilot"}),
			pod.WithTolerations(apiv1.Toleration{Key: gkelabels.ComputeClassLabel, Operator: apiv1.TolerationOpEqual, Value: "autopilot", Effect: apiv1.TaintEffectNoSchedule}),
			withPVC("ap-pd-pvc"),
		)
		// 3. Autopilot Spot ComputeClass PVC pod (must also get pd-balanced filtering and avoid E4 Spot).
		apSpotPod := tu.BuildTestPod("ap-spot-pd-pod", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{
				gkelabels.ComputeClassLabel: "autopilot-spot",
				gkelabels.SpotLabel:         gkelabels.PreemptionValue,
			}),
			pod.WithTolerations(apiv1.Toleration{Key: gkelabels.ComputeClassLabel, Operator: apiv1.TolerationOpEqual, Value: "autopilot-spot", Effect: apiv1.TaintEffectNoSchedule}),
			withPVC("ap-spot-pd-pvc"),
		)

		infra.Fakes.K8s.AddPod(stdPod)
		infra.Fakes.K8s.AddPod(apPod)
		infra.Fakes.K8s.AddPod(apSpotPod)

		// Run CA loops (one per pod shard: custom, autopilot, autopilot-spot) and schedule pods onto scaled-up nodes.
		for i := 0; i < 3; i++ {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 15*time.Second)
			infra.Fakes.RunScheduler(ctx, t)
		}

		// Plain Standard pod must have triggered 1->2 scale-up on the custom machine type pool.
		gotStdPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, stdPod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Contains(t, gotStdPod.Spec.NodeName, customPoolName,
			"expected plain Standard PVC pod to scale up and schedule on custom machine type pool")

		// Autopilot ComputeClass pod must avoid the Hyperdisk-only E4 pool and scale the PD-capable E2 pool.
		gotApPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, apPod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Contains(t, gotApPod.Spec.NodeName, autopilotE2Pool,
			"expected autopilot ComputeClass PD pod to avoid E4 pool and schedule on PD-capable E2 pool")

		// Autopilot Spot ComputeClass pod must also avoid the Hyperdisk-only E4 Spot pool.
		gotApSpotPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, apSpotPod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Contains(t, gotApSpotPod.Spec.NodeName, spotE2Pool,
			"expected autopilot-spot ComputeClass PD pod to avoid E4 Spot pool and schedule on PD-capable E2 Spot pool")

		// Verify custom-e2-pool scaled 1->2 and neither E4 pool was scaled up.
		nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		customPoolNodes := 0
		for _, n := range nodes.Items {
			if strings.Contains(n.Name, customPoolName) {
				customPoolNodes++
			}
			assert.NotContains(t, n.Name, autopilotE4Pool, "expected Hyperdisk-only E4 pool not to scale up for PD pod")
			assert.NotContains(t, n.Name, spotE4Pool, "expected Hyperdisk-only E4 Spot pool not to scale up for PD pod")
		}
		assert.Equal(t, 2, customPoolNodes, "expected custom machine type pool to scale up from 1 to 2 nodes")
	})
}
