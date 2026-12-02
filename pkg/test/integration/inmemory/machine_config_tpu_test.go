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
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	ct5lpFamily  = "ct5lp"
	ct5lpTPUType = labels.TpuV5LitePodsliceValue
	// ct5lp4tMachineType has 4 TPU chips in a 2x2 single-host topology.
	ct5lp4tMachineType = "ct5lp-hightpu-4t"
	ct5lp4tChips       = "4"
)

// TestMachineConfigTPU_NAPScaleUp verifies that NAP provisions TPU node pools
// for a TPU family that is also described by a MachineConfig CR.
//
// With the usage policy unset, the CR replaces the hard-coded ct5lp family; with
// the Legacy usage policy, the CR is ignored and the hard-coded family is used.
// The CR mirrors the hard-coded family, so NAP creates the same node pool in both
// cases: one node for a single-host 2x2 TPU pod, and four nodes for a 4x4
// multi-host TPU slice, since each ct5lp-hightpu-4t node has 4 of the 16 chips.
func TestMachineConfigTPU_NAPScaleUp(t *testing.T) {
	testCases := []struct {
		name             string
		usagePolicy      *mcv1.UsagePolicy
		topology         string
		podCount         int
		wantConfigSource machinetypes.ConfigSource
		wantNodeCount    int64
	}{
		{
			name:             "SingleHost_Dynamic",
			topology:         "2x2",
			podCount:         1,
			wantConfigSource: machinetypes.ConfigSourceDynamic,
			wantNodeCount:    1,
		},
		{
			name:             "SingleHost_Legacy",
			usagePolicy:      &mcv1.UsagePolicy{Mode: ptr.To(mcv1.UsagePolicyModeLegacy)},
			topology:         "2x2",
			podCount:         1,
			wantConfigSource: machinetypes.ConfigSourceHardcoded,
			wantNodeCount:    1,
		},
		{
			name:             "MultiHost_Dynamic",
			topology:         "4x4",
			podCount:         4,
			wantConfigSource: machinetypes.ConfigSourceDynamic,
			wantNodeCount:    4,
		},
		{
			name:             "MultiHost_Legacy",
			usagePolicy:      &mcv1.UsagePolicy{Mode: ptr.To(mcv1.UsagePolicyModeLegacy)},
			topology:         "4x4",
			podCount:         4,
			wantConfigSource: machinetypes.ConfigSourceHardcoded,
			wantNodeCount:    4,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testConfig := integration.NewTestConfig().
				WithMachineConfigEnabled().
				WithExperiments(
					experiments.SimshipAutomationApplyCRDMinCAVersionFlag,
					experiments.SimshipAutomationApplyCRDEnabledFlag,
					experiments.SimshipAutomationBigRedButtonFlag,
				).
				WithOverrides(integration.WithAutoProvisioningEnabled()).
				WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithClusterResourceLimits([]*container.ResourceLimit{
						{ResourceType: "cpu", Maximum: 1000},
						{ResourceType: "memory", Maximum: 10000000},
						{ResourceType: ct5lpTPUType, Maximum: 100},
					}),
				)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				if _, err := infra.Fakes.MccClient.CloudV1().MachineConfigs().Create(ctx, ct5lpMachineConfig(tc.usagePolicy), metav1.CreateOptions{}); err != nil {
					t.Fatalf("MachineConfigs().Create(%q) failed: %v", ct5lpFamily, err)
				}
				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				var pods []*apiv1.Pod
				for i := range tc.podCount {
					p := test.BuildTestPod(fmt.Sprintf("tpu-pod-%d", i), 1000, 1000, test.MarkUnschedulable(),
						pod.WithTPU(ct5lpTPUType, tc.topology, ct5lp4tChips),
					)
					infra.Fakes.K8s.AddPod(p)
					pods = append(pods, p)
				}

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				// The CR mirrors the hard-coded family, so only the source metric tells whether
				// ct5lp was served from the CR or from the hard-coded family.
				sourceInfo, err := metrics.GetMachineConfigSourceInfoValueForTest(ct5lpFamily, string(tc.wantConfigSource))
				if err != nil {
					t.Fatalf("GetMachineConfigSourceInfoValueForTest(%q, %q) failed: %v", ct5lpFamily, tc.wantConfigSource, err)
				}
				if sourceInfo != 1.0 {
					t.Errorf("machine_config_source_info{family=%q, source=%q} = %v, want 1", ct5lpFamily, tc.wantConfigSource, sourceInfo)
				}

				np := infra.Fakes.GkeService.MustGetSingleAutoprovisionedNodePool(t)
				if got := np.Config.MachineType; got != ct5lp4tMachineType {
					t.Errorf("autoprovisioned node pool %q MachineType = %q, want %q", np.Name, got, ct5lp4tMachineType)
				}
				if got := infra.Fakes.GkeService.MustGetTargetSize(t, np); got != tc.wantNodeCount {
					t.Errorf("MustGetTargetSize(%q) = %d, want %d", np.Name, got, tc.wantNodeCount)
				}
				for _, p := range pods {
					got, err := infra.Fakes.KubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
					if err != nil {
						t.Fatalf("Pods(%q).Get(%q) failed: %v", p.Namespace, p.Name, err)
					}
					if got.Spec.NodeName == "" {
						t.Errorf("pod %q Spec.NodeName = %q, want scheduled onto a node", p.Name, got.Spec.NodeName)
					}
				}
			})
		})
	}
}

// ct5lpMachineConfig returns a MachineConfig CR that mirrors the hard-coded ct5lp family.
//
// The CR has no weights, since pricing is out of scope: ct5lp-hightpu-4t is the only ct5lp
// machine type that fits the test pods anyway.
func ct5lpMachineConfig(usagePolicy *mcv1.UsagePolicy) *mcv1.MachineConfig {
	return &mcv1.MachineConfig{
		ObjectMeta: metav1.ObjectMeta{
			Name:            ct5lpFamily,
			ResourceVersion: "1",
		},
		Spec: mcv1.MachineConfigSpec{
			MachineFamily: mcv1.MachineFamily{
				Name:        ct5lpFamily,
				UsagePolicy: usagePolicy,
				DefaultProperties: mcv1.MachineProperties{
					SystemArchitecture: ptr.To("amd64"),
					BootDiskConfig: &mcv1.BootDiskConfig{
						Types:       []string{machinetypes.DiskTypeBalanced, machinetypes.DiskTypeSSD},
						DefaultType: machinetypes.DiskTypeBalanced,
					},
					PersistentDiskTypeConfigs: []mcv1.PersistentDiskTypeConfig{
						{Name: machinetypes.DiskTypeHyperdiskBalanced, ConfidentialMode: ptr.To("CONFIDENTIAL_ONLY")},
						{Name: machinetypes.DiskTypeHyperdiskMl, ConfidentialMode: ptr.To("NON_CONFIDENTIAL_ONLY")},
						{Name: machinetypes.DiskTypeBalanced},
						{Name: machinetypes.DiskTypeSSD},
					},
				},
				PageType: ptr.To("HUGETLBFS_SIZE1G"),
				Accelerators: []mcv1.Accelerator{
					{Name: ct5lpTPUType, ProviderType: ptr.To("tpu")},
				},
				MachineTypes: []mcv1.MachineType{
					tpuMachineConfigType("ct5lp-hightpu-1t", ct5lpTPUType, 24, 48, 1, "1x1"),
					tpuMachineConfigType(ct5lp4tMachineType, ct5lpTPUType, 112, 192, 4, "2x2"),
					tpuMachineConfigType("ct5lp-hightpu-8t", ct5lpTPUType, 224, 384, 8, "2x4"),
				},
			},
		},
	}
}

// tpuMachineConfigType returns a MachineConfig machine type with chips TPU chips of tpuType in
// a single-host topology.
func tpuMachineConfigType(name, tpuType string, cpus, memoryGiB, chips int64, topology string) mcv1.MachineType {
	return mcv1.MachineType{
		Name: name,
		Resources: mcv1.MachineResources{
			CPUs:   cpus,
			Memory: memoryGiB * 1024,
			Accelerator: &mcv1.AcceleratorSpec{
				Name:       tpuType,
				FixedCount: chips,
				TpuConfig:  &mcv1.TpuConfig{SingleHostTopology: ptr.To(topology)},
			},
		},
	}
}
