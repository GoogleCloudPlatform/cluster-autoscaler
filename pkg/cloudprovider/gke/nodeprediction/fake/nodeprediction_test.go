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

package fake

import (
	"context"
	"testing"

	gcev1 "google.golang.org/api/compute/v1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
)

func TestBuildNodeFromTemplate_Basic(t *testing.T) {
	nodeName := "node-1"
	wantLabels := make(map[string]string)
	wantAnnotations := make(map[string]string)
	wantCapacity := make(apiv1.ResourceList)

	migRef := gce.GceRef{
		Project: "test-project",
		Zone:    "us-central1-a",
		Name:    "test-nodepool",
	}
	wantLabels["cloud.google.com/gke-nodepool"] = migRef.Name

	mt := &gcev1.MachineType{
		Name:      "n1-standard-4",
		GuestCpus: 4,
		MemoryMb:  15360,
	}
	wantCapacity[apiv1.ResourceCPU] = *resource.NewQuantity(4, resource.DecimalSI)
	wantLabels[gkelabels.MachineFamilyLabel] = "n1"
	wantLabels[apiv1.LabelInstanceTypeStable] = mt.Name
	wantLabels[apiv1.LabelInstanceType] = mt.Name

	template := &gcev1.InstanceTemplate{
		Name: "test-template",
		Properties: &gcev1.InstanceProperties{
			MachineType: mt.Name,
			Disks: []*gcev1.AttachedDisk{
				{
					Boot: true,
					InitializeParams: &gcev1.AttachedDiskInitializeParams{
						DiskSizeGb: 100,
						DiskType:   "pd-standard",
					},
				},
			},
		},
	}

	ke := MustParseKubeEnv(t, nodeName, "NODE_LABELS: env=prod,team=autoscaling\nNODE_TAINTS: dedicated=critical:NoSchedule\n")
	wantLabels["env"] = "prod"
	wantLabels["team"] = "autoscaling"
	wantAnnotations["node.gke.io/last-applied-node-labels"] = "fake-node-label"

	node, err := BuildNodeFromTemplate(context.Background(), migRef, mt, template, ke, nodeName)
	if err != nil {
		t.Fatalf("BuildNodeFromTemplate failed: %v", err)
	}

	if node.Name != nodeName {
		t.Errorf("expected node name %q, got %q", nodeName, node.Name)
	}
	for k, want := range wantLabels {
		if got := node.Labels[k]; got != want {
			t.Errorf("expected label %s=%q, got %q", k, want, got)
		}
	}
	for k, want := range wantAnnotations {
		if got := node.Annotations[k]; got != want {
			t.Errorf("expected annotation %s=%q, got %q", k, want, got)
		}
	}
	for k, want := range wantCapacity {
		if got := node.Status.Capacity[k]; got.Cmp(want) != 0 {
			t.Errorf("expected capacity %s=%v, got %v", k, want.String(), got.String())
		}
	}
	if node.Status.NodeInfo.KubeletVersion == "" {
		t.Errorf("expected non-empty KubeletVersion")
	}
	if node.CreationTimestamp.IsZero() {
		t.Errorf("expected non-zero CreationTimestamp")
	}
}

func TestBuildNodeFromTemplate_TPU(t *testing.T) {
	nodeName := "tpu-node-1"
	wantLabels := make(map[string]string)
	wantCapacity := make(apiv1.ResourceList)
	wantAllocatable := make(apiv1.ResourceList)

	migRef := gce.GceRef{
		Project: "test-project",
		Zone:    "us-central1-a",
		Name:    "tpu-pool",
	}

	tpuType := "tpu-v5-lite-podslice"
	tpuCount := int64(4)
	tpuResource := apiv1.ResourceName("google.com/tpu")
	mt := &gcev1.MachineType{
		Name:      "ct5lp-hightpu-4t",
		GuestCpus: 224,
		MemoryMb:  896000,
		Accelerators: []*gcev1.MachineTypeAccelerators{
			{
				// GCE names the bundled TPU chips after the machine family.
				GuestAcceleratorType:  "ct5lp",
				GuestAcceleratorCount: tpuCount,
			},
		},
	}
	wantCapacity[tpuResource] = *resource.NewQuantity(tpuCount, resource.DecimalSI)
	wantAllocatable[tpuResource] = *resource.NewQuantity(tpuCount, resource.DecimalSI)
	wantLabels[gkelabels.TPULabel] = tpuType
	wantLabels[apiv1.LabelInstanceTypeStable] = mt.Name
	wantLabels[apiv1.LabelInstanceType] = mt.Name

	template := &gcev1.InstanceTemplate{
		Name: "tpu-template",
		Properties: &gcev1.InstanceProperties{
			MachineType: mt.Name,
			Disks: []*gcev1.AttachedDisk{
				{
					Boot: true,
					InitializeParams: &gcev1.AttachedDiskInitializeParams{
						DiskSizeGb: 100,
						DiskType:   "pd-standard",
					},
				},
			},
		},
	}

	node, err := BuildNodeFromTemplate(context.Background(), migRef, mt, template, gce.KubeEnv{}, nodeName)
	if err != nil {
		t.Fatalf("BuildNodeFromTemplate failed: %v", err)
	}

	for k, want := range wantLabels {
		if got := node.Labels[k]; got != want {
			t.Errorf("expected label %s=%q, got %q", k, want, got)
		}
	}
	for k, want := range wantCapacity {
		if got := node.Status.Capacity[k]; got.Cmp(want) != 0 {
			t.Errorf("expected capacity %s=%v, got %v", k, want.String(), got.String())
		}
	}
	for k, want := range wantAllocatable {
		if got := node.Status.Allocatable[k]; got.Cmp(want) != 0 {
			t.Errorf("expected allocatable %s=%v, got %v", k, want.String(), got.String())
		}
	}

	wantTaint := apiv1.Taint{
		Key:    "google.com/tpu",
		Value:  "present",
		Effect: apiv1.TaintEffectNoSchedule,
	}
	if !hasTaint(node.Spec.Taints, wantTaint) {
		t.Errorf("expected taint %v to be present in %v", wantTaint, node.Spec.Taints)
	}
}

// TestBuildNodeFromTemplate_TPULabelPrecedence checks the gke-tpu-accelerator
// and gke-nodepool labels: kube-env wins, then the machine family maps to the
// GKE TPU type, then the GCE accelerator name and the MIG name are fallbacks.
func TestBuildNodeFromTemplate_TPULabelPrecedence(t *testing.T) {
	migRef := gce.GceRef{
		Project: "test-project",
		Zone:    "us-central1-a",
		Name:    "gke-cluster-nap-ct6e-standard-4t-1234abcd-grp",
	}
	tpuMachineType := func(name, acceleratorType string) *gcev1.MachineType {
		return &gcev1.MachineType{
			Name:      name,
			GuestCpus: 180,
			MemoryMb:  737280,
			Accelerators: []*gcev1.MachineTypeAccelerators{
				{
					GuestAcceleratorType:  acceleratorType,
					GuestAcceleratorCount: 4,
				},
			},
		}
	}
	gkeKubeEnv := "NODE_LABELS: cloud.google.com/gke-nodepool=nap-ct6e-standard-4t-1234abcd,cloud.google.com/gke-tpu-accelerator=tpu-v6e-slice,cloud.google.com/gke-tpu-topology=2x2\n"

	testCases := []struct {
		name       string
		mt         *gcev1.MachineType
		kubeEnv    string
		wantLabels map[string]string
	}{
		{
			name:    "kube-env labels are kept",
			mt:      tpuMachineType("ct6e-standard-4t", "ct6e"),
			kubeEnv: gkeKubeEnv,
			wantLabels: map[string]string{
				gkelabels.GkeNodePoolLabel:          "nap-ct6e-standard-4t-1234abcd",
				gkelabels.TPULabel:                  "tpu-v6e-slice",
				"cloud.google.com/gke-tpu-topology": "2x2",
				gkelabels.MachineFamilyLabel:        "ct6e",
			},
		},
		{
			name: "machine family maps to the GKE TPU type without kube-env",
			mt:   tpuMachineType("ct6e-standard-4t", "ct6e"),
			wantLabels: map[string]string{
				gkelabels.GkeNodePoolLabel: migRef.Name,
				gkelabels.TPULabel:         "tpu-v6e-slice",
			},
		},
		{
			name: "unknown machine family falls back to the GCE accelerator name",
			mt:   tpuMachineType("ctx9-standard-4t", "ctx9"),
			wantLabels: map[string]string{
				gkelabels.GkeNodePoolLabel: migRef.Name,
				gkelabels.TPULabel:         "ctx9",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			template := &gcev1.InstanceTemplate{
				Name: "tpu-template",
				Properties: &gcev1.InstanceProperties{
					MachineType: tc.mt.Name,
					Disks: []*gcev1.AttachedDisk{
						{
							Boot: true,
							InitializeParams: &gcev1.AttachedDiskInitializeParams{
								DiskSizeGb: 100,
								DiskType:   "pd-standard",
							},
						},
					},
				},
			}
			ke := gce.KubeEnv{}
			if tc.kubeEnv != "" {
				ke = MustParseKubeEnv(t, "tpu-node-1", tc.kubeEnv)
			}
			node, err := BuildNodeFromTemplate(t.Context(), migRef, tc.mt, template, ke, "tpu-node-1")
			if err != nil {
				t.Fatalf("BuildNodeFromTemplate failed: %v", err)
			}
			for k, want := range tc.wantLabels {
				if got := node.Labels[k]; got != want {
					t.Errorf("expected label %s=%q, got %q", k, want, got)
				}
			}
			if got := node.Status.Allocatable["google.com/tpu"]; got.Value() != 4 {
				t.Errorf("expected allocatable google.com/tpu=4, got %v", got.String())
			}
		})
	}
}

func MustParseKubeEnv(t *testing.T, instanceName, kubeEnvStr string) gce.KubeEnv {
	t.Helper()
	ke, err := gce.ParseKubeEnv(instanceName, kubeEnvStr)
	if err != nil {
		t.Fatalf("ParseKubeEnv failed: %v", err)
	}
	return ke
}

func hasTaint(taints []apiv1.Taint, expected apiv1.Taint) bool {
	for _, t := range taints {
		if t.Key == expected.Key && t.Value == expected.Value && t.Effect == expected.Effect {
			return true
		}
	}
	return false
}
