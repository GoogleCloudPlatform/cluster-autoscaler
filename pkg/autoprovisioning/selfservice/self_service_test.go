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
	"encoding/json"
	"testing"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	container "google.golang.org/api/container/v1beta1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	gkesandbox "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/sandbox"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	netutil "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/networking/util"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/utils/ptr"
)

func TestNodepoolMetadata(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name         string
		nodepool     *container.NodePool
		wantMetadata Metadata
	}{
		{
			name:         "Nodepool is nil",
			wantMetadata: make(Metadata),
		},
		{
			name: "Nodepool with GpuDirect strategy is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GpuDirectConfig: &container.GPUDirectConfig{
						GpuDirectStrategy: "RDMA",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GpuDirectLabel: "rdma",
			},
		},
		{
			name:         "Nodepool config is nil",
			nodepool:     &container.NodePool{},
			wantMetadata: make(Metadata),
		},
		{
			name: "Nodepool config is empty",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{},
			},
			wantMetadata: make(Metadata),
		},
		{
			name: "Nodepool group label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.NodePoolGroupNameLabel: "test-value",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.NodePoolGroupNameLabel: "test-value",
			},
		},
		{
			name: "Workload type label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.WorkloadTypeLabel: "test-value",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.WorkloadTypeLabel: "test-value",
			},
		},
		{
			name: "Nodepool with image streaming enabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{Enabled: true},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "true",
			},
		},
		{
			name: "Nodepool with image streaming explicitly disabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{Enabled: false},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "false",
			},
		},
		{
			name: "Nodepool with gvnic enabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Gvnic: &container.VirtualNIC{Enabled: true},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "true",
			},
		},
		{
			name: "Nodepool with gvnic explicitly disabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Gvnic: &container.VirtualNIC{Enabled: false},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "false",
			},
		},
		{
			name: "Nodepool with sandbox configured is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					SandboxConfig: &container.SandboxConfig{Type: "gvisor"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.SandboxLabelKey: "gvisor",
			},
		},
		{
			name: "Nodepool with sandbox configured as uppercase is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					SandboxConfig: &container.SandboxConfig{Type: "GVISOR"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.SandboxLabelKey: "gvisor",
			},
		},
		{
			name: "Nodepool with gvnic implicitly disabled",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					MachineType: "a2-ultragpu-4g",
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "false",
			},
		},
		{
			name: "Nodepool with gvnic implicitly enabled",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					MachineType: "a3-ultragpu-8g", // gen-3
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "true",
			},
		},
		{
			name: "Nodepool with logging variant set returns correct LoggingConfigVariant label",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LoggingConfig: &container.NodePoolLoggingConfig{
						VariantConfig: &container.LoggingVariantConfig{
							Variant: "MAX_THROUGHPUT",
						},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.LoggingConfigVariant: "MAX_THROUGHPUT",
			},
		},
		{
			name: "Nodepool with empty logging variant returns empty metadata",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LoggingConfig: &container.NodePoolLoggingConfig{
						VariantConfig: &container.LoggingVariantConfig{
							Variant: "",
						},
					},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "Nodepool with variant config not set returns empty metadata",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LoggingConfig: &container.NodePoolLoggingConfig{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "ConfidentialNodeType type label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ConfidentialNodes: &container.ConfidentialNodes{ConfidentialInstanceType: "test-value"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GkeConfidentialNodeType: "test-value",
			},
		},
		{
			name: "CapacityCheckWaitTimeSeconds label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
		},
		{
			name: "Auto repair and upgrade settings are set to false",
			nodepool: &container.NodePool{
				Management: &container.NodeManagement{
					AutoRepair:  false,
					AutoUpgrade: false,
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey:  "false",
				gkelabels.AutoUpgradeLabelKey: "false",
			},
		},
		{
			name: "Auto repair and upgrade settings are set to true",
			nodepool: &container.NodePool{
				Management: &container.NodeManagement{
					AutoRepair:  true,
					AutoUpgrade: true,
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey:  "true",
				gkelabels.AutoUpgradeLabelKey: "true",
			},
		},
		{
			name: "Auto repair setting is set to true, auto upgrade setting is set to false",
			nodepool: &container.NodePool{
				Management: &container.NodeManagement{
					AutoRepair:  true,
					AutoUpgrade: false,
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey:  "true",
				gkelabels.AutoUpgradeLabelKey: "false",
			},
		},
		{
			name: "Auto repair setting is set to false, auto upgrade setting is set to true",
			nodepool: &container.NodePool{
				Management: &container.NodeManagement{
					AutoRepair:  false,
					AutoUpgrade: true,
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey:  "false",
				gkelabels.AutoUpgradeLabelKey: "true",
			},
		},
		{
			name: "Nodepool with resource manager tags is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ResourceManagerTags: &container.ResourceManagerTags{
						Tags: map[string]string{"test-project/test-key-1": "test-value-1"},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.TagsLabelKey: "{\"test-project/test-key-1\":\"test-value-1\"}",
			},
		},
		{
			name: "Nodepool with DRANET label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.DraNetNodeLabel: "true",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.DraNetNodeLabel: "true",
			},
		},
		{
			name: "Nodepool with LocationPolicy is processed correctly",
			nodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "BALANCED",
				},
			},
			wantMetadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "BALANCED",
			},
		},
		{
			name: "Nodepool with invalid LocationPolicy is processed correctly",
			nodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "abacaba",
				},
			},
			wantMetadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "abacaba",
			},
		},
		{
			name: "All self-service features are processed correctly",
			nodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "ANY",
				},
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.NodePoolGroupNameLabel:            "test-value-1",
						gkelabels.WorkloadTypeLabel:                 "test-value-2",
						gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
						gkelabels.DraNetNodeLabel:                   "true",
					},
					GcfsConfig: &container.GcfsConfig{Enabled: true},
					ResourceManagerTags: &container.ResourceManagerTags{
						Tags: map[string]string{
							"test-project/test-key-1": "test-value-1",
							"tagKeys/1234":            "tagValues/1234",
						},
					},
					ConfidentialNodes: &container.ConfidentialNodes{ConfidentialInstanceType: "test-value-4"},
				},
				PlacementPolicy: &container.PlacementPolicy{
					PolicyName: "test-value-3",
				},
				Management: &container.NodeManagement{
					AutoRepair:  false,
					AutoUpgrade: true,
				},
			},
			wantMetadata: Metadata{
				gkelabels.NodePoolGroupNameLabel:            "test-value-1",
				gkelabels.WorkloadTypeLabel:                 "test-value-2",
				gkelabels.GkeConfidentialNodeType:           "test-value-4",
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
				gkelabels.AutoRepairLabelKey:                "false",
				gkelabels.AutoUpgradeLabelKey:               "true",
				gkelabels.ImageStreamingLabelKey:            "true",
				gkelabels.LocationPolicyLabelKey:            "ANY",
				gkelabels.TagsLabelKey:                      "{\"tagKeys/1234\":\"tagValues/1234\",\"test-project/test-key-1\":\"test-value-1\"}",
				gkelabels.DraNetNodeLabel:                   "true",
			},
		},
		{
			name: "AcceleratorNetworkProfile label is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.AcceleratorNetworkProfileLabel: "auto",
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
		},
		{
			name: "Nodepool with secure boot enabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{EnableSecureBoot: true},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey:          "true",
				integrityMonitoringMetadataKey: "false",
			},
		},
		{
			name: "Nodepool with integrity monitoring enabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{EnableIntegrityMonitoring: true},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey:          "false",
				integrityMonitoringMetadataKey: "true",
			},
		},
		{
			name: "Nodepool with secure boot and integrity monitoring disabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableSecureBoot:          false,
						EnableIntegrityMonitoring: false,
					},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey:          "false",
				integrityMonitoringMetadataKey: "false",
			},
		},
		{
			name: "Nodepool with secure boot and integrity monitoring enabled is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableSecureBoot:          true,
						EnableIntegrityMonitoring: true,
					},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey:          "true",
				integrityMonitoringMetadataKey: "true",
			},
		},
		{
			name: "Nodepool with enableNestedVirtualization is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						EnableNestedVirtualization: true,
					},
				},
			},
			wantMetadata: Metadata{
				NestedVirtualizationMetadataKey: "true",
			},
		},
		{
			name: "InstanceMetadata is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Metadata: map[string]string{
						"foo": "bar",
					},
				},
			},
			wantMetadata: Metadata{
				"instance-metadata.cloud.google.com/foo": "bar",
			},
		},
		{
			name: "Nodepool with native EoS exclusion enabled is processed correctly",
			nodepool: &container.NodePool{
				MaintenancePolicy: &container.NodePoolMaintenancePolicy{
					ExclusionUntilEndOfSupport: &container.ExclusionUntilEndOfSupport{
						Enabled: true,
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.MaintenanceExclusionLabelKey: "UNTIL_END_OF_SUPPORT",
			},
		},
		{
			name: "Nodepool with custom containerd image is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ImageType: "custom_containerd",
					NodeImageConfig: &container.CustomImageConfig{
						Image:        "my-custom-image",
						ImageProject: "my-custom-project",
					},
				},
			},
			wantMetadata: Metadata{
				CustomImageTypeMetadataKey:    "custom_containerd",
				CustomImageNameMetadataKey:    "my-custom-image",
				CustomImageProjectMetadataKey: "my-custom-project",
			},
		},
		{
			name: "Nodepool with custom containerd image returned in uppercase is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ImageType: "CUSTOM_CONTAINERD",
					NodeImageConfig: &container.CustomImageConfig{
						Image:        "my-custom-image",
						ImageProject: "my-custom-project",
					},
				},
			},
			wantMetadata: Metadata{
				CustomImageTypeMetadataKey:    "custom_containerd",
				CustomImageNameMetadataKey:    "my-custom-image",
				CustomImageProjectMetadataKey: "my-custom-project",
			},
		},
		{
			name: "Nodepool with NodeDrainConfig is processed correctly",
			nodepool: &container.NodePool{
				NodeDrainConfig: &container.NodeDrainConfig{
					PdbTimeoutDuration:               "60s",
					GraceTerminationDuration:         "120s",
					RespectPdbDuringNodePoolDeletion: true,
				},
			},
			wantMetadata: Metadata{
				pdbTimeoutDurationMetadataKey:               "60s",
				graceTerminationDurationMetadataKey:         "120s",
				respectPdbDuringNodePoolDeletionMetadataKey: "true",
			},
		},
		{
			name: "SubnetPriorities feature derives single entry from nodepool subnetwork and podRange",
			nodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					Subnetwork: "projects/test-project/regions/us-central1/subnetworks/test-subnet",
					PodRange:   "test-pod-range",
				},
			},
			wantMetadata: Metadata{
				SubnetPrioritiesKey:  `[{"subnetwork":"test-subnet","podRange":"test-pod-range"}]`,
				privateNodeFromLabel: "false",
				privateNodeFromCcc:   "false",
			},
		},
		{
			name: "AdditionalNetworks feature is processed correctly from nodepool",
			nodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					AdditionalNodeNetworkConfigs: []*container.AdditionalNodeNetworkConfig{
						{
							Network:    "projects/test-project/global/networks/net-1",
							Subnetwork: "projects/test-project/regions/us-central1/subnetworks/subnet-1",
						},
						{
							Network:    "projects/test-project/global/networks/net-2",
							Subnetwork: "projects/test-project/regions/us-central1/subnetworks/subnet-2",
						},
					},
					AdditionalPodNetworkConfigs: []*container.AdditionalPodNetworkConfig{
						{
							Subnetwork:        "projects/test-project/regions/us-central1/subnetworks/subnet-1",
							SecondaryPodRange: "pod-range-1",
						},
					},
				},
			},
			wantMetadata: Metadata{
				additionalNetworksKey: `[{"network":"net-1","subnetwork":"subnet-1","podRange":"pod-range-1"},{"network":"net-2","subnetwork":"subnet-2"}]`,
				privateNodeFromLabel:  "false",
				privateNodeFromCcc:    "false",
			},
		},
		{
			name: "NetworkTags feature is processed correctly from nodepool",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Tags: []string{"secure-firewall", "allow-ssh"},
				},
			},
			wantMetadata: Metadata{
				"network-tags.cloud.google.com/secure-firewall": "true",
				"network-tags.cloud.google.com/allow-ssh":       "true",
			},
		},
		{
			name: "NetworkTags feature with empty tags from nodepool returns empty metadata",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Tags: []string{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "Nodepool with ContainerdConfig is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ContainerdConfig: &container.ContainerdConfig{
						WritableCgroups: &container.WritableCgroups{
							Enabled: true,
						},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ContainerdWritableCgroupsKey: "true",
			},
		},
		{
			name: "ResourceLabels feature is processed correctly from nodepool",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ResourceLabels: map[string]string{
						"env":  "production",
						"team": "analytics",
					},
				},
			},
			wantMetadata: Metadata{
				"resource-labels.cloud.google.com/env":  "production",
				"resource-labels.cloud.google.com/team": "analytics",
			},
		},
		{
			name: "ResourceLabels feature with empty labels from nodepool returns empty metadata",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ResourceLabels: map[string]string{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "OAuthScopes feature is processed correctly from nodepool",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					OauthScopes: []string{
						"https://www.googleapis.com/auth/compute",
						"https://www.googleapis.com/auth/devstorage.read_only",
					},
				},
			},
			wantMetadata: Metadata{
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/compute":              "true",
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/devstorage.read_only": "true",
			},
		},
		{
			name: "OAuthScopes feature with empty scopes from nodepool returns empty metadata",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					OauthScopes: []string{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with Disable=true is processed correctly from nodepool",
			nodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					PodCidrOverprovisionConfig: &container.PodCIDROverprovisionConfig{
						Disable: true,
					},
				},
			},
			wantMetadata: Metadata{
				disablePodCidrOverprovisionConfigMetadataKey: "true",
				privateNodeFromLabel:                         "false",
				privateNodeFromCcc:                           "false",
			},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with Disable=false is processed correctly from nodepool",
			nodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					PodCidrOverprovisionConfig: &container.PodCIDROverprovisionConfig{
						Disable: false,
					},
				},
			},
			wantMetadata: Metadata{
				disablePodCidrOverprovisionConfigMetadataKey: "false",
				privateNodeFromLabel:                         "false",
				privateNodeFromCcc:                           "false",
			},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with nil PodCidrOverprovisionConfig from nodepool returns empty metadata",
			nodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					PodCidrOverprovisionConfig: nil,
				},
			},
			wantMetadata: Metadata{
				privateNodeFromLabel: "false",
				privateNodeFromCcc:   "false",
			},
		},
		{
			name: "Nodepool with localSsdEncryptionMode is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LocalSsdEncryptionMode: "EPHEMERAL_KEY_ENCRYPTION",
				},
			},
			wantMetadata: Metadata{
				LocalSSDEncryptionModeMetadataKey: "EPHEMERAL_KEY_ENCRYPTION",
			},
		},
		{
			name: "Nodepool with performanceMonitoringUnit is processed correctly",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						PerformanceMonitoringUnit: "ARCHITECTURAL",
					},
				},
			},
			wantMetadata: Metadata{
				NestedVirtualizationMetadataKey:      "false",
				PerformanceMonitoringUnitMetadataKey: "ARCHITECTURAL",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metadata := reg.NodepoolMetadata(tc.nodepool)
			assert.Equal(t, tc.wantMetadata, metadata)
		})
	}
}

func TestPodRequirementsMetadata(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name         string
		req          podrequirements.LabelRequirements
		wantMetadata Metadata
	}{
		{
			name:         "Priority is empty",
			wantMetadata: make(Metadata),
		},
		{
			name: "GpuDirect requirement is processed correctly",
			req: podrequirements.NewLabelRequirements(map[string]podrequirements.Values{
				gkelabels.GpuDirectLabel: podrequirements.NewValues("rdma"),
			}),
			wantMetadata: Metadata{
				gkelabels.GpuDirectLabel: "rdma",
			},
		},
		{
			name: "AcceleratorNetworkProfile requirement is processed correctly",
			req: podrequirements.NewLabelRequirements(map[string]podrequirements.Values{
				gkelabels.AcceleratorNetworkProfileLabel: podrequirements.NewValues("auto"),
			}),
			wantMetadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
		},
		{
			name: "AcceleratorNetworkProfile requirement with custom profile is processed correctly",
			req: podrequirements.NewLabelRequirements(map[string]podrequirements.Values{
				gkelabels.AcceleratorNetworkProfileLabel: podrequirements.NewValues("my-custom-gpu-profile"),
			}),
			wantMetadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "my-custom-gpu-profile",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metadata := reg.LabelRequirementsMetadata(tc.req)
			assert.Equal(t, tc.wantMetadata, metadata)
		})
	}
}

func TestComputeClassSpecMetadata(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name         string
		spec         v1.ComputeClassSpec
		wantMetadata Metadata
	}{
		{
			name:         "Spec is empty",
			wantMetadata: make(Metadata),
		},
		{
			name: "WorkloadMetadata feature is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					WorkloadMetadata: ptr.To("GKE_METADATA"),
				},
			},
			wantMetadata: Metadata{
				gkelabels.WorkloadMetadataLabelKey: "GKE_METADATA",
			},
		},
		{
			name: "Nodepool group feature is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolGroup: &v1.NodePoolGroup{
					Name: "test-value",
				},
			},
			wantMetadata: Metadata{
				gkelabels.NodePoolGroupNameLabel: "test-value",
			},
		},
		{
			name: "Workload type feature is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					WorkloadType: "test-value",
				},
			},
			wantMetadata: Metadata{
				gkelabels.WorkloadTypeLabel: "test-value",
			},
		},
		{
			name: "Sandbox configuration feature is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Sandbox: &v1.Sandbox{Type: "gvisor"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.SandboxLabelKey: "gvisor",
			},
		},
		{
			name: "Sandbox configuration feature with microvm is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Sandbox: &v1.Sandbox{Type: "microvm"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.SandboxLabelKey: gkesandbox.MicroVMLabelValue,
			},
		},
		{
			name: "Sandbox configuration feature with uppercase type is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Sandbox: &v1.Sandbox{Type: "GVISOR"},
				},
			},
			wantMetadata: Metadata{
				gkelabels.SandboxLabelKey: "gvisor",
			},
		},
		{
			name: "ConfidentialNodeType type feature is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ConfidentialNodeType: "test-value",
				},
			},
			wantMetadata: Metadata{
				gkelabels.GkeConfidentialNodeType: "test-value",
			},
		},
		{
			name: "Auto repair is set to false",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					AutoRepair: ptr.To(false),
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey: "false",
			},
		},
		{
			name: "Auto repair is set to true",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					AutoRepair: ptr.To(true),
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoRepairLabelKey: "true",
			},
		},
		{
			name: "Auto upgrade is set to false",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					AutoUpgrade: ptr.To(false),
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoUpgradeLabelKey: "false",
			},
		},
		{
			name: "Auto upgrade is set to true",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					AutoUpgrade: ptr.To(true),
				},
			},
			wantMetadata: Metadata{
				gkelabels.AutoUpgradeLabelKey: "true",
			},
		},
		{
			name: "Image streaming is set to true",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ImageStreaming: &v1.ImageStreaming{Enabled: true},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "true",
			},
		},
		{
			name: "Resource manager tags are processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ResourceManagerTags: []v1.Tags{
						{
							Key:   "test-project/test-key",
							Value: "test-value",
						},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.TagsLabelKey: "{\"test-project/test-key\":\"test-value\"}",
			},
		},
		{
			name: "Image streaming is set to false",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ImageStreaming: &v1.ImageStreaming{Enabled: false},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "false",
			},
		},
		{
			name: "Gvnic is set to true",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Gvnic: &v1.Gvnic{Enabled: true},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "true",
			},
		},
		{
			name: "Gvnic is set to false",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Gvnic: &v1.Gvnic{Enabled: false},
				},
			},
			wantMetadata: Metadata{
				gkelabels.GvnicLabelKey: "false",
			},
		},
		{
			name: "DRANET enabled",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Dra: v1.Dra{
						Networking: v1.NetworkingDra{Enabled: true},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.DraNetNodeLabel: "true",
			},
		},
		{
			name: "DRANET disabled",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					Dra: v1.Dra{
						Networking: v1.NetworkingDra{Enabled: false},
					},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "All self-service features are processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolGroup: &v1.NodePoolGroup{
					Name: "test-value-1",
				},
				NodePoolConfig: &v1.NodePoolConfig{
					WorkloadType:         "test-value-2",
					ConfidentialNodeType: "test-value-3",
					AutoRepair:           ptr.To(true),
					AutoUpgrade:          ptr.To(false),
					ImageStreaming:       &v1.ImageStreaming{Enabled: true},
					Gvnic:                &v1.Gvnic{Enabled: true},
					Sandbox:              &v1.Sandbox{Type: "gvisor"},
					Dra: v1.Dra{
						Networking: v1.NetworkingDra{Enabled: true},
					},
					ResourceManagerTags: []v1.Tags{
						{
							Key:   "test-project/test-key-1",
							Value: "test-value-1",
						},
						{
							Key:   "tagKeys/1234",
							Value: "tagValues/1234",
						},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.NodePoolGroupNameLabel:  "test-value-1",
				gkelabels.WorkloadTypeLabel:       "test-value-2",
				gkelabels.GkeConfidentialNodeType: "test-value-3",
				gkelabels.AutoRepairLabelKey:      "true",
				gkelabels.AutoUpgradeLabelKey:     "false",
				gkelabels.ImageStreamingLabelKey:  "true",
				gkelabels.GvnicLabelKey:           "true",
				gkelabels.SandboxLabelKey:         "gvisor",
				gkelabels.TagsLabelKey:            "{\"tagKeys/1234\":\"tagValues/1234\",\"test-project/test-key-1\":\"test-value-1\"}",
				gkelabels.DraNetNodeLabel:         "true",
			},
		},
		{
			name: "Secure boot enabled",
			spec: v1.ComputeClassSpec{
				NodePoolAutoCreation: &v1.NodePoolAutoCreation{
					ShieldedInstanceConfig: &v1.ShieldedInstanceConfig{EnableSecureBoot: ptr.To(true)},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey: "true",
			},
		},
		{
			name: "Secure boot disabled",
			spec: v1.ComputeClassSpec{
				NodePoolAutoCreation: &v1.NodePoolAutoCreation{
					ShieldedInstanceConfig: &v1.ShieldedInstanceConfig{EnableSecureBoot: ptr.To(false)},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey: "false",
			},
		},
		{
			name: "Integrity monitoring enabled",
			spec: v1.ComputeClassSpec{
				NodePoolAutoCreation: &v1.NodePoolAutoCreation{
					ShieldedInstanceConfig: &v1.ShieldedInstanceConfig{EnableIntegrityMonitoring: ptr.To(true)},
				},
			},
			wantMetadata: Metadata{
				integrityMonitoringMetadataKey: "true",
			},
		},
		{
			name: "Integrity monitoring disabled",
			spec: v1.ComputeClassSpec{
				NodePoolAutoCreation: &v1.NodePoolAutoCreation{
					ShieldedInstanceConfig: &v1.ShieldedInstanceConfig{EnableIntegrityMonitoring: ptr.To(false)},
				},
			},
			wantMetadata: Metadata{
				integrityMonitoringMetadataKey: "false",
			},
		},
		{
			name: "Secure boot and integrity monitoring enabled",
			spec: v1.ComputeClassSpec{
				NodePoolAutoCreation: &v1.NodePoolAutoCreation{
					ShieldedInstanceConfig: &v1.ShieldedInstanceConfig{
						EnableSecureBoot:          ptr.To(true),
						EnableIntegrityMonitoring: ptr.To(true),
					},
				},
			},
			wantMetadata: Metadata{
				secureBootMetadataKey:          "true",
				integrityMonitoringMetadataKey: "true",
			},
		},
		{
			name: "InstanceMetadata specified",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					InstanceMetadata: map[string]string{
						"foo": "bar",
					},
				},
			},
			wantMetadata: Metadata{
				"instance-metadata.cloud.google.com/foo": "bar",
			},
		},
		{
			name: "MaintenanceExclusion in CCC is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					MaintenanceExclusion: ptr.To(v1.MaintenanceExclusionUntilEndOfSupport),
				},
			},
			wantMetadata: Metadata{
				gkelabels.MaintenanceExclusionLabelKey: "UNTIL_END_OF_SUPPORT",
			},
		},
		{
			name: "CustomImage feature with custom_containerd is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ImageType: "custom_containerd",
					CustomImageConfig: &v1.CustomImageConfig{
						ImageName:      "my-custom-image",
						ImageProjectId: "my-gcp-project",
					},
				},
			},
			wantMetadata: Metadata{
				CustomImageTypeMetadataKey:    "custom_containerd",
				CustomImageNameMetadataKey:    "my-custom-image",
				CustomImageProjectMetadataKey: "my-gcp-project",
			},
		},
		{
			name: "NodeDrainConfig in CCC is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					NodeDrainConfig: &v1.NodeDrainConfig{
						PdbTimeoutDuration:               ptr.To("60s"),
						GraceTerminationDuration:         ptr.To("120s"),
						RespectPdbDuringNodePoolDeletion: ptr.To(true),
					},
				},
			},
			wantMetadata: Metadata{
				pdbTimeoutDurationMetadataKey:               "60s",
				graceTerminationDurationMetadataKey:         "120s",
				respectPdbDuringNodePoolDeletionMetadataKey: "true",
			},
		},
		{
			name: "SubnetPriorities feature is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NetworkConfig: &v1.NetworkConfig{
					SubnetPriorities: []v1.SubnetPriority{
						{
							Name:     "test-subnet-a",
							PodRange: "test-pod-range-a",
						},
						{
							Name: "test-subnet-b",
						},
					},
				},
			},
			wantMetadata: Metadata{
				SubnetPrioritiesKey: `[{"subnetwork":"test-subnet-a","podRange":"test-pod-range-a"},{"subnetwork":"test-subnet-b"}]`,
			},
		},
		{
			name: "AdditionalNetworks feature is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NetworkConfig: &v1.NetworkConfig{
					AdditionalNetworks: []v1.AdditionalNetwork{
						{
							Name: "net-1",
							SubnetPriorities: []v1.SubnetPriority{
								{
									Name:     "subnet-1",
									PodRange: "pod-range-1",
								},
							},
						},
						{
							Name: "net-2",
							SubnetPriorities: []v1.SubnetPriority{
								{
									Name: "subnet-2",
								},
							},
						},
					},
				},
			},
			wantMetadata: Metadata{
				additionalNetworksKey: `[{"network":"net-1","subnetwork":"subnet-1","podRange":"pod-range-1"},{"network":"net-2","subnetwork":"subnet-2"}]`,
			},
		},
		{
			name: "NetworkTags feature is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					NetworkTags: []string{"secure-firewall", "allow-ssh"},
				},
			},
			wantMetadata: Metadata{
				"network-tags.cloud.google.com/secure-firewall": "true",
				"network-tags.cloud.google.com/allow-ssh":       "true",
			},
		},
		{
			name: "NetworkTags feature with empty networkTags from spec returns empty metadata",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					NetworkTags: []string{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "ContainerdConfig in CCC is processed correctly",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ContainerdConfig: &v1.ContainerdConfig{
						WritableCgroups: &v1.WritableCgroups{
							Enabled: ptr.To(true),
						},
					},
				},
			},
			wantMetadata: Metadata{
				gkelabels.ContainerdWritableCgroupsKey: "true",
			},
		},
		{
			name: "ResourceLabels feature is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ResourceLabels: map[string]v1.ResourceLabelValue{
						"env":  "production",
						"team": "analytics",
					},
				},
			},
			wantMetadata: Metadata{
				"resource-labels.cloud.google.com/env":  "production",
				"resource-labels.cloud.google.com/team": "analytics",
			},
		},
		{
			name: "ResourceLabels feature with empty resourceLabels from spec returns empty metadata",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					ResourceLabels: map[string]v1.ResourceLabelValue{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "OAuthScopes feature is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					OAuthScopes: []string{
						"https://www.googleapis.com/auth/cloud-platform",
						"https://www.googleapis.com/auth/logging.write",
					},
				},
			},
			wantMetadata: Metadata{
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/cloud-platform": "true",
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/logging.write":  "true",
			},
		},
		{
			name: "OAuthScopes feature with empty oauthScopes from spec returns empty metadata",
			spec: v1.ComputeClassSpec{
				NodePoolConfig: &v1.NodePoolConfig{
					OAuthScopes: []string{},
				},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with Disable=true is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NetworkConfig: &v1.NetworkConfig{
					DisablePodCidrOverprovisionConfig: ptr.To(true),
				},
			},
			wantMetadata: Metadata{
				disablePodCidrOverprovisionConfigMetadataKey: "true",
			},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with Disable=false is processed correctly from spec",
			spec: v1.ComputeClassSpec{
				NetworkConfig: &v1.NetworkConfig{
					DisablePodCidrOverprovisionConfig: ptr.To(false),
				},
			},
			wantMetadata: Metadata{
				disablePodCidrOverprovisionConfigMetadataKey: "false",
			},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature with nil DisablePodCidrOverprovisionConfig from spec returns empty metadata",
			spec: v1.ComputeClassSpec{
				NetworkConfig: &v1.NetworkConfig{
					DisablePodCidrOverprovisionConfig: nil,
				},
			},
			wantMetadata: Metadata{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metadata := reg.ComputeClassSpecMetadata(tc.spec)
			assert.Equal(t, tc.wantMetadata, metadata)
		})
	}
}

func TestPriorityMetadata(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name         string
		priority     v1.Priority
		wantMetadata Metadata
	}{
		{
			name:         "Priority is empty",
			wantMetadata: make(Metadata),
		},
		{
			name: "Priority for GpuDirect",
			priority: v1.Priority{
				GpuDirect: "rdma",
			},
			wantMetadata: Metadata{
				gkelabels.GpuDirectLabel: "rdma",
			},
		},
		{
			name: "Priority for CapacityCheckWaitTimeSeconds",
			priority: v1.Priority{
				CapacityCheckWaitTimeSeconds: ptr.To(3600),
			},
			wantMetadata: Metadata{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
		},
		{
			name: "Priority for all features",
			priority: v1.Priority{
				Placement: &v1.Placement{
					PolicyName: "test-value",
				},
				CapacityCheckWaitTimeSeconds: ptr.To(3600),
			},
			wantMetadata: Metadata{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
		},
		{
			name: "Priority for LocationPolicy ANY",
			priority: v1.Priority{
				Location: &v1.Location{LocationPolicy: ptr.To("ANY")},
			},
			wantMetadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "ANY",
			},
		},
		{
			name: "Priority for LocationPolicy BALANCED",
			priority: v1.Priority{
				Location: &v1.Location{LocationPolicy: ptr.To("BALANCED")},
			},
			wantMetadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "BALANCED",
			},
		},
		{
			name: "Priority for EnableNestedVirtualization",
			priority: v1.Priority{
				EnableNestedVirtualization: ptr.To(true),
			},
			wantMetadata: Metadata{
				NestedVirtualizationMetadataKey: "true",
			},
		},
		{
			name: "Priority for LocationPolicy invalid",
			priority: v1.Priority{
				Location: &v1.Location{LocationPolicy: ptr.To("invalid")},
			},
			wantMetadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "invalid",
			},
		},
		{
			name: "Priority for empty LocationPolicy",
			priority: v1.Priority{
				Location: &v1.Location{LocationPolicy: ptr.To("")},
			},
			wantMetadata: Metadata{},
		},
		{
			name: "Priority for AcceleratorNetworkProfile",
			priority: v1.Priority{
				AcceleratorNetworkProfile: ptr.To("auto"),
			},
			wantMetadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
		},
		{
			name: "Priority for custom AcceleratorNetworkProfile",
			priority: v1.Priority{
				AcceleratorNetworkProfile: ptr.To("my-custom-gpu-profile"),
			},
			wantMetadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "my-custom-gpu-profile",
			},
		},
		{
			name: "Priority for InstanceMetadata",
			priority: v1.Priority{
				InstanceMetadata: map[string]string{
					"priority-key": "priority-val",
				},
			},
			wantMetadata: Metadata{
				"instance-metadata.cloud.google.com/priority-key": "priority-val",
			},
		},
		{
			name: "Priority for LocalSSDEncryptionMode",
			priority: v1.Priority{
				Storage: &v1.Storage{
					LocalSSDEncryptionMode: ptr.To("STANDARD_ENCRYPTION"),
				},
			},
			wantMetadata: Metadata{
				LocalSSDEncryptionModeMetadataKey: "STANDARD_ENCRYPTION",
			},
		},
		{
			name: "Priority for PerformanceMonitoringUnit",
			priority: v1.Priority{
				PerformanceMonitoringUnit: ptr.To("ARCHITECTURAL"),
			},
			wantMetadata: Metadata{
				PerformanceMonitoringUnitMetadataKey: "ARCHITECTURAL",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			metadata := reg.PriorityMetadata(tc.priority)
			assert.Equal(t, tc.wantMetadata, metadata)
		})
	}
}

func TestUpdateNodePoolLabels(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name       string
		metadata   Metadata
		wantLabels map[string]string
	}{
		{
			name:       "Metadata is empty",
			wantLabels: make(map[string]string),
		},
		{
			name: "GpuDirect label is processed correctly",
			metadata: Metadata{
				gkelabels.GpuDirectLabel: "rdma",
			},
			wantLabels: map[string]string{
				gkelabels.GpuDirectLabel: "rdma",
			},
		},
		{
			name: "Nodepool group label is processed correctly",
			metadata: Metadata{
				gkelabels.NodePoolGroupNameLabel: "test-value",
			},
			wantLabels: map[string]string{
				gkelabels.NodePoolGroupNameLabel: "test-value",
			},
		},
		{
			name: "Workload type label is processed correctly",
			metadata: Metadata{
				gkelabels.WorkloadTypeLabel: "test-value",
			},
			wantLabels: map[string]string{
				gkelabels.WorkloadTypeLabel: "test-value",
			},
		},
		{
			name: "ConfidentialNodeType type label is processed correctly",
			metadata: Metadata{
				gkelabels.GkeConfidentialNodeType: "test-value",
			},
			wantLabels: map[string]string{
				gkelabels.GkeConfidentialNodeType: "test-value",
			},
		},
		{
			name: "CapacityCheckWaitTimeSeconds label is processed correctly",
			metadata: Metadata{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
			wantLabels: map[string]string{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
		},
		{
			name: "DraNetNodeLabel label is processed correctly",
			metadata: Metadata{
				gkelabels.DraNetNodeLabel: "true",
			},
			wantLabels: map[string]string{
				gkelabels.DraNetNodeLabel: "true",
			},
		},
		{
			name: "All self-service features are processed correctly",
			metadata: Metadata{
				gkelabels.NodePoolGroupNameLabel:            "test-value-1",
				gkelabels.WorkloadTypeLabel:                 "test-value-2",
				gkelabels.GkeConfidentialNodeType:           "test-value-4",
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
			wantLabels: map[string]string{
				gkelabels.NodePoolGroupNameLabel:            "test-value-1",
				gkelabels.WorkloadTypeLabel:                 "test-value-2",
				gkelabels.GkeConfidentialNodeType:           "test-value-4",
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
		},
		{
			name: "AcceleratorNetworkProfile label is processed correctly",
			metadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
			wantLabels: map[string]string{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
		},
		{
			name: "NetworkTags feature does not add nodepool labels",
			metadata: Metadata{
				"network-tags.cloud.google.com/secure-firewall": "true",
				"network-tags.cloud.google.com/allow-ssh":       "true",
			},
			wantLabels: map[string]string{},
		},
		{
			name: "ResourceLabels feature does not add nodepool labels",
			metadata: Metadata{
				"resource-labels.cloud.google.com/env": "production",
			},
			wantLabels: map[string]string{},
		},
		{
			name: "OAuthScopes feature does not add nodepool labels",
			metadata: Metadata{
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/cloud-platform": "true",
			},
			wantLabels: map[string]string{},
		},
		{
			name: "disablePodCidrOverprovisionConfig feature does not add nodepool labels",
			metadata: Metadata{
				disablePodCidrOverprovisionConfigMetadataKey: "true",
			},
			wantLabels: map[string]string{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			labels := make(map[string]string)
			reg.UpdateNodePoolLabels(labels, tc.metadata)
			assert.Equal(t, tc.wantLabels, labels)
		})
	}
}

func TestUpdateNodepool(t *testing.T) {
	reg := newTestRegistry()
	testCases := []struct {
		name         string
		nodepool     *container.NodePool
		metadata     Metadata
		wantNodepool *container.NodePool
	}{
		{
			name:         "Metadata is empty",
			wantNodepool: &container.NodePool{},
		},
		{
			name: "GpuDirect strategy is processed correctly",
			metadata: Metadata{
				gkelabels.GpuDirectLabel: "rdma",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GpuDirectConfig: &container.GPUDirectConfig{
						GpuDirectStrategy: "RDMA",
					},
				},
			},
		},
		{
			name: "Nodepool group label is processed correctly",
			metadata: Metadata{
				gkelabels.NodePoolGroupNameLabel: "test-value",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.NodePoolGroupNameLabel: "test-value",
					},
				},
			},
		},
		{
			name: "Workload type label is processed correctly",
			metadata: Metadata{
				gkelabels.WorkloadTypeLabel: "test-value",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.WorkloadTypeLabel: "test-value",
					},
				},
			},
		},
		{
			name: "ConfidentialNodeType type label is processed correctly",
			metadata: Metadata{
				gkelabels.GkeConfidentialNodeType: "test-value",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ConfidentialNodes: &container.ConfidentialNodes{ConfidentialInstanceType: "test-value"},
					Labels: map[string]string{
						gkelabels.GkeConfidentialNodeType: "test-value",
					},
				},
			},
		},
		{
			name: "CapacityCheckWaitTimeSeconds label is processed correctly",
			metadata: Metadata{
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
					},
				},
			},
		},
		{
			name: "ImageStreaming label is processed correctly",
			metadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{
						Enabled:         true,
						ForceSendFields: []string{"Enabled"},
					},
				},
			},
		},
		{
			name: "ImageStreaming disabled label is processed correctly",
			metadata: Metadata{
				gkelabels.ImageStreamingLabelKey: "false",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{
						Enabled:         false,
						ForceSendFields: []string{"Enabled"},
					},
				},
			},
		},
		{
			name: "LocationPolicy label is processed correctly",
			metadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "BALANCED",
			},
			wantNodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "BALANCED",
				},
			},
		},
		{
			name: "LocationPolicy label with invalid value is processed correctly",
			metadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "invalid",
			},
			wantNodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "invalid",
				},
			},
		},
		{
			name: "LocationPolicy label with empty value is processed correctly",
			metadata: Metadata{
				gkelabels.LocationPolicyLabelKey: "",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "LoggingConfigVariant label with valid value is processed correctly",
			metadata: Metadata{
				gkelabels.LoggingConfigVariant: "MAX_THROUGHPUT",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LoggingConfig: &container.NodePoolLoggingConfig{
						VariantConfig: &container.LoggingVariantConfig{
							Variant: "MAX_THROUGHPUT",
						},
					},
				},
			},
		},
		{
			name: "LoggingConfigVariant label with empty value is processed correctly",
			metadata: Metadata{
				gkelabels.LoggingConfigVariant: "",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "Sandbox label is processed correctly",
			metadata: Metadata{
				gkelabels.SandboxLabelKey: "gvisor",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					SandboxConfig: &container.SandboxConfig{Type: "gvisor"},
				},
			},
		},
		{
			name: "Sandbox microvm label is processed correctly",
			metadata: Metadata{
				gkelabels.SandboxLabelKey: gkesandbox.MicroVMLabelValue,
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					SandboxConfig: &container.SandboxConfig{Type: "microvm"},
				},
			},
		},

		{
			name: "All self-service features are processed correctly",
			metadata: Metadata{
				gkelabels.NodePoolGroupNameLabel:            "test-value-1",
				gkelabels.WorkloadTypeLabel:                 "test-value-2",
				gkelabels.GkeConfidentialNodeType:           "test-value-4",
				gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
				gkelabels.TagsLabelKey:                      "{\"tagKeys/1234\":\"tagValues/1234\",\"test-project/test-key-1\":\"test-value-1\"}",
				gkelabels.LocationPolicyLabelKey:            "ANY",
				gkelabels.LoggingConfigVariant:              "MAX_THROUGHPUT",
				gkelabels.SandboxLabelKey:                   "gvisor",
			},
			wantNodepool: &container.NodePool{
				Autoscaling: &container.NodePoolAutoscaling{
					LocationPolicy: "ANY",
				},
				Config: &container.NodeConfig{
					ConfidentialNodes: &container.ConfidentialNodes{ConfidentialInstanceType: "test-value-4"},
					Labels: map[string]string{
						gkelabels.NodePoolGroupNameLabel:            "test-value-1",
						gkelabels.WorkloadTypeLabel:                 "test-value-2",
						gkelabels.GkeConfidentialNodeType:           "test-value-4",
						gkelabels.CapacityCheckWaitTimeSecondsLabel: "3600",
					},
					ResourceManagerTags: &container.ResourceManagerTags{
						Tags: map[string]string{
							"test-project/test-key-1": "test-value-1",
							"tagKeys/1234":            "tagValues/1234",
						},
					},
					LoggingConfig: &container.NodePoolLoggingConfig{
						VariantConfig: &container.LoggingVariantConfig{
							Variant: "MAX_THROUGHPUT",
						},
					},
					SandboxConfig: &container.SandboxConfig{Type: "gvisor"},
				},
			},
		},
		{
			name: "AcceleratorNetworkProfile label is processed correctly",
			metadata: Metadata{
				gkelabels.AcceleratorNetworkProfileLabel: "auto",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Labels: map[string]string{
						gkelabels.AcceleratorNetworkProfileLabel: "auto",
					},
				},
			},
		},
		{
			name: "Secure boot is enabled",
			metadata: Metadata{
				secureBootMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableSecureBoot: true,
						ForceSendFields:  []string{"EnableSecureBoot"},
					},
				},
			},
		},
		{
			name: "Secure boot is disabled",
			metadata: Metadata{
				secureBootMetadataKey: "false",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableSecureBoot: false,
						ForceSendFields:  []string{"EnableSecureBoot"},
					},
				},
			},
		},
		{
			name: "Integrity monitoring is enabled",
			metadata: Metadata{
				integrityMonitoringMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableIntegrityMonitoring: true,
						ForceSendFields:           []string{"EnableIntegrityMonitoring"},
					},
				},
			},
		},
		{
			name: "Integrity monitoring is disabled",
			metadata: Metadata{
				integrityMonitoringMetadataKey: "false",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableIntegrityMonitoring: false,
						ForceSendFields:           []string{"EnableIntegrityMonitoring"},
					},
				},
			},
		},
		{
			name: "Secure boot and integrity monitoring are enabled",
			metadata: Metadata{
				secureBootMetadataKey:          "true",
				integrityMonitoringMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ShieldedInstanceConfig: &container.ShieldedInstanceConfig{
						EnableSecureBoot:          true,
						EnableIntegrityMonitoring: true,
						ForceSendFields:           []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
					},
				},
			},
		},
		{
			name: "InstanceMetadata is processed correctly",
			metadata: Metadata{
				"instance-metadata.cloud.google.com/global-key": "global-val",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Metadata: map[string]string{
						"global-key": "global-val",
					},
				},
			},
		},
		{
			name: "InstanceMetadata multiple keys",
			metadata: Metadata{
				"instance-metadata.cloud.google.com/global-key":   "global-val",
				"instance-metadata.cloud.google.com/priority-key": "priority-val",
				"instance-metadata.cloud.google.com/shared-key":   "priority-shared",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Metadata: map[string]string{
						"global-key":   "global-val",
						"priority-key": "priority-val",
						"shared-key":   "priority-shared",
					},
				},
			},
		},
		{
			name: "EnableNestedVirtualization is processed correctly",
			metadata: Metadata{
				NestedVirtualizationMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						EnableNestedVirtualization: true,
						ForceSendFields:            []string{"EnableNestedVirtualization"},
					},
				},
			},
		},
		{
			name: "EnableNestedVirtualization does not duplicate ForceSendFields",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						EnableNestedVirtualization: true,
						ForceSendFields:            []string{"EnableNestedVirtualization"},
					},
				},
			},
			metadata: Metadata{
				NestedVirtualizationMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						EnableNestedVirtualization: true,
						ForceSendFields:            []string{"EnableNestedVirtualization"},
					},
				},
			},
		},
		{
			name: "EnableNestedVirtualization adds to ForceSendFields",
			nodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						ForceSendFields: []string{"OtherField"},
					},
				},
			},
			metadata: Metadata{
				NestedVirtualizationMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
						EnableNestedVirtualization: true,
						ForceSendFields:            []string{"OtherField", "EnableNestedVirtualization"},
					},
				},
			},
		},
		{
			name: "CustomImage metadata is processed correctly during NodePool creation",
			metadata: Metadata{
				CustomImageTypeMetadataKey:    "custom_containerd",
				CustomImageNameMetadataKey:    "my-custom-image",
				CustomImageProjectMetadataKey: "my-gcp-project",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ImageType: "custom_containerd",
					NodeImageConfig: &container.CustomImageConfig{
						Image:        "my-custom-image",
						ImageProject: "my-gcp-project",
					},
				},
			},
		},
		{
			name: "NodeDrainConfig is set correctly",
			metadata: Metadata{
				pdbTimeoutDurationMetadataKey:               "60s",
				graceTerminationDurationMetadataKey:         "120s",
				respectPdbDuringNodePoolDeletionMetadataKey: "true",
			},
			wantNodepool: &container.NodePool{
				NodeDrainConfig: &container.NodeDrainConfig{
					PdbTimeoutDuration:               "60s",
					GraceTerminationDuration:         "120s",
					RespectPdbDuringNodePoolDeletion: true,
					ForceSendFields:                  []string{"PdbTimeoutDuration", "GraceTerminationDuration", "RespectPdbDuringNodePoolDeletion"},
				},
			},
		},
		{
			name: "SubnetPriorities single entry with podRange sets subnetwork and podRange on nodepool",
			metadata: Metadata{
				SubnetPrioritiesKey: `[{"subnetwork":"test-subnet","podRange":"test-pod-range"}]`,
			},
			wantNodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					Subnetwork:      "test-subnet",
					PodRange:        "test-pod-range",
					ForceSendFields: []string{"Subnetwork", "PodRange"},
				},
			},
		},
		{
			name: "SubnetPriorities multi-entry list leaves nodepool NetworkConfig untouched in selfservice (populated in internal translator)",
			metadata: Metadata{
				SubnetPrioritiesKey: `[{"subnetwork":"test-subnet-a","podRange":"test-pod-range"},{"subnetwork":"test-subnet-b"}]`,
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "AdditionalNetworks feature sets additionalNodeNetworkConfigs and additionalPodNetworkConfigs on nodepool",
			metadata: Metadata{
				additionalNetworksKey: `[{"network":"net-1","subnetwork":"subnet-1","podRange":"pod-range-1"},{"network":"net-2","subnetwork":"subnet-2"}]`,
			},
			wantNodepool: &container.NodePool{
				NetworkConfig: &container.NodeNetworkConfig{
					AdditionalNodeNetworkConfigs: []*container.AdditionalNodeNetworkConfig{
						{
							Network:    "net-1",
							Subnetwork: "subnet-1",
						},
						{
							Network:    "net-2",
							Subnetwork: "subnet-2",
						},
					},
					AdditionalPodNetworkConfigs: []*container.AdditionalPodNetworkConfig{
						{
							Subnetwork:        "subnet-1",
							SecondaryPodRange: "pod-range-1",
							MaxPodsPerNode: &container.MaxPodsConstraint{
								MaxPodsPerNode: netutil.DefaultAdditionalMultiNetworkConfigMaxPodsPerNode,
							},
						},
					},
					ForceSendFields: []string{"AdditionalNodeNetworkConfigs", "AdditionalPodNetworkConfigs"},
				},
			},
		},
		{
			name: "NetworkTags feature sets tags on nodepool",
			metadata: Metadata{
				"network-tags.cloud.google.com/secure-firewall": "true",
				"network-tags.cloud.google.com/allow-ssh":       "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					Tags: []string{"allow-ssh", "secure-firewall"},
				},
			},
		},
		{
			name: "NetworkTags feature does not modify nodepool when metadata has no network-tags keys",
			metadata: Metadata{
				"unrelated-feature.cloud.google.com/foo": "true",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "NetworkTags feature ignores network-tags keys with non-true values",
			metadata: Metadata{
				"network-tags.cloud.google.com/secure-firewall": "false",
				"network-tags.cloud.google.com/allow-ssh":       "other-value",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "ContainerdConfig is set correctly",
			metadata: Metadata{
				gkelabels.ContainerdWritableCgroupsKey: "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ContainerdConfig: &container.ContainerdConfig{
						WritableCgroups: &container.WritableCgroups{
							Enabled:         true,
							ForceSendFields: []string{"Enabled"},
						},
					},
				},
			},
		},
		{
			name: "ResourceLabels feature sets resourceLabels on nodepool",
			metadata: Metadata{
				"resource-labels.cloud.google.com/env":  "production",
				"resource-labels.cloud.google.com/team": "analytics",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					ResourceLabels: map[string]string{
						"env":  "production",
						"team": "analytics",
					},
				},
			},
		},
		{
			name: "ResourceLabels feature does not modify nodepool when metadata has no resource-labels keys",
			metadata: Metadata{
				"unrelated-feature.cloud.google.com/foo": "true",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "OAuthScopes feature sets oauthScopes on nodepool",
			metadata: Metadata{
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/logging.write":  "true",
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/cloud-platform": "true",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					OauthScopes: []string{
						"https://www.googleapis.com/auth/cloud-platform",
						"https://www.googleapis.com/auth/logging.write",
					},
				},
			},
		},
		{
			name: "OAuthScopes feature does not modify nodepool when metadata has no oauth-scopes keys",
			metadata: Metadata{
				"unrelated-feature.cloud.google.com/foo": "true",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "OAuthScopes feature ignores oauth-scopes keys with non-true values",
			metadata: Metadata{
				"oauth-scopes.cloud.google.com/https://www.googleapis.com/auth/cloud-platform": "false",
			},
			wantNodepool: &container.NodePool{},
		},
		{
			name: "LocalSSDEncryptionMode is set correctly",
			metadata: Metadata{
				LocalSSDEncryptionModeMetadataKey: "EPHEMERAL_KEY_ENCRYPTION",
			},
			wantNodepool: &container.NodePool{
				Config: &container.NodeConfig{
					LocalSsdEncryptionMode: "EPHEMERAL_KEY_ENCRYPTION",
				},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			nodepool := tc.nodepool
			if nodepool == nil {
				nodepool = &container.NodePool{}
			}
			reg.UpdateNodepool(nodepool, tc.metadata)
			assert.Equal(t, tc.wantNodepool, nodepool)
		})
	}
}

// TODO(b/539947856): Remove once Giraffe experiment is concluded
func TestNestedVirtualizationDisabled(t *testing.T) {
	testCases := []struct {
		name               string
		experimentsManager experiments.Manager
	}{
		{
			name: "Giraffe Direct Launch flag disabled",
			experimentsManager: experiments.NewMockManagerWithOptions(
				version.Version{1, 30, 0, 0},
				map[string]bool{
					experiments.EnableNestedVirtualizationEnabledFlag: false,
				},
				map[string]string{},
			),
		},
		{
			name: "MinCAVersion flag condition not met",
			experimentsManager: experiments.NewMockManagerWithOptions(
				version.Version{1, 28, 0, 0},
				map[string]bool{
					experiments.EnableNestedVirtualizationEnabledFlag: true,
				},
				map[string]string{
					experiments.EnableNestedVirtualizationMinCAVersionFlag: "1.30.0-gke.0",
				},
			),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := NewRegistry(tc.experimentsManager)

			t.Run("FromNodepool", func(t *testing.T) {
				np := &container.NodePool{
					Name: "np-with-nv",
					Config: &container.NodeConfig{
						AdvancedMachineFeatures: &container.AdvancedMachineFeatures{
							EnableNestedVirtualization: true,
						},
					},
				}
				meta := reg.NodepoolMetadata(np)
				_, ok := meta[NestedVirtualizationMetadataKey]
				assert.False(t, ok, "FromNodepool should not extract NestedVirtualizationMetadataKey when feature is disabled")
			})

			t.Run("FromPriority", func(t *testing.T) {
				p := v1.Priority{
					EnableNestedVirtualization: ptr.To(true),
				}
				meta := reg.PriorityMetadata(p)
				_, ok := meta[NestedVirtualizationMetadataKey]
				assert.False(t, ok, "FromPriority should not extract NestedVirtualizationMetadataKey when feature is disabled")
			})

			t.Run("ToNodepool", func(t *testing.T) {
				nodepool := &container.NodePool{
					Name: "test-pool",
					Config: &container.NodeConfig{
						MachineType: "n2-standard-4",
					},
				}
				expectedNodepool := &container.NodePool{
					Name: "test-pool",
					Config: &container.NodeConfig{
						MachineType: "n2-standard-4",
					},
				}

				reg.UpdateNodepool(nodepool, Metadata{})
				assert.Equal(t, expectedNodepool, nodepool, "UpdateNodepool should not modify nodepool when feature is disabled")

				fakeMetadata := Metadata{
					NestedVirtualizationMetadataKey: "true",
				}
				reg.UpdateNodepool(nodepool, fakeMetadata)
				assert.Equal(t, expectedNodepool, nodepool, "UpdateNodepool should not modify nodepool even if metadata contains key when feature is disabled")
			})
		})
	}
}

func TestArrayFeaturesMatchingUnordered(t *testing.T) {
	reg := newTestRegistry()

	t.Run("NetworkTags matches regardless of order and reconstructs sorted", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NodePoolConfig: &v1.NodePoolConfig{
				NetworkTags: []string{"hello", "lessgo"},
			},
		}
		np := &container.NodePool{
			Config: &container.NodeConfig{
				Tags: []string{"lessgo", "hello"},
			},
		}
		specMetadata := reg.ComputeClassSpecMetadata(spec)
		npMetadata := reg.NodepoolMetadata(np)
		assert.Equal(t, specMetadata, npMetadata)

		targetNp := &container.NodePool{}
		reg.UpdateNodepool(targetNp, specMetadata)
		assert.Equal(t, []string{"hello", "lessgo"}, targetNp.Config.Tags)
	})

	t.Run("OAuthScopes matches regardless of order and reconstructs sorted", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NodePoolConfig: &v1.NodePoolConfig{
				OAuthScopes: []string{"https://www.googleapis.com/auth/devstorage.read_only", "https://www.googleapis.com/auth/compute"},
			},
		}
		np := &container.NodePool{
			Config: &container.NodeConfig{
				OauthScopes: []string{"https://www.googleapis.com/auth/compute", "https://www.googleapis.com/auth/devstorage.read_only"},
			},
		}
		specMetadata := reg.ComputeClassSpecMetadata(spec)
		npMetadata := reg.NodepoolMetadata(np)
		assert.Equal(t, specMetadata, npMetadata)

		targetNp := &container.NodePool{}
		reg.UpdateNodepool(targetNp, specMetadata)
		assert.Equal(t, []string{"https://www.googleapis.com/auth/compute", "https://www.googleapis.com/auth/devstorage.read_only"}, targetNp.Config.OauthScopes)
	})

	t.Run("AdditionalNetworks round-trip from spec to nodepool and back", func(t *testing.T) {
		spec := v1.ComputeClassSpec{
			NetworkConfig: &v1.NetworkConfig{
				AdditionalNetworks: []v1.AdditionalNetwork{
					{
						Name: "net-1",
						SubnetPriorities: []v1.SubnetPriority{
							{
								Name:     "subnet-1",
								PodRange: "pod-range-1",
							},
						},
					},
					{
						Name: "net-2",
						SubnetPriorities: []v1.SubnetPriority{
							{
								Name: "subnet-2",
							},
						},
					},
				},
			},
		}
		specMetadata := reg.ComputeClassSpecMetadata(spec)

		targetNp := &container.NodePool{}
		reg.UpdateNodepool(targetNp, specMetadata)
		assert.Equal(t, []*container.AdditionalNodeNetworkConfig{
			{
				Network:    "net-1",
				Subnetwork: "subnet-1",
			},
			{
				Network:    "net-2",
				Subnetwork: "subnet-2",
			},
		}, targetNp.NetworkConfig.AdditionalNodeNetworkConfigs)
		assert.Equal(t, []*container.AdditionalPodNetworkConfig{
			{
				Subnetwork:        "subnet-1",
				SecondaryPodRange: "pod-range-1",
				MaxPodsPerNode: &container.MaxPodsConstraint{
					MaxPodsPerNode: netutil.DefaultAdditionalMultiNetworkConfigMaxPodsPerNode,
				},
			},
		}, targetNp.NetworkConfig.AdditionalPodNetworkConfigs)

		npMetadata := reg.NodepoolMetadata(targetNp)
		assert.Equal(t, specMetadata[additionalNetworksKey], npMetadata[additionalNetworksKey])
	})
}

func TestImageStreamingToNodepoolMarshalJSON(t *testing.T) {
	testCases := []struct {
		name     string
		initial  *container.NodePool
		metadata Metadata
		wantJSON string
	}{
		{
			name:     "explicitly disabled marshals enabled false",
			initial:  &container.NodePool{},
			metadata: Metadata{gkelabels.ImageStreamingLabelKey: "false"},
			wantJSON: `{"enabled":false}`,
		},
		{
			name: "disabled override clears NullFields",
			initial: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{
						Enabled:    true,
						NullFields: []string{"Enabled"},
					},
				},
			},
			metadata: Metadata{gkelabels.ImageStreamingLabelKey: "false"},
			wantJSON: `{"enabled":false}`,
		},
		{
			name: "enabled override clears NullFields",
			initial: &container.NodePool{
				Config: &container.NodeConfig{
					GcfsConfig: &container.GcfsConfig{
						NullFields: []string{"Enabled"},
					},
				},
			},
			metadata: Metadata{gkelabels.ImageStreamingLabelKey: "true"},
			wantJSON: `{"enabled":true}`,
		},
	}

	reg := NewRegistry(nil)
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg.UpdateNodepool(tc.initial, tc.metadata)
			if !assert.NotNil(t, tc.initial.Config) || !assert.NotNil(t, tc.initial.Config.GcfsConfig) {
				return
			}
			assert.Empty(t, tc.initial.Config.GcfsConfig.NullFields)
			raw, err := json.Marshal(tc.initial.Config.GcfsConfig)
			assert.NoError(t, err)
			assert.JSONEq(t, tc.wantJSON, string(raw))
		})
	}
}
