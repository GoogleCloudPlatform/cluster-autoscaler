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
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"

	gcev1 "google.golang.org/api/compute/v1"
	gkeapibeta "google.golang.org/api/container/v1beta1"
	"google.golang.org/api/googleapi"
	apiv1 "k8s.io/api/core/v1"
	gceinternal "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
)

const (
	defaultKubeReserved       = "cpu=100m,memory=256Mi,ephemeral-storage=1Gi"
	evictionHardForAutoscaler = "memory=100Mi,ephemeral-storage=10%"
	evictionHardForKubelet    = "memory<100Mi,ephemeral-storage<10%"
	defaultOS                 = "linux"
	defaultOSDistribution     = "cos"
)

var defaultMachineConfigProvider = machinetypes.NewMachineConfigProvider(nil)

// buildInstanceTemplateFromRequest constructs a GCE InstanceTemplate from a GKE NodePool request.
// It maps the GKE NodePool configuration (e.g., machine type, disk size, labels, taints, accelerators)
// into the corresponding GCE InstanceTemplate properties.
func buildInstanceTemplateFromRequest(project, templateName string, np *gkeapibeta.NodePool) (*gcev1.InstanceTemplate, error) {
	config := np.Config
	if config == nil {
		return nil, fmt.Errorf("no config available in node pool %s", np.Name)
	}

	// Resolve accelerators early to use in labels and env vars
	accelerators := buildAccelerators(config)

	machineType := config.MachineType
	diskSize := config.DiskSizeGb

	kubeLabels := buildKubeLabels(np, accelerators)
	kubeLabelsStr := toKubeLabelString(kubeLabels)
	taintsStr := toKubeTaintString(config.Taints)

	var autoscalerEnvVars []string

	commonEnvVars := []string{
		fmt.Sprintf("os=%s", defaultOS),
		fmt.Sprintf("os_distribution=%s", defaultOSDistribution),
		fmt.Sprintf("arch=%s", systemArchitecture(machineType)),
		fmt.Sprintf("node_labels=%s", kubeLabelsStr),
		fmt.Sprintf("node_taints=%s", taintsStr),
		fmt.Sprintf("kube_reserved=%s", defaultKubeReserved),
		fmt.Sprintf("evictionHard=%s", evictionHardForAutoscaler),
	}

	var tpuCount int64
	for _, acc := range accelerators {
		if !strings.HasPrefix(acc.AcceleratorType, "nvidia") {
			tpuCount += acc.AcceleratorCount
		}
	}
	if tpuCount > 0 {
		commonEnvVars = append(commonEnvVars, fmt.Sprintf("extended_resources=google.com/tpu=%d", tpuCount))
	}

	autoscalerEnvVars = append(autoscalerEnvVars, commonEnvVars...)

	var kubeletArgs []string
	kubeletArgs = append(kubeletArgs, fmt.Sprintf("--kube-reserved=%s", defaultKubeReserved))
	kubeletArgs = append(kubeletArgs, fmt.Sprintf("--eviction-hard=%s", evictionHardForKubelet))

	var kubeEnvStringBuilder strings.Builder
	_, _ = fmt.Fprintf(&kubeEnvStringBuilder, "AUTOSCALER_ENV_VARS: %s\n", strings.Join(autoscalerEnvVars, ";"))
	_, _ = fmt.Fprintf(&kubeEnvStringBuilder, "NODE_LABELS: %s\n", kubeLabelsStr)
	_, _ = fmt.Fprintf(&kubeEnvStringBuilder, "NODE_TAINTS: %s\n", taintsStr)
	_, _ = fmt.Fprintf(&kubeEnvStringBuilder, "KUBELET_ARGS: %s\n", strings.Join(kubeletArgs, " "))
	if np.Version != "" {
		_, _ = fmt.Fprintf(&kubeEnvStringBuilder, "KUBELET_VERSION: v%s\n", np.Version)
	}

	metadataItems := []*gcev1.MetadataItems{
		{
			Key:   "kube-env",
			Value: googleapi.String(kubeEnvStringBuilder.String()),
		},
	}

	disks := []*gcev1.AttachedDisk{
		{
			Boot: true,
			InitializeParams: &gcev1.AttachedDiskInitializeParams{
				DiskSizeGb: diskSize,
			},
		},
	}
	for i := 0; i < int(config.LocalSsdCount); i++ {
		disks = append(disks, &gcev1.AttachedDisk{
			Type: "SCRATCH",
		})
	}

	serviceAccounts := []*gcev1.ServiceAccount{
		{
			Email:  "default",
			Scopes: []string{"https://www.googleapis.com/auth/cloud-platform"},
		},
	}

	properties := &gcev1.InstanceProperties{
		MachineType:       machineType,
		Disks:             disks,
		Metadata:          &gcev1.Metadata{Items: metadataItems},
		ServiceAccounts:   serviceAccounts,
		MinCpuPlatform:    config.MinCpuPlatform,
		GuestAccelerators: accelerators,
	}

	if config.ReservationAffinity != nil {
		properties.ReservationAffinity = &gcev1.ReservationAffinity{
			ConsumeReservationType: config.ReservationAffinity.ConsumeReservationType,
			Key:                    config.ReservationAffinity.Key,
			Values:                 config.ReservationAffinity.Values,
		}
	}

	// Hash the template name to generate a deterministic unique Id.
	hash := fnv.New64a()
	hash.Write([]byte(templateName))
	templateId := hash.Sum64()

	return &gcev1.InstanceTemplate{
		Id:         templateId,
		Name:       templateName,
		SelfLink:   fmt.Sprintf("https://www.googleapis.com/compute/v1/projects/%s/global/instanceTemplates/%s", project, templateName),
		Properties: properties,
	}, nil
}

// systemArchitecture returns the system architecture (e.g. amd64, arm64) of the machine type's family, as
// advertised in the AUTOSCALER_ENV_VARS of the kube-env. Unknown machine types default to amd64.
func systemArchitecture(machineType string) string {
	family, err := defaultMachineConfigProvider.GetMachineFamilyFromMachineName(machineType)
	if err != nil {
		return gceinternal.DefaultArch.Name()
	}
	if arch := family.SystemArchitecture(); arch != gceinternal.UnknownArch {
		return arch.Name()
	}
	return gceinternal.DefaultArch.Name()
}

func buildKubeLabels(np *gkeapibeta.NodePool, accelerators []*gcev1.AcceleratorConfig) map[string]string {
	config := np.Config
	kubeLabels := map[string]string{
		"cloud.google.com/gke-nodepool":        np.Name,
		"cloud.google.com/gke-os-distribution": strings.ToLower(config.ImageType),
	}
	if mfName, err := gceinternal.GetMachineFamily(config.MachineType); err == nil && mfName != "" {
		kubeLabels[gkelabels.MachineFamilyLabel] = mfName
	}
	// GKE labels the nodes of Spot and preemptible node pools with the corresponding preemption label.
	if config.Spot {
		kubeLabels[gkelabels.SpotLabel] = gkelabels.PreemptionValue
	}
	if config.Preemptible {
		kubeLabels[gkelabels.PreemptibleLabel] = gkelabels.PreemptionValue
	}
	for k, v := range config.Labels {
		kubeLabels[k] = v
	}
	if np.PlacementPolicy != nil {
		kubeLabels[gkelabels.PolicyLabel] = np.PlacementPolicy.PolicyName
		if np.PlacementPolicy.TpuTopology != "" {
			kubeLabels[gkelabels.TPUTopologyLabel] = np.PlacementPolicy.TpuTopology
		}
	}
	for _, acc := range accelerators {
		if strings.HasPrefix(acc.AcceleratorType, "nvidia") {
			kubeLabels[gkelabels.GPULabel] = acc.AcceleratorType
		} else {
			kubeLabels[gkelabels.TPULabel] = acc.AcceleratorType
			// GKE labels single-host TPU nodes with the topology of their machine type. Multi-host
			// nodes already have the slice topology of their placement policy.
			if _, found := kubeLabels[gkelabels.TPUTopologyLabel]; !found {
				if topology, ok := defaultMachineConfigProvider.GetSingleHostTopology(config.MachineType); ok {
					kubeLabels[gkelabels.TPUTopologyLabel] = topology
				}
			}
		}
		kubeLabels[gkelabels.AcceleratorCountLabel] = strconv.FormatInt(acc.AcceleratorCount, 10)
	}
	return kubeLabels
}

func buildAccelerators(config *gkeapibeta.NodeConfig) []*gcev1.AcceleratorConfig {
	accelerators := make([]*gcev1.AcceleratorConfig, 0)
	for _, acc := range config.Accelerators {
		accelerators = append(accelerators, &gcev1.AcceleratorConfig{
			AcceleratorType:  acc.AcceleratorType,
			AcceleratorCount: acc.AcceleratorCount,
		})
	}
	if len(accelerators) == 0 {
		mtInfo, err := defaultMachineConfigProvider.ToMachineType(config.MachineType)
		if err == nil {
			if mtInfo.HasFixedGPU() {
				accelerators = append(accelerators, &gcev1.AcceleratorConfig{
					AcceleratorType:  mtInfo.GpuType(),
					AcceleratorCount: int64(mtInfo.FixedGpuCount()),
				})
			} else {
				tpuType, tpuCount := mtInfo.TpuConfig()
				if tpuType != "" && tpuCount > 0 {
					accelerators = append(accelerators, &gcev1.AcceleratorConfig{
						AcceleratorType:  tpuType,
						AcceleratorCount: tpuCount,
					})
				}
			}
		}
	}
	return accelerators
}

func toKubeLabelString(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	var parts []string
	for k, v := range labels {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func toKubeTaintString(taints []*gkeapibeta.NodeTaint) string {
	if len(taints) == 0 {
		return ""
	}
	var parts []string
	for _, t := range taints {
		parts = append(parts, fmt.Sprintf("%s=%s:%s", t.Key, t.Value, toKubeTaintEffect(t.Effect)))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func toKubeTaintEffect(effect string) string {
	switch effect {
	case "NO_SCHEDULE":
		return string(apiv1.TaintEffectNoSchedule)
	case "PREFER_NO_SCHEDULE":
		return string(apiv1.TaintEffectPreferNoSchedule)
	case "NO_EXECUTE":
		return string(apiv1.TaintEffectNoExecute)
	default:
		return effect
	}
}
