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
	"slices"
	"strconv"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
)

const (
	secureBootMetadataKey          = "ShieldedInstanceConfigEnableSecureBoot"
	integrityMonitoringMetadataKey = "ShieldedInstanceConfigEnableIntegrityMonitoring"
)

// ShieldedInstanceConfig returns base with the Secure Boot and Integrity
// Monitoring settings from metadata applied. It returns nil if both base and
// the settings are unset.
//
// base is not modified.
func ShieldedInstanceConfig(base *gke_api_beta.ShieldedInstanceConfig, metadata Metadata) *gke_api_beta.ShieldedInstanceConfig {
	secureBoot, hasSecureBoot := metadata[secureBootMetadataKey]
	integrityMonitoring, hasIntegrityMonitoring := metadata[integrityMonitoringMetadataKey]
	if base == nil && !hasSecureBoot && !hasIntegrityMonitoring {
		return nil
	}

	var result gke_api_beta.ShieldedInstanceConfig
	if base != nil {
		result = *base
		result.ForceSendFields = slices.Clone(base.ForceSendFields)
		result.NullFields = slices.Clone(base.NullFields)
	}
	if !hasSecureBoot && !hasIntegrityMonitoring {
		return &result
	}

	if hasSecureBoot {
		result.EnableSecureBoot = secureBoot == "true"
		markOverride(&result, "EnableSecureBoot")
	}
	if hasIntegrityMonitoring {
		result.EnableIntegrityMonitoring = integrityMonitoring == "true"
		markOverride(&result, "EnableIntegrityMonitoring")
	}
	return &result
}

func markOverride(cfg *gke_api_beta.ShieldedInstanceConfig, name string) {
	if !slices.Contains(cfg.ForceSendFields, name) {
		cfg.ForceSendFields = append(cfg.ForceSendFields, name)
	}
	// gensupport.MarshalJSON checks NullFields before ForceSendFields
	// (errors on true, emits null for false).
	if len(cfg.NullFields) == 0 {
		return
	}
	cfg.NullFields = slices.DeleteFunc(cfg.NullFields, func(f string) bool {
		return f == name
	})
	if len(cfg.NullFields) == 0 {
		cfg.NullFields = nil
	}
}

// secureBootFeature is a self-service feature that enables ShieldedInstanceConfig
// for NAP-created node pools.
type secureBootFeature struct {
	internalFeatureDefaultImplementation
}

func newSecureBootFeature() feature {
	return &secureBootFeature{}
}

func (w *secureBootFeature) FromNodepool(pool *gke_api_beta.NodePool) Metadata {
	if pool == nil || pool.Config == nil || pool.Config.ShieldedInstanceConfig == nil {
		return nil
	}
	m := make(Metadata)
	m[secureBootMetadataKey] = strconv.FormatBool(pool.Config.ShieldedInstanceConfig.EnableSecureBoot)
	m[integrityMonitoringMetadataKey] = strconv.FormatBool(pool.Config.ShieldedInstanceConfig.EnableIntegrityMonitoring)
	return m
}

func (w *secureBootFeature) FromCccSpec(spec v1.ComputeClassSpec) Metadata {
	if spec.NodePoolAutoCreation == nil || spec.NodePoolAutoCreation.ShieldedInstanceConfig == nil {
		return nil
	}
	sic := spec.NodePoolAutoCreation.ShieldedInstanceConfig
	m := make(Metadata)
	if sic.EnableSecureBoot != nil {
		m[secureBootMetadataKey] = strconv.FormatBool(*sic.EnableSecureBoot)
	}
	if sic.EnableIntegrityMonitoring != nil {
		m[integrityMonitoringMetadataKey] = strconv.FormatBool(*sic.EnableIntegrityMonitoring)
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

func (w *secureBootFeature) ToNodepool(pool *gke_api_beta.NodePool, metadata Metadata) {
	var base *gke_api_beta.ShieldedInstanceConfig
	if pool.Config != nil {
		base = pool.Config.ShieldedInstanceConfig
	}
	config := ShieldedInstanceConfig(base, metadata)
	if config == nil {
		return
	}
	if pool.Config == nil {
		pool.Config = &gke_api_beta.NodeConfig{}
	}
	pool.Config.ShieldedInstanceConfig = config
}

func (w *secureBootFeature) FromPriority(p v1.Priority) Metadata {
	return nil
}

func (w *secureBootFeature) ToNodePoolLabels(labels map[string]string, metadata Metadata) {
}

func (w *secureBootFeature) FromLabelRequirements(_ podrequirements.LabelRequirements) Metadata {
	return nil
}
