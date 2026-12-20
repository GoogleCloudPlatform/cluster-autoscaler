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
	"fmt"
	"slices"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
)

// imageStreaming is a self-service feature which lets users enable or disable container image streaming in CCC definitions.
// NAP-created node pools will have image streaming configured via GcfsConfig field.
// https://cloud.google.com/kubernetes-engine/docs/reference/rest/v1/GcfsConfig
type imageStreaming struct {
	internalFeatureDefaultImplementation
}

func newImageStreaming() feature {
	return &imageStreaming{}
}

// FromNodepool returns metadata with image streaming state if GcfsConfig is set on the node pool.
func (w *imageStreaming) FromNodepool(pool *gke_api_beta.NodePool) Metadata {
	if pool == nil || pool.Config == nil || pool.Config.GcfsConfig == nil {
		return nil
	}
	return Metadata{gkelabels.ImageStreamingLabelKey: fmt.Sprintf("%v", pool.Config.GcfsConfig.Enabled)}
}

// FromCccSpec returns metadata with image streaming state if it is set in the CCC definition.
func (w *imageStreaming) FromCccSpec(spec v1.ComputeClassSpec) Metadata {
	if spec.NodePoolConfig == nil || spec.NodePoolConfig.ImageStreaming == nil {
		return nil
	}
	return Metadata{gkelabels.ImageStreamingLabelKey: fmt.Sprintf("%v", spec.NodePoolConfig.ImageStreaming.Enabled)}
}

// ToNodepool enables or disables image streaming in the node pool if metadata contains the image-streaming label.
func (w *imageStreaming) ToNodepool(pool *gke_api_beta.NodePool, metadata Metadata) {
	val, found := metadata[gkelabels.ImageStreamingLabelKey]
	if !found || (val != "true" && val != "false") {
		return
	}
	if pool.Config == nil {
		pool.Config = &gke_api_beta.NodeConfig{}
	}
	if pool.Config.GcfsConfig == nil {
		pool.Config.GcfsConfig = &gke_api_beta.GcfsConfig{}
	}
	pool.Config.GcfsConfig.Enabled = val == "true"
	if !slices.Contains(pool.Config.GcfsConfig.ForceSendFields, "Enabled") {
		pool.Config.GcfsConfig.ForceSendFields = append(pool.Config.GcfsConfig.ForceSendFields, "Enabled")
	}
	if len(pool.Config.GcfsConfig.NullFields) > 0 {
		pool.Config.GcfsConfig.NullFields = slices.DeleteFunc(pool.Config.GcfsConfig.NullFields, func(f string) bool {
			return f == "Enabled"
		})
		if len(pool.Config.GcfsConfig.NullFields) == 0 {
			pool.Config.GcfsConfig.NullFields = nil
		}
	}
}

// FromPriority Not implemented, because ImageStreaming is set at the level of NodePoolConfig, not at the level of priorities.
func (w *imageStreaming) FromPriority(p v1.Priority) Metadata {
	return nil
}

// ToNodePoolLabels Labels are not needed for image streaming.
func (w *imageStreaming) ToNodePoolLabels(labels map[string]string, metadata Metadata) {
}

// FromLabelRequirements Labels are not needed for image streaming.
func (w *imageStreaming) FromLabelRequirements(_ podrequirements.LabelRequirements) Metadata {
	return nil
}
