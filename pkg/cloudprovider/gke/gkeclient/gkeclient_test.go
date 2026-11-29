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

package gkeclient

import (
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

func newTestSelfServiceRegistry() *selfservice.Registry {
	reg := selfservice.NewRegistry(experiments.NewMockManagerWithOptions(
		version.Version{1, 30, 0, 0},
		map[string]bool{
			experiments.EnableNestedVirtualizationEnabledFlag: true,
		},
		map[string]string{},
	))
	reg.SetCloudProvider(&mockCloudProvider{
		isPSC:              true,
		defaultPrivateNode: false,
		isAutopilot:        false,
	})
	return reg
}

type mockCloudProvider struct {
	isPSC              bool
	defaultPrivateNode bool
	isAutopilot        bool
}

func (m *mockCloudProvider) IsClusterUsingPSCInfrastructure() bool {
	return m.isPSC
}

func (m *mockCloudProvider) GetDefaultEnablePrivateNodes() bool {
	return m.defaultPrivateNode
}

func (m *mockCloudProvider) IsAutopilotEnabled() bool {
	return m.isAutopilot
}
