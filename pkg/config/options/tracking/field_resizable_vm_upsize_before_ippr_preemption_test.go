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

package tracking

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

func TestResizableVmUpsizeBeforeIpprPreemptionEnabledFieldSetValueFromClusterProto(t *testing.T) {
	alphaCluster := gkeclient.Cluster{KubernetesAlphaEnabled: true, ClusterVersion: "1.37.2-gke.100"}
	bothExperiments := map[string]bool{
		experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag:      true,
		experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true,
	}
	testCases := []struct {
		name             string
		fixerDisabled    bool
		cluster          gkeclient.Cluster
		experimentValues map[string]bool
		wantValue        bool
		wantErr          bool
	}{
		{
			name:    "alpha cluster, no experiments - disabled by default",
			cluster: alphaCluster,
		},
		{
			name:             "alpha cluster, MinCAVersion experiment true - enabled",
			cluster:          alphaCluster,
			experimentValues: map[string]bool{experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true},
			wantValue:        true,
		},
		{
			name:             "alpha cluster, both experiments true - enabled",
			cluster:          alphaCluster,
			experimentValues: bothExperiments,
			wantValue:        true,
		},
		{
			name:    "alpha cluster, Enabled experiment false - disabled",
			cluster: alphaCluster,
			experimentValues: map[string]bool{
				experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag:      false,
				experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true,
			},
		},
		{
			name:    "alpha cluster, MinCAVersion experiment false - disabled",
			cluster: alphaCluster,
			experimentValues: map[string]bool{
				experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag:      true,
				experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: false,
			},
		},
		{
			name:             "alpha cluster, resizable VM fixer disabled - disabled",
			fixerDisabled:    true,
			cluster:          alphaCluster,
			experimentValues: bothExperiments,
		},
		{
			name:             "1.37 non-alpha cluster - disabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "1.37.2-gke.100"},
			experimentValues: bothExperiments,
		},
		{
			name:             "1.38 cluster - enabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "1.38.0-gke.100"},
			experimentValues: bothExperiments,
			wantValue:        true,
		},
		{
			name:             "2.0 cluster - enabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "2.0.0-gke.100"},
			experimentValues: bothExperiments,
			wantValue:        true,
		},
		{
			name:             "1.38 cluster emulating 1.37 during safer upgrade - disabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "1.38.0-gke.100", EmulatedClusterVersion: "1.37"},
			experimentValues: bothExperiments,
		},
		{
			name:             "1.39 cluster emulating 1.38 - enabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "1.39.0-gke.100", EmulatedClusterVersion: "1.38"},
			experimentValues: bothExperiments,
			wantValue:        true,
		},
		{
			name:             "2.1 cluster emulating 2.0 - enabled",
			cluster:          gkeclient.Cluster{ClusterVersion: "2.1.0-gke.100", EmulatedClusterVersion: "2.0"},
			experimentValues: bothExperiments,
			wantValue:        true,
		},
		{
			name:             "unknown cluster version - disabled",
			cluster:          gkeclient.Cluster{},
			experimentValues: bothExperiments,
		},
		{
			name:             "unparsable cluster version - disabled with error",
			cluster:          gkeclient.Cluster{ClusterVersion: "not-a-version"},
			experimentValues: bothExperiments,
			wantErr:          true,
		},
		{
			name:             "unparsable emulated cluster version - disabled with error",
			cluster:          gkeclient.Cluster{ClusterVersion: "1.38.0-gke.100", EmulatedClusterVersion: "not-a-version"},
			experimentValues: bothExperiments,
			wantErr:          true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			experimentsManager := experiments.NewMockManagerWithOptions(version.Version{}, tc.experimentValues, nil)
			optsFromFlags := internalopts.AutoscalingOptions{InternalOptions: internalopts.InternalOptions{EkvmsFixerEnabled: !tc.fixerDisabled}}

			optsToModify := internalopts.AutoscalingOptions{
				InternalOptions: internalopts.InternalOptions{
					ResizableVmUpsizeBeforeIpprPreemptionEnabled: !tc.wantValue,
				},
			}
			err := resizableVmUpsizeBeforeIpprPreemptionEnabledField.setValueFromClusterProto(optsFromFlags, experimentsManager, tc.cluster, &optsToModify)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			assert.Equal(t, tc.wantValue, optsToModify.ResizableVmUpsizeBeforeIpprPreemptionEnabled)
			assert.Equal(t, fmt.Sprintf("%v", tc.wantValue), resizableVmUpsizeBeforeIpprPreemptionEnabledField.getValueStr(optsToModify))
		})
	}
}
