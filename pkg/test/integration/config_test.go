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

package integration

import (
	"testing"

	"github.com/stretchr/testify/assert"
	gke_api_beta "google.golang.org/api/container/v1beta1"
)

func TestResolveClusterNetworkConfig(t *testing.T) {
	tests := []struct {
		name      string
		projectID string
		overrides []Option[*gke_api_beta.Cluster]
		want      *gke_api_beta.NetworkConfig
	}{
		{
			name:      "default_network_from_project_id",
			projectID: "custom-project",
			want: &gke_api_beta.NetworkConfig{
				Network: "projects/custom-project/global/networks/default",
			},
		},
		{
			name: "preserves_default_network_on_override",
			overrides: []Option[*gke_api_beta.Cluster]{
				func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
					c.NetworkConfig.DatapathProvider = "ADVANCED_DATAPATH"
					c.NetworkConfig.DnsConfig = &gke_api_beta.DNSConfig{ClusterDns: "CLOUD_DNS"}
					return c
				},
			},
			want: &gke_api_beta.NetworkConfig{
				Network:          "projects/test-project/global/networks/default",
				DatapathProvider: "ADVANCED_DATAPATH",
				DnsConfig:        &gke_api_beta.DNSConfig{ClusterDns: "CLOUD_DNS"},
			},
		},
		{
			name: "allows_override_to_clear_network_config",
			overrides: []Option[*gke_api_beta.Cluster]{
				func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
					c.NetworkConfig = nil
					return c
				},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewTestConfig()
			if tc.projectID != "" {
				cfg.WithProjectID(tc.projectID)
			}
			cfg.WithClusterOverrides(tc.overrides...)

			resolved := cfg.ResolveCluster()
			assert.Equal(t, tc.want, resolved.NetworkConfig)
			assert.Nil(t, cfg.Cluster.NetworkConfig)
		})
	}
}

func TestResolveClusterDeepCopiesNetworkConfig(t *testing.T) {
	cfg := NewTestConfig()
	cfg.Cluster.NetworkConfig = &gke_api_beta.NetworkConfig{
		Network:   "projects/test-project/global/networks/vpc-1",
		DnsConfig: &gke_api_beta.DNSConfig{ClusterDns: "KUBE_DNS", ForceSendFields: []string{"ClusterDns"}},
	}
	cfg.WithClusterOverrides(func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.NetworkConfig.DnsConfig.ClusterDns = "CLOUD_DNS"
		c.NetworkConfig.DnsConfig.ForceSendFields[0] = "Mutated"
		return c
	})

	resolved := cfg.ResolveCluster()
	assert.Equal(t, "CLOUD_DNS", resolved.NetworkConfig.DnsConfig.ClusterDns)
	assert.Equal(t, "KUBE_DNS", cfg.Cluster.NetworkConfig.DnsConfig.ClusterDns)
	assert.Equal(t, []string{"ClusterDns"}, cfg.Cluster.NetworkConfig.DnsConfig.ForceSendFields)
}
