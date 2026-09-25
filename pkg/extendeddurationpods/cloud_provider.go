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

package extendeddurationpods

import (
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
)

// CloudProvider is declared locally to match a function existing processor.ProcessorsCloudProvider
// since there is import cycle dependency issue since processor import parts of edps/
type CloudProvider interface {
	GetClusterVersion() string
	GetEmulatedClusterVersion() string
	GetTargetNodeVersion() string
	GetGkeMigs() []*gke.GkeMig
	// IsAutopilotEnabled returns whether the cluster is an Autopilot cluster.
	IsAutopilotEnabled() bool
	// GkeMigForNode returns the MIG a given node belongs to, or nil if the
	// MIG is not autoscaled.
	GkeMigForNode(node *apiv1.Node) (*gke.GkeMig, error)
}

// needsVersionChange returns whether a node or MIG running nodeVersion needs a
// version change to match the expected EDP node version.
// When targetNodeVersion is set, it takes precedence over
// emulatedClusterVersion and clusterVersion: Cluster Server creates new node
// pools at targetNodeVersion (and enforces targetNodeVersion minor <= emulated
// minor), while GKE reconciles existing node pools to targetNodeVersion in both
// directions (upgrades and downgrades).
// During phase 1 of a rollback-safe control plane upgrade without
// targetNodeVersion, the control plane emulates the previous minor version and
// new nodes are created at that minor, so only versions below the emulated
// minor need a change.
// Otherwise, only versions below clusterVersion need a change.
func needsVersionChange(nodeVersion version.Version, clusterVersion, emulatedClusterVersion, targetNodeVersion string) (bool, error) {
	if targetNodeVersion != "" {
		tVersion, err := version.FromString(targetNodeVersion)
		if err != nil {
			return false, err
		}
		// GKE reconciles node pools to the TNV in both directions.
		return nodeVersion != tVersion, nil
	}
	if emulatedClusterVersion != "" {
		emulatedVersion, err := version.MinorVersionFromString(emulatedClusterVersion)
		if err != nil {
			return false, err
		}
		return nodeVersion.MinorVersion().LessThan(emulatedVersion), nil
	}
	cVersion, err := version.FromString(clusterVersion)
	if err != nil {
		return false, err
	}
	return nodeVersion.LessThan(cVersion), nil
}
