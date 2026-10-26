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
	"testing"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
)

func TestNeedsVersionChange(t *testing.T) {
	testCases := []struct {
		name                   string
		nodeVersion            string
		clusterVersion         string
		emulatedClusterVersion string
		targetNodeVersion      string
		want                   bool
		wantErr                bool
	}{
		{
			name:              "tnv only: node at target node version",
			nodeVersion:       "1.34.9-gke.1655001",
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
			want:              false,
		},
		{
			name:              "tnv only: node at target node version with v prefix",
			nodeVersion:       "v1.34.9-gke.1655001",
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
			want:              false,
		},
		{
			name:              "tnv only: node below target node version",
			nodeVersion:       "1.33.9-gke.1000000",
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
			want:              true,
		},
		{
			name:              "tnv only: node above target node version (downgrade)",
			nodeVersion:       "1.35.6-gke.1250000",
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "1.34.9-gke.1655001",
			want:              true,
		},
		{
			name:              "tnv only: invalid target node version",
			nodeVersion:       "1.34.9-gke.1655001",
			clusterVersion:    "1.35.6-gke.1250000",
			targetNodeVersion: "invalid-version",
			wantErr:           true,
		},
		{
			name:                   "tnv and emulated (same minor): node at tnv",
			nodeVersion:            "1.34.9-gke.1655001",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.34.9-gke.1655001",
			want:                   false,
		},
		{
			name:                   "tnv and emulated (same minor): node at emulated minor with lower patch than tnv",
			nodeVersion:            "1.34.8-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.34.9-gke.1655001",
			want:                   true,
		},
		{
			name:                   "tnv and emulated (same minor): node at emulated minor with higher patch than tnv",
			nodeVersion:            "1.34.10-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.34.9-gke.1655001",
			want:                   true,
		},
		{
			name:                   "tnv and emulated (same minor): node below emulated minor",
			nodeVersion:            "1.33.9-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.34.9-gke.1655001",
			want:                   true,
		},
		{
			name:                   "tnv below emulated minor: node at tnv is not flagged",
			nodeVersion:            "1.33.9-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.33.9-gke.1000000",
			want:                   false,
		},
		{
			name:                   "tnv below emulated minor: node at emulated minor above tnv is flagged for downgrade",
			nodeVersion:            "1.34.9-gke.1655001",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.33.9-gke.1000000",
			want:                   true,
		},
		{
			name:                   "tnv below emulated minor: node below tnv is flagged",
			nodeVersion:            "1.33.8-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "1.33.9-gke.1000000",
			want:                   true,
		},
		{
			name:                   "tnv and emulated: invalid tnv returns error",
			nodeVersion:            "1.34.9-gke.1655001",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			targetNodeVersion:      "invalid-version",
			wantErr:                true,
		},
		{
			name:                   "emulated only: node at emulated minor",
			nodeVersion:            "1.34.8-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			want:                   false,
		},
		{
			name:                   "emulated only: node below emulated minor",
			nodeVersion:            "1.33.9-gke.1000000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			want:                   true,
		},
		{
			name:                   "emulated only: node above emulated minor",
			nodeVersion:            "1.35.6-gke.1250000",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "1.34",
			want:                   false,
		},
		{
			name:                   "emulated only: invalid emulated version",
			nodeVersion:            "1.34.9-gke.1655001",
			clusterVersion:         "1.35.6-gke.1250000",
			emulatedClusterVersion: "invalid",
			wantErr:                true,
		},
		{
			name:           "cluster version only: node at cluster version",
			nodeVersion:    "1.35.6-gke.1250000",
			clusterVersion: "1.35.6-gke.1250000",
			want:           false,
		},
		{
			name:           "cluster version only: node below cluster version",
			nodeVersion:    "1.34.9-gke.1655001",
			clusterVersion: "1.35.6-gke.1250000",
			want:           true,
		},
		{
			name:           "cluster version only: node above cluster version",
			nodeVersion:    "1.35.7-gke.1000000",
			clusterVersion: "1.35.6-gke.1250000",
			want:           false,
		},
		{
			name:           "cluster version only: invalid cluster version",
			nodeVersion:    "1.35.6-gke.1250000",
			clusterVersion: "invalid-version",
			wantErr:        true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			nv, err := version.FromString(tc.nodeVersion)
			if err != nil {
				t.Fatalf("version.FromString(%q) unexpected error: %v", tc.nodeVersion, err)
			}
			got, err := needsVersionChange(nv, tc.clusterVersion, tc.emulatedClusterVersion, tc.targetNodeVersion)
			if (err != nil) != tc.wantErr {
				t.Fatalf("needsVersionChange(%q, %q, %q, %q) err = %v, wantErr = %v",
					tc.nodeVersion, tc.clusterVersion, tc.emulatedClusterVersion, tc.targetNodeVersion, err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("needsVersionChange(%q, %q, %q, %q) = %v, want %v",
					tc.nodeVersion, tc.clusterVersion, tc.emulatedClusterVersion, tc.targetNodeVersion, got, tc.want)
			}
		})
	}
}
