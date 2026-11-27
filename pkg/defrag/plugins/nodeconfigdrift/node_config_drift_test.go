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

package nodeconfigdrift

import (
	"context"
	"testing"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	npc_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins/config"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins/testutil"
	"k8s.io/utils/ptr"
	testCloudProvider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	maxCandidateNodeCount = 5
	testCrdLabel          = "test-crd"
)

func TestNodeConfigDriftNewCandidate(t *testing.T) {
	n2Family := "n2"
	c3Family := "c3"
	spot := true

	cccWithPriorities := newTestCrd(
		"ccc-with-priorities",
		true,
		false,
		map[string]string{"env": "prod"},
		"sa@project.iam.gserviceaccount.com",
		"cos_containerd",
		"1.30.0-gke.1",
		[]rules.Rule{
			rules.NewMachineSpecRule(&c3Family, &spot, nil, nil),
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)

	cccWithScaleUpAnyway := newTestCrd(
		"ccc-scale-up-anyway",
		true,
		true,
		map[string]string{"env": "prod"},
		"sa@project.iam.gserviceaccount.com",
		"cos_containerd",
		"1.30.0-gke.1",
		[]rules.Rule{
			rules.NewMachineSpecRule(&c3Family, &spot, nil, nil),
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)

	cccDisabledDrift := newTestCrd(
		"ccc-disabled",
		false,
		false,
		map[string]string{"env": "prod"},
		"",
		"",
		"",
		[]rules.Rule{
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)

	cccNoPriorities := newTestCrd(
		"ccc-no-priorities",
		true,
		false,
		map[string]string{"env": "prod"},
		"",
		"",
		"",
		nil,
	)

	testCases := []struct {
		name                      string
		nodeNames                 []string
		nodeGroups                []testutil.ExtendedNodeGroup
		crds                      []crd.CRD
		wantCandidateNodeNames    []string
		wantLatestUnfitNodesCount int
	}{
		{
			name:      "Drift: Missing required user label from high-level config",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							// Missing "env": "prod"
						},
						MachineType:    "n2-standard-4",
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
		{
			name:      "Drift: Mismatched service account in high-level config",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType:    "n2-standard-4",
						ServiceAccount: "wrong-sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
		{
			name:      "Drift: Mismatched node version in high-level config",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType:    "n2-standard-4",
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.29.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
		{
			name:      "Drift: Matches high-level config, but doesn't match ANY priority rule",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType:    "e2-standard-4", // e2 is not in c3 or n2 priorities
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
		{
			name:      "No drift: Matches high-level config and Priority 1 (c3 spot)",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType:    "c3-standard-4",
						Spot:           true,
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{},
			wantLatestUnfitNodesCount: 0,
		},
		{
			name:      "No drift: Matches high-level config and Priority 2 (n2 on-demand)",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType:    "n2-standard-4",
						Spot:           false,
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{},
			wantLatestUnfitNodesCount: 0,
		},
		{
			name:      "No drift: CCC without priorities, matches high-level config",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-no-priorities",
							"env":        "prod",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds:                      []crd.CRD{cccNoPriorities},
			wantCandidateNodeNames:    []string{},
			wantLatestUnfitNodesCount: 0,
		},
		{
			name:      "Drift: CCC without priorities, mismatched high-level config",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-no-priorities",
							// Missing "env": "prod"
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds:                      []crd.CRD{cccNoPriorities},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
		{
			name:      "Config drift disabled: Node is drifted but ConfigDrift is false",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-disabled",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds:                      []crd.CRD{cccDisabledDrift},
			wantCandidateNodeNames:    []string{},
			wantLatestUnfitNodesCount: 0,
		},
		{
			name:      "Multiple drifted nodes exceeding maxCandidateNodeCount",
			nodeNames: []string{"n1", "n2", "n3", "n4", "n5", "n6"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
						test.BuildTestNode("n2", 1000, 10),
						test.BuildTestNode("n3", 1000, 10),
						test.BuildTestNode("n4", 1000, 10),
						test.BuildTestNode("n5", 1000, 10),
						test.BuildTestNode("n6", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds:                      []crd.CRD{cccWithPriorities},
			wantCandidateNodeNames:    []string{"n1", "n2", "n3", "n4", "n5"},
			wantLatestUnfitNodesCount: 6,
		},
		{
			name:      "ScaleUpAnyway enabled: Node matches high-level config, but doesn't match priority rule - NOT drifted",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-scale-up-anyway",
							"env":        "prod",
						},
						MachineType:    "e2-standard-4", // e2 is not in c3 or n2 priorities, but ScaleUpAnyway is true
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithScaleUpAnyway},
			wantCandidateNodeNames:    []string{},
			wantLatestUnfitNodesCount: 0,
		},
		{
			name:      "ScaleUpAnyway enabled: Node doesn't match high-level config (missing label) - DRIFTED",
			nodeNames: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-scale-up-anyway",
							// Missing "env": "prod"
						},
						MachineType:    "e2-standard-4",
						ServiceAccount: "sa@project.iam.gserviceaccount.com",
						ImageType:      "cos_containerd",
						NodeVersion:    "1.30.0-gke.1",
					},
				},
			},
			crds:                      []crd.CRD{cccWithScaleUpAnyway},
			wantCandidateNodeNames:    []string{"n1"},
			wantLatestUnfitNodesCount: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, p := initTestCase(t, tc.nodeGroups, tc.crds, testCrdLabel)
			candidate := p.NewCandidate(ctx, tc.nodeNames)

			if len(tc.wantCandidateNodeNames) == 0 {
				assert.Nil(t, candidate)
			} else {
				assert.NotNil(t, candidate)
				assert.Equal(t, tc.wantCandidateNodeNames, candidate.Nodes)
				assert.Equal(t, defrag.CreateBeforeDelete, candidate.Mode)
				assert.False(t, candidate.IsAtomic)
			}

			assert.Equal(t, tc.wantLatestUnfitNodesCount, p.LatestUnfitNodesCount())
		})
	}
}

func TestNodeConfigDriftValidCandidateNodes(t *testing.T) {
	n2Family := "n2"
	cccWithPriorities := newTestCrd(
		"ccc-with-priorities",
		true,
		false,
		map[string]string{"env": "prod"},
		"",
		"",
		"",
		[]rules.Rule{
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)

	testCases := []struct {
		name                    string
		candidateNodes          []string
		nodeGroups              []testutil.ExtendedNodeGroup
		crds                    []crd.CRD
		wantValidCandidateNodes []string
	}{
		{
			name:           "Candidate nodes are drifted (missing label) - valid",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "n2-standard-4",
					},
				},
			},
			crds:                    []crd.CRD{cccWithPriorities},
			wantValidCandidateNodes: []string{"n1"},
		},
		{
			name:           "Candidate node is not drifted (compliant) - invalid",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType: "n2-standard-4",
					},
				},
			},
			crds:                    []crd.CRD{cccWithPriorities},
			wantValidCandidateNodes: nil,
		},
		{
			name:           "Candidate node info not found - invalid",
			candidateNodes: []string{"non-existing-node"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds:                    []crd.CRD{cccWithPriorities},
			wantValidCandidateNodes: nil,
		},
		{
			name:           "Config drift disabled: Node is drifted but ConfigDrift is false - invalid",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-disabled",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			crds: []crd.CRD{
				newTestCrd("ccc-disabled", false, false, map[string]string{"env": "prod"}, "", "", "", []rules.Rule{rules.NewMachineSpecRule(&n2Family, nil, nil, nil)}),
			},
			wantValidCandidateNodes: nil,
		},
		{
			name:           "Partial candidate validity: one node drifted, one node compliant",
			candidateNodes: []string{"n1", "n2"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4", // drifted (missing env: prod)
					},
				},
				{
					Name: "group2",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n2", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
							"env":        "prod",
						},
						MachineType: "n2-standard-4", // compliant
					},
				},
			},
			crds:                    []crd.CRD{cccWithPriorities},
			wantValidCandidateNodes: []string{"n1"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, p := initTestCase(t, tc.nodeGroups, tc.crds, testCrdLabel)
			assert.Equal(t, tc.wantValidCandidateNodes, p.ValidCandidateNodes(ctx, tc.candidateNodes))
		})
	}
}

func TestNodeConfigDriftIsExpansionOptionValid(t *testing.T) {
	n2Family := "n2"
	cccWithPriorities := newTestCrd(
		"ccc-with-priorities",
		true,
		false,
		map[string]string{"env": "prod"},
		"",
		"",
		"",
		[]rules.Rule{
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)
	cccWithScaleUpAnyway := newTestCrd(
		"ccc-scale-up-anyway",
		true,
		true,
		map[string]string{"env": "prod"},
		"",
		"",
		"",
		[]rules.Rule{
			rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
		},
	)

	testCases := []struct {
		name               string
		candidateNodes     []string
		nodeGroups         []testutil.ExtendedNodeGroup
		expandedNodeGroup  testutil.ExtendedNodeGroup
		crds               []crd.CRD
		wantExpansionValid bool
	}{
		{
			name:           "Expansion option is valid: compliant node pool matching CCC high-level config and priority",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4", // drifted candidate
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-with-priorities",
						"env":        "prod",
					},
					MachineType: "n2-standard-4", // compliant
				},
			},
			crds:               []crd.CRD{cccWithPriorities},
			wantExpansionValid: true,
		},
		{
			name:           "Expansion option is invalid: target node pool is also drifted (wrong machine type)",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-with-priorities",
						"env":        "prod",
					},
					MachineType: "c3-standard-4", // not matching n2 priority
				},
			},
			crds:               []crd.CRD{cccWithPriorities},
			wantExpansionValid: false,
		},
		{
			name:           "Expansion option is invalid: target node pool belongs to a different CCC",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-with-priorities",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "other-ccc",
						"env":        "prod",
					},
					MachineType: "n2-standard-4",
				},
			},
			crds:               []crd.CRD{cccWithPriorities},
			wantExpansionValid: false,
		},
		{
			name:           "Empty candidate nodes: expansion invalid",
			candidateNodes: []string{},
			nodeGroups:     []testutil.ExtendedNodeGroup{},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-with-priorities",
						"env":        "prod",
					},
					MachineType: "n2-standard-4",
				},
			},
			crds:               []crd.CRD{cccWithPriorities},
			wantExpansionValid: false,
		},
		{
			name:           "ScaleUpAnyway enabled: Expansion option is valid when target matches CRD config even if not matching priority",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-scale-up-anyway",
							// missing env: prod (drifted)
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-scale-up-anyway",
						"env":        "prod", // matches CRD config
					},
					MachineType: "e2-standard-4", // does not match n2 priority, but ScaleUpAnyway is true
				},
			},
			crds:               []crd.CRD{cccWithScaleUpAnyway},
			wantExpansionValid: true,
		},
		{
			name:           "ScaleUpAnyway enabled: Expansion option is invalid when target does not match CRD config",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-scale-up-anyway",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-scale-up-anyway",
						// missing env: prod
					},
					MachineType: "e2-standard-4",
				},
			},
			crds:               []crd.CRD{cccWithScaleUpAnyway},
			wantExpansionValid: false,
		},
		{
			name:           "Config drift disabled: Expansion option is invalid",
			candidateNodes: []string{"n1"},
			nodeGroups: []testutil.ExtendedNodeGroup{
				{
					Name: "group1",
					Nodes: []*apiv1.Node{
						test.BuildTestNode("n1", 1000, 10),
					},
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: "ccc-disabled",
						},
						MachineType: "e2-standard-4",
					},
				},
			},
			expandedNodeGroup: testutil.ExtendedNodeGroup{
				Name: "expanded-group",
				Nodes: []*apiv1.Node{
					test.BuildTestNode("n2", 1000, 10),
				},
				Spec: &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						testCrdLabel: "ccc-disabled",
						"env":        "prod",
					},
					MachineType: "n2-standard-4",
				},
			},
			crds: []crd.CRD{
				newTestCrd("ccc-disabled", false, false, map[string]string{"env": "prod"}, "", "", "", []rules.Rule{rules.NewMachineSpecRule(&n2Family, nil, nil, nil)}),
			},
			wantExpansionValid: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expansionOption := expander.Option{
				NodeGroup: testutil.CreateMig(tc.expandedNodeGroup, testutil.MakeMockGkeManager()),
				NodeCount: len(tc.expandedNodeGroup.Nodes),
			}
			ctx, p := initTestCase(t, tc.nodeGroups, tc.crds, testCrdLabel)
			candidate := defrag.NewAtomicCandidate(tc.candidateNodes, defrag.CreateBeforeDelete)
			assert.Equal(t, tc.wantExpansionValid, p.IsExpansionOptionValid(ctx, candidate, expansionOption))
		})
	}
}

func TestNodeConfigDriftIsListerValid(t *testing.T) {
	// Untyped nil should not panic and return false.
	cfgUntypedNil := config.New(config.Options{NPCLister: nil})
	pUntypedNil := NewPlugin(cfgUntypedNil).(*plugin)
	assert.False(t, pUntypedNil.isListerValid())

	// Typed nil should not panic and return false.
	var typedNilLister npc_lister.Lister = (*npc_lister.MockCrdLister)(nil)
	cfgTypedNil := config.New(config.Options{NPCLister: typedNilLister})
	pTypedNil := NewPlugin(cfgTypedNil).(*plugin)
	assert.False(t, pTypedNil.isListerValid())

	// Valid lister should return true.
	cfgValid := config.New(config.Options{NPCLister: npc_lister.NewMockCrdLister(nil)})
	pValid := NewPlugin(cfgValid).(*plugin)
	assert.True(t, pValid.isListerValid())
}

func initTestCase(t *testing.T, nodeGroups []testutil.ExtendedNodeGroup, crds []crd.CRD, crdLabel string) (*ca_context.AutoscalingContext, defrag.Plugin) {
	return initTestCaseWithLookupErrors(t, nodeGroups, crds, crdLabel, nil)
}

// initTestCaseWithLookupErrors is initTestCase with a cloud provider that fails
// to resolve the node group of the named nodes.
func initTestCaseWithLookupErrors(t *testing.T, nodeGroups []testutil.ExtendedNodeGroup, crds []crd.CRD, crdLabel string, lookupErrorNodes []string) (*ca_context.AutoscalingContext, defrag.Plugin) {
	crdLister := npc_lister.NewMockCrdLister(crds)
	crdLister.SetCrdLabel(crdLabel)

	cp := testCloudProvider.NewTestCloudProviderBuilder().WithNodeProcessingError(lookupErrorNodes).Build()
	var allNodes []*apiv1.Node
	for _, ng := range nodeGroups {
		mig := testutil.CreateMig(ng, testutil.MakeMockGkeManager())
		cp.InsertNodeGroup(mig)
		for _, node := range ng.Nodes {
			cp.AddNode(mig.Id(), node)
			allNodes = append(allNodes, node)
		}
	}

	cs := testsnapshot.NewTestSnapshotOrDie(t)
	assert.NoError(t, cs.SetClusterState(context.TODO(), allNodes, nil, drasnapshot.NewEmptySnapshot(), csisnapshot.NewEmptySnapshot()))
	ctx := &ca_context.AutoscalingContext{
		ClusterSnapshot: cs,
		CloudProvider:   cp,
	}

	return ctx, buildPlugin(crdLister)
}

func buildPlugin(lister npc_lister.Lister) *plugin {
	provider := testutil.MockPluginProvider{}
	provider.On("GetAutoprovisioningDefaultFamily").Return(machinetypes.E2)
	provider.On("IsAutopilotEnabled").Return(false)
	cfg := config.New(config.Options{
		MaxCandidateNodeCount: maxCandidateNodeCount,
		NPCLister:             lister,
		Provider:              &provider,
		Autopilot:             false,
	})
	p := NewPlugin(cfg)
	pImpl, _ := p.(*plugin)
	return pImpl
}

func newTestCrd(name string, configDrift bool, scaleUpAnyway bool, userLabels map[string]string, serviceAccount string, imageType string, nodeVersion string, priorityRules []rules.Rule) crd.CRD {
	opts := []crd.TestCrdOption{
		crd.WithLabel(testCrdLabel),
		crd.WithName(name),
		crd.WithConfigDrift(configDrift),
	}
	if scaleUpAnyway {
		opts = append(opts, crd.WithScaleUpAnyway())
	}
	if userLabels != nil {
		opts = append(opts, crd.WithUserDefinedLabels(userLabels))
	}
	if serviceAccount != "" {
		opts = append(opts, crd.WithServiceAccount(serviceAccount))
	}
	if imageType != "" {
		opts = append(opts, crd.WithImageType(imageType))
	}
	if nodeVersion != "" {
		opts = append(opts, crd.WithNodeVersion(nodeVersion))
	}
	if len(priorityRules) > 0 {
		opts = append(opts, crd.WithRules(priorityRules))
	}
	return crd.NewTestCrd(opts...)
}

func TestNodeConfigDriftNewCandidateAtomicGroupingAndLimits(t *testing.T) {
	n2Family := "n2"
	priorityRules := []rules.Rule{
		rules.NewMachineSpecRule(&n2Family, nil, nil, nil),
	}

	testCases := []struct {
		name                      string
		crd                       crd.CRD
		setupNodes                func() []*apiv1.Node
		wantCandidateLen          int
		wantMode                  defrag.Mode
		wantIsAtomic              bool
		wantAllNodes              bool
		wantPartitionCheck        bool
		wantLatestUnfitNodesCount int
	}{
		{
			name: "Atomic: AtomicGroupLabels without strategy defaults to CreateBeforeDelete and retains all nodes",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-atomic-no-strategy"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithAtomicGroupLabels([]string{"tier"}),
			),
			setupNodes: func() []*apiv1.Node {
				nodes := []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
				for _, n := range nodes {
					n.Labels = map[string]string{"tier": "frontend"}
				}
				return nodes
			},
			wantCandidateLen:          6,
			wantMode:                  defrag.CreateBeforeDelete,
			wantIsAtomic:              true,
			wantAllNodes:              true,
			wantLatestUnfitNodesCount: 6,
		},
		{
			name: "Atomic: AtomicGroupLabels with DeleteBeforeCreate strategy",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-atomic-delete-before-create"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithAtomicGroupLabels([]string{"tier"}),
				crd.WithMigrationStrategy(string(v1.MigrationStrategyDeleteBeforeCreate)),
			),
			setupNodes: func() []*apiv1.Node {
				nodes := []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
				for _, n := range nodes {
					n.Labels = map[string]string{"tier": "frontend"}
				}
				return nodes
			},
			wantCandidateLen:          6,
			wantMode:                  defrag.DeleteBeforeCreate,
			wantIsAtomic:              true,
			wantAllNodes:              true,
			wantLatestUnfitNodesCount: 6,
		},
		{
			name: "Non-atomic: Strategy DeleteBeforeCreate without AtomicGroupLabels",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-delete-before-create-no-labels"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithMigrationStrategy(string(v1.MigrationStrategyDeleteBeforeCreate)),
			),
			setupNodes: func() []*apiv1.Node {
				return []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
				}
			},
			wantCandidateLen:          3,
			wantMode:                  defrag.DeleteBeforeCreate,
			wantIsAtomic:              false,
			wantAllNodes:              true,
			wantLatestUnfitNodesCount: 3,
		},
		{
			name: "Atomic: Partitioned by label values",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-atomic-partitions"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithAtomicGroupLabels([]string{"tier"}),
			),
			setupNodes: func() []*apiv1.Node {
				nodes := []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
				nodes[0].Labels = map[string]string{"tier": "frontend"}
				nodes[1].Labels = map[string]string{"tier": "frontend"}
				nodes[2].Labels = map[string]string{"tier": "frontend"}
				nodes[3].Labels = map[string]string{"tier": "backend"}
				nodes[4].Labels = map[string]string{"tier": "backend"}
				nodes[5].Labels = map[string]string{"tier": "backend"}
				return nodes
			},
			wantCandidateLen:          3,
			wantMode:                  defrag.CreateBeforeDelete,
			wantIsAtomic:              true,
			wantPartitionCheck:        true,
			wantLatestUnfitNodesCount: 6,
		},
		{
			name: "Non-atomic: MaxNodeDisruption limits candidate size below maxCandidateNodeCount",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-max-disruption"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithMaxNodeDisruption(ptr.To(int32(2))),
			),
			setupNodes: func() []*apiv1.Node {
				return []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
			},
			wantCandidateLen:          2,
			wantMode:                  defrag.CreateBeforeDelete,
			wantLatestUnfitNodesCount: 6,
		},
		{
			name: "Non-atomic: MaxNodeDisruption set to 0 means unlimited candidate size",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-disruption-zero"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithMaxNodeDisruption(ptr.To(int32(0))),
			),
			setupNodes: func() []*apiv1.Node {
				return []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
			},
			wantCandidateLen:          6,
			wantMode:                  defrag.CreateBeforeDelete,
			wantAllNodes:              true,
			wantLatestUnfitNodesCount: 6,
		},
		{
			name: "Non-atomic: MaxNodeDisruption greater than maxCandidateNodeCount is capped by maxCandidateNodeCount",
			crd: crd.NewTestCrd(
				crd.WithLabel(testCrdLabel),
				crd.WithName("ccc-max-disruption-high"),
				crd.WithConfigDrift(true),
				crd.WithRules(priorityRules),
				crd.WithMaxNodeDisruption(ptr.To(int32(10))),
			),
			setupNodes: func() []*apiv1.Node {
				return []*apiv1.Node{
					test.BuildTestNode("n1", 1000, 10),
					test.BuildTestNode("n2", 1000, 10),
					test.BuildTestNode("n3", 1000, 10),
					test.BuildTestNode("n4", 1000, 10),
					test.BuildTestNode("n5", 1000, 10),
					test.BuildTestNode("n6", 1000, 10),
				}
			},
			wantCandidateLen:          5,
			wantMode:                  defrag.CreateBeforeDelete,
			wantLatestUnfitNodesCount: 6,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			nodes := tc.setupNodes()
			nodeNames := make([]string, len(nodes))
			for i, n := range nodes {
				nodeNames[i] = n.Name
			}
			nodeGroups := []testutil.ExtendedNodeGroup{
				{
					Name:  "group1",
					Nodes: nodes,
					Spec: &gkeclient.NodePoolSpec{
						Labels: map[string]string{
							testCrdLabel: tc.crd.Name(),
						},
						MachineType: "e2-standard-4",
					},
				},
			}

			ctx, p := initTestCase(t, nodeGroups, []crd.CRD{tc.crd}, testCrdLabel)
			candidate := p.NewCandidate(ctx, nodeNames)

			assert.NotNil(t, candidate)
			assert.Equal(t, tc.wantMode, candidate.Mode)
			assert.Equal(t, tc.wantIsAtomic, candidate.IsAtomic)
			assert.Len(t, candidate.Nodes, tc.wantCandidateLen)
			if tc.wantAllNodes {
				assert.ElementsMatch(t, nodeNames, candidate.Nodes)
			}
			if tc.wantPartitionCheck {
				frontend := []string{"n1", "n2", "n3"}
				backend := []string{"n4", "n5", "n6"}
				isFrontend := assert.ObjectsAreEqual(frontend, candidate.Nodes)
				isBackend := assert.ObjectsAreEqual(backend, candidate.Nodes)
				assert.True(t, isFrontend || isBackend, "Expected candidate nodes to belong to a single partition, got: %v", candidate.Nodes)
			}
			assert.Equal(t, tc.wantLatestUnfitNodesCount, p.LatestUnfitNodesCount())
		})
	}
}

func TestNodeConfigDriftNewCandidateIncompleteAtomicGroup(t *testing.T) {
	n2Family := "n2"
	atomicCrd := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName("ccc-atomic"),
		crd.WithConfigDrift(true),
		crd.WithRules([]rules.Rule{rules.NewMachineSpecRule(&n2Family, nil, nil, nil)}),
		crd.WithAtomicGroupLabels([]string{"tier"}),
	)
	nonAtomicCrd := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName("ccc-non-atomic"),
		crd.WithConfigDrift(true),
		crd.WithRules([]rules.Rule{rules.NewMachineSpecRule(&n2Family, nil, nil, nil)}),
	)
	// tiers maps node names to the value of their "tier" label.
	driftedGroup := func(name string, c crd.CRD, tiers map[string]string) testutil.ExtendedNodeGroup {
		var nodes []*apiv1.Node
		for nodeName, tier := range tiers {
			node := test.BuildTestNode(nodeName, 1000, 10)
			node.Labels = map[string]string{"tier": tier}
			nodes = append(nodes, node)
		}
		return testutil.ExtendedNodeGroup{
			Name:  name,
			Nodes: nodes,
			Spec: &gkeclient.NodePoolSpec{
				Labels:      map[string]string{testCrdLabel: c.Name()},
				MachineType: "e2-standard-4",
			},
		}
	}

	// upcoming marks one node of the group as a placeholder for capacity that
	// is still being provisioned.
	upcoming := func(group testutil.ExtendedNodeGroup, nodeName string) testutil.ExtendedNodeGroup {
		for _, node := range group.Nodes {
			if node.Name == nodeName {
				node.Annotations = map[string]string{annotations.NodeUpcomingAnnotation: "true"}
			}
		}
		return group
	}

	testCases := []struct {
		name       string
		crd        crd.CRD
		nodeGroups []testutil.ExtendedNodeGroup
		// lookupErrorNodes are nodes whose node group the cloud provider fails to resolve.
		lookupErrorNodes []string
		nodeNames        []string
		wantCandidate    []string
		wantIsAtomic     bool
		wantBlockedNodes []string
	}{
		{
			name: "complete atomic group becomes a candidate",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "a"}),
			},
			nodeNames:     []string{"n1", "n2", "n3"},
			wantCandidate: []string{"n1", "n2", "n3"},
			wantIsAtomic:  true,
		},
		{
			name: "atomic group with a member filtered out is held back",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "a", "n4": "a"}),
			},
			nodeNames:        []string{"n1", "n2", "n3"},
			wantBlockedNodes: []string{"n1", "n2", "n3"},
		},
		{
			name: "only the incomplete atomic group is held back",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "b", "n4": "b"}),
			},
			nodeNames:        []string{"n1", "n2", "n3"},
			wantCandidate:    []string{"n1", "n2"},
			wantIsAtomic:     true,
			wantBlockedNodes: []string{"n3"},
		},
		{
			name: "nodes with the same labels in another node group are a separate group",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a"}),
				driftedGroup("group2", atomicCrd, map[string]string{"n3": "a"}),
			},
			nodeNames:     []string{"n1", "n2"},
			wantCandidate: []string{"n1", "n2"},
			wantIsAtomic:  true,
		},
		{
			// The processor never offers an upcoming node, so counting it as a
			// member would hold the group back for as long as it provisions,
			// with nothing in the status to explain why.
			name: "an upcoming node is not a missing member",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				upcoming(driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "a"}), "n3"),
			},
			nodeNames:     []string{"n1", "n2"},
			wantCandidate: []string{"n1", "n2"},
			wantIsAtomic:  true,
		},
		{
			// n3's node group cannot be resolved, which keeps it out of the
			// offered nodes as well. Counting only the resolvable members would
			// make the group of n1 and n2 look complete and migrate it without
			// n3, so no atomic group may be offered at all. The members that
			// were offered are reported as held back by their group.
			name: "a member whose node group cannot be determined holds every atomic group back",
			crd:  atomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", atomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "a"}),
			},
			lookupErrorNodes: []string{"n3"},
			nodeNames:        []string{"n1", "n2", "n3"},
			wantBlockedNodes: []string{"n1", "n2"},
		},
		{
			name: "non-atomic group with nodes filtered out still becomes a candidate",
			crd:  nonAtomicCrd,
			nodeGroups: []testutil.ExtendedNodeGroup{
				driftedGroup("group1", nonAtomicCrd, map[string]string{"n1": "a", "n2": "a", "n3": "a"}),
			},
			nodeNames:     []string{"n1", "n2"},
			wantCandidate: []string{"n1", "n2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, p := initTestCaseWithLookupErrors(t, tc.nodeGroups, []crd.CRD{tc.crd}, testCrdLabel, tc.lookupErrorNodes)
			candidate := p.NewCandidate(ctx, tc.nodeNames)

			if tc.wantCandidate == nil {
				assert.Nil(t, candidate)
			} else if assert.NotNil(t, candidate) {
				assert.ElementsMatch(t, tc.wantCandidate, candidate.Nodes)
				assert.Equal(t, tc.wantIsAtomic, candidate.IsAtomic)
			}
			reporter, ok := p.(defrag.AtomicGroupReporter)
			assert.True(t, ok)
			assert.ElementsMatch(t, tc.wantBlockedNodes, reporter.LatestAtomicGroupBlockedNodes())
		})
	}
}

func TestNodeConfigDriftAtomicGroupBlockedNodesAreReset(t *testing.T) {
	n2Family := "n2"
	atomicCrd := crd.NewTestCrd(
		crd.WithLabel(testCrdLabel),
		crd.WithName("ccc-atomic"),
		crd.WithConfigDrift(true),
		crd.WithRules([]rules.Rule{rules.NewMachineSpecRule(&n2Family, nil, nil, nil)}),
		crd.WithAtomicGroupLabels([]string{"tier"}),
	)
	var nodes []*apiv1.Node
	for _, name := range []string{"n1", "n2"} {
		node := test.BuildTestNode(name, 1000, 10)
		node.Labels = map[string]string{"tier": "a"}
		nodes = append(nodes, node)
	}
	nodeGroups := []testutil.ExtendedNodeGroup{{
		Name:  "group1",
		Nodes: nodes,
		Spec: &gkeclient.NodePoolSpec{
			Labels:      map[string]string{testCrdLabel: atomicCrd.Name()},
			MachineType: "e2-standard-4",
		},
	}}
	ctx, p := initTestCase(t, nodeGroups, []crd.CRD{atomicCrd}, testCrdLabel)
	reporter := p.(defrag.AtomicGroupReporter)

	assert.Nil(t, p.NewCandidate(ctx, []string{"n1"}))
	assert.Equal(t, []string{"n1"}, reporter.LatestAtomicGroupBlockedNodes())

	assert.NotNil(t, p.NewCandidate(ctx, []string{"n1", "n2"}))
	assert.Empty(t, reporter.LatestAtomicGroupBlockedNodes())
}
