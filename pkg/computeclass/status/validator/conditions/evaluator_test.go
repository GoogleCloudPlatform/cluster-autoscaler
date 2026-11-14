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

package conditions

import (
	"fmt"
	"strings"
	"testing"

	rmpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gceapiv1 "google.golang.org/api/compute/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	gkelocalssdsize "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
	rmfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/utils/ptr"
)

func TestEvaluator_GetCRDConditions_CrdMisconfigured(t *testing.T) {
	existingMachineFamily := "N2"
	existingCpuCores := 4
	existingMemoryGb := 32
	nonExistingMachineFamily := "XYZ"
	nonExistingCpuCores := 256
	nonExistingMemoryGb := 1024
	nonExistingMachineType := "invalid-machine-type"
	existingMachineType := "n2-standard-4"
	n2dHighCpu := "n2d-highcpu-224"
	ssdProvider := localssdsize.NewSimpleLocalSSDProvider()

	testCases := []struct {
		name          string
		crd           crd.CRD
		migs          map[string]*gke.GkeMig
		wantCondition bool
		wantReason    string
		wantMessage   string
	}{
		{
			name: "crd without rules",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: false,
		},
		{
			name: "crd with only nodepools rule",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithNodePoolsRule([]string{"nodepool-1"})),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			migs: map[string]*gke.GkeMig{
				"nodepool-1": gke.NewTestGkeMigBuilder().SetNodePoolName("nodepool-1").Build(),
			},
			wantCondition: false,
		},
		{
			name: "machine family exists",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, nil, nil),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: false,
		},
		{
			name: "machine family doesn't exist",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&nonExistingMachineFamily, nil, nil, nil),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    MachineFamilyNotFoundReason,
			wantMessage:   fmt.Sprintf(MachineFamilyNotFoundMessage, nonExistingMachineFamily),
		},
		{
			name: "machine family not exist in one rule",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&nonExistingMachineFamily, nil, nil, nil),
					rules.NewMachineSpecRule(&existingMachineFamily, nil, nil, nil),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    MachineFamilyNotFoundReason,
			wantMessage:   fmt.Sprintf(MachineFamilyNotFoundMessage, nonExistingMachineFamily),
		},
		{
			name: "invalid CPU requirement",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, &nonExistingCpuCores, nil),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    NoSuitableMachineExistsReason,
			wantMessage:   fmt.Sprintf(NoSuitableMachineExistsMessage, nonExistingCpuCores, 0),
		},
		{
			name: "invalid memory requirement",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, nil, &nonExistingMemoryGb),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    NoSuitableMachineExistsReason,
			wantMessage:   fmt.Sprintf(NoSuitableMachineExistsMessage, 0, nonExistingMemoryGb),
		},
		{
			name: "valid CPU requirement but invalid memory requirement",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, &existingCpuCores, &nonExistingMemoryGb),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    NoSuitableMachineExistsReason,
			wantMessage:   fmt.Sprintf(NoSuitableMachineExistsMessage, existingCpuCores, nonExistingMemoryGb),
		},
		{
			name: "valid memory requirement but invalid cpu requirement",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, &nonExistingCpuCores, &existingMemoryGb),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    NoSuitableMachineExistsReason,
			wantMessage:   fmt.Sprintf(NoSuitableMachineExistsMessage, nonExistingCpuCores, existingMemoryGb),
		},
		{
			name: "valid cpu and memory requirement",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewMachineSpecRule(&existingMachineFamily, nil, &existingCpuCores, &existingMemoryGb),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: false,
		},
		{
			name: "invalid machine type",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithMachineTypeRule(&nonExistingMachineType)),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    MachineTypeNotFoundReason,
			wantMessage:   fmt.Sprintf(MachineTypeNotFoundMessage, nonExistingMachineType),
		},
		{
			name: "valid machine type",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithMachineTypeRule(&existingMachineType)),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: false,
		},
		{
			name: "valid machine type but unavailable in zone (from validateMachineTypeConfig)",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithMachineTypeRule(&n2dHighCpu)),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    UnavailableMachineTypeReason,
			wantMessage:   fmt.Sprintf(UnavailableMachineTypeMessage, n2dHighCpu, fmt.Errorf("machine type %s is not available in zone %s", n2dHighCpu, "zone-c")),
		},
		{
			name: "63-character name",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("cc-"+strings.Repeat("a", 60)),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithMachineTypeRule(&existingMachineType)),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: false,
		},
		{
			name: "64-character name",
			crd: crd.NewTestCrd(crd.WithLabel("crd-1"),
				crd.WithName("cc-"+strings.Repeat("a", 61)),
				crd.WithRules([]rules.Rule{
					rules.NewRule(rules.WithMachineTypeRule(&existingMachineType)),
				}), crd.WithScaleUpAnyway(), crd.WithAutoprovisioningEnabled()),
			wantCondition: true,
			wantReason:    InvalidComputeClassNameReason,
			wantMessage:   fmt.Sprintf(InvalidComputeClassNameMessage, 63, "crd-1"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := newTestProvider().
				WithAutoprovisioningLocations("zone-a", "zone-b", "zone-c").
				WithValidMachineTypes([]gce.MachineTypeKey{{MachineTypeName: existingMachineType, Zone: "zone-a"}}).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			evaluator := newTestEvaluator(provider,
				withSsdProvider(ssdProvider),
				withLister(lister.NewMockCrdLister(nil)))

			migs := tc.migs
			if migs == nil {
				migs = make(map[string]*gke.GkeMig)
			}
			conditions := evaluator.GetCRDConditions(tc.crd, migs)

			if tc.wantCondition {
				assert.NotEmpty(t, conditions)
				found := false
				for _, c := range conditions {
					if c.Type == CrdMisconfiguredCondition {
						assert.Equal(t, tc.wantReason, c.Reason)
						assert.Equal(t, tc.wantMessage, c.Message)
						found = true
						break
					}
				}
				assert.True(t, found, "Expected CrdMisconfiguredCondition not found")
			} else {
				for _, c := range conditions {
					assert.NotEqual(t, CrdMisconfiguredCondition, c.Type)
				}
			}
		})
	}
}

func TestEvaluator_GetCRDConditions_Deduplication(t *testing.T) {
	nonExistingMachineType := "invalid-machine-type"
	// Create provider with NAP disabled (default)
	provider := newTestProvider().
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()

	evaluator := newTestEvaluator(provider,
		withLister(lister.NewMockCrdLister(nil)))

	// CRD with NAP enabled (triggers NapCannotBeEnabledCheck -> CrdMisconfigured)
	// AND invalid machine type rule (triggers validateNodeConfigRule -> CrdMisconfigured)
	crd := crd.NewTestCrd(
		crd.WithLabel("crd-1"),
		crd.WithAutoprovisioningEnabled(), // enabled
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithMachineTypeRule(&nonExistingMachineType)),
		}),
	)

	conditions := evaluator.GetCRDConditions(crd, make(map[string]*gke.GkeMig))

	count := 0
	for _, c := range conditions {
		if c.Type == CrdMisconfiguredCondition {
			count++
		}
	}
	assert.Equal(t, 1, count, "Expected exactly 1 CrdMisconfiguredCondition, got %d", count)

	if len(conditions) > 0 {
		assert.Contains(t, []string{NapCannotBeEnabledReason, MachineTypeNotFoundReason}, conditions[0].Reason)
	}
}

func TestEvaluator_GetCRDConditions_InvalidNameTakesPrecedence(t *testing.T) {
	nonExistingMachineType := "invalid-machine-type"
	provider := newTestProvider().
		WithAutoprovisioningEnabled(false).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	evaluator := newTestEvaluator(provider,
		withLister(lister.NewMockCrdLister(nil)))

	// With NAP disabled in the cluster, the crd also triggers
	// napCannotBeEnabledCheck and validateNodeConfigRule, which report
	// CrdMisconfigured too.
	c := crd.NewTestCrd(
		crd.WithLabel("crd-1"),
		crd.WithName("cc-"+strings.Repeat("a", 61)),
		crd.WithAutoprovisioningEnabled(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithMachineTypeRule(&nonExistingMachineType)),
		}),
	)

	conditions := evaluator.GetCRDConditions(c, make(map[string]*gke.GkeMig))

	var misconfigured []string
	for _, cond := range conditions {
		if cond.Type == CrdMisconfiguredCondition {
			misconfigured = append(misconfigured, cond.Reason)
		}
	}
	assert.Equal(t, []string{InvalidComputeClassNameReason}, misconfigured)
}

func TestEvaluator_MixedModeNodeVersion(t *testing.T) {
	c3Standard8Lssd := "c3-standard-8-lssd"
	ssdProvider := gkelocalssdsize.NewDynamicLocalSSDDiskSizeProvider(machinetypes.LocalSSDDiskSizes)
	provider := newTestProvider().
		WithAutoprovisioningLocations("zone-a").
		WithValidMachineTypes([]gce.MachineTypeKey{{MachineTypeName: c3Standard8Lssd, Zone: "zone-a"}}).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	evaluator := newTestEvaluator(provider,
		withSsdProvider(ssdProvider),
		withLister(lister.NewMockCrdLister(nil)))

	mixedModeRule := rules.NewRule(
		rules.WithMachineTypeRule(&c3Standard8Lssd),
		rules.WithEphemeralStorageLocalSsdConfigRule(nil, ptr.To[int64](200)),
	)

	testCases := []struct {
		name        string
		nodeVersion string
		wantFlagged bool
	}{
		{
			name:        "old nodeVersion flags both CRD and rule",
			nodeVersion: "1.36.5-gke.100",
			wantFlagged: true,
		},
		{
			name:        "supported nodeVersion passes both CRD and rule",
			nodeVersion: "1.37.0-gke.3509000",
			wantFlagged: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testCrd := crd.NewTestCrd(
				crd.WithLabel("crd-1"),
				crd.WithName("crd-object-1"),
				crd.WithNodeVersion(tc.nodeVersion),
				crd.WithRules([]rules.Rule{mixedModeRule}),
				crd.WithAutoprovisioningEnabled(),
			)

			crdConds := evaluator.GetCRDConditions(testCrd, make(map[string]*gke.GkeMig))
			ruleConds := evaluator.GetRuleConditions(mixedModeRule, testCrd.NodeVersion())

			if tc.wantFlagged {
				wantMsg := fmt.Sprintf(MixedModeLocalSSDUnsupportedNodeVersionMessage, mixedModeLocalSSDMinNodeVersion, tc.nodeVersion)
				assert.Len(t, crdConds, 1)
				assert.Equal(t, CrdMisconfiguredCondition, crdConds[0].Type)
				assert.Equal(t, NoSuitableMachineExistsReason, crdConds[0].Reason)
				assert.Equal(t, wantMsg, crdConds[0].Message)

				assert.Len(t, ruleConds, 1)
				assert.Equal(t, RuleMisconfiguredCondition, ruleConds[0].Type)
				assert.Equal(t, NoSuitableMachineExistsReason, ruleConds[0].Reason)
				assert.Equal(t, wantMsg, ruleConds[0].Message)
			} else {
				assert.Empty(t, crdConds)
				assert.Empty(t, ruleConds)
			}
		})
	}
}

func TestEvaluator_GetCRDConditions_ResourceManagerTags(t *testing.T) {
	const netSelfLink = "https://www.googleapis.com/compute/v1/projects/p1/global/networks/1"
	provider := newTestProvider().
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		WithNetwork(&gceapiv1.Network{SelfLinkWithId: netSelfLink}).
		Build()

	tagClient := rmfake.NewClient().
		WithTagKeys(&rmpb.TagKey{
			Name:           "tagKeys/1",
			ShortName:      "env",
			NamespacedName: "p1/env",
			Purpose:        rmpb.Purpose_GCE_FIREWALL,
			PurposeData:    map[string]string{"network": netSelfLink},
		}).
		WithTagValues(&rmpb.TagValue{
			Name:           "tagValues/2",
			Parent:         "tagKeys/1",
			ShortName:      "prod",
			NamespacedName: "p1/env/prod",
		}).
		WithIAMPermissions("tagValues/2", resourcemanager.TagsRequiredIamPermissions)

	evaluator := NewEvaluator(provider, nil, nil, tagClient, lister.NewMockCrdLister(nil), nil)

	validCrd := crd.NewTestCrd(
		crd.WithName("ccc-valid-tags"),
		crd.WithLabel("crd-1"),
		crd.WithScaleUpAnyway(),
		crd.WithAutoprovisioningEnabled(),
		crd.WithResourceManagerTags([]crd.Tag{{Key: "tagKeys/1", Value: "tagValues/2"}}),
	)
	assert.Empty(t, evaluator.GetCRDConditions(validCrd, map[string]*gke.GkeMig{}))

	// A repeat evaluation of the same CRD and tag must hit the validation cache.
	keyCalls, valCalls, iamCalls := tagClient.CallCounts()
	assert.Equal(t, 1, keyCalls)
	assert.Equal(t, 1, valCalls)
	assert.Equal(t, 1, iamCalls)
	assert.Empty(t, evaluator.GetCRDConditions(validCrd, map[string]*gke.GkeMig{}))
	keyCalls2, valCalls2, iamCalls2 := tagClient.CallCounts()
	assert.Equal(t, 1, keyCalls2)
	assert.Equal(t, 1, valCalls2)
	assert.Equal(t, 1, iamCalls2)

	invalidCrd := crd.NewTestCrd(
		crd.WithName("ccc-missing-tag"),
		crd.WithLabel("crd-1"),
		crd.WithScaleUpAnyway(),
		crd.WithAutoprovisioningEnabled(),
		crd.WithResourceManagerTags([]crd.Tag{{Key: "tagKeys/missing", Value: "tagValues/2"}}),
	)
	conds := evaluator.GetCRDConditions(invalidCrd, map[string]*gke.GkeMig{})
	require.Len(t, conds, 1)
	assert.Equal(t, CrdMisconfiguredCondition, conds[0].Type)
	assert.Equal(t, RmTagValidationReason, conds[0].Reason)

	// Nil TagClient fails open without reporting CrdMisconfigured.
	nilTagEvaluator := NewEvaluator(provider, nil, nil, nil, lister.NewMockCrdLister(nil), nil)
	assert.Empty(t, nilTagEvaluator.GetCRDConditions(invalidCrd, map[string]*gke.GkeMig{}))
}
