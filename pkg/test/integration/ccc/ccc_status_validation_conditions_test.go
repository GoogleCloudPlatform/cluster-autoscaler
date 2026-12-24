/*
Copyright 2026 Google LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ccc_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	rmpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	k8sapimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fakegce "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
	rmfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status/validator/conditions"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/reactors"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
)

// TestCCCStatusValidationConditions verifies that configuration validation errors
// (e.g., invalid machine family or GPU configs) are successfully caught, formatted,
// and deduplicated into precise CRD conditions.
func TestCCCStatusValidationConditions(t *testing.T) {
	testCases := []struct {
		name                string
		priorities          []v1.Priority
		wantHealthStatus    metav1.ConditionStatus
		wantMisconfigReason string
	}{
		{
			name: "ValidConfiguration",
			priorities: []v1.Priority{
				{
					MachineFamily: ptr.To("n1"),
					MinCores:      ptr.To(2),
					MinMemoryGb:   ptr.To(4),
				},
			},
			wantHealthStatus: metav1.ConditionTrue,
		},
		{
			name: "InvalidMachineFamily",
			priorities: []v1.Priority{
				{
					MachineFamily: ptr.To("nonexistent-family"),
					MinCores:      ptr.To(2),
					MinMemoryGb:   ptr.To(4),
				},
			},
			wantHealthStatus:    metav1.ConditionFalse,
			wantMisconfigReason: conditions.MachineFamilyNotFoundReason,
		},
		{
			name: "InvalidGpuConfig",
			priorities: []v1.Priority{
				{
					MachineFamily: ptr.To("n1"),
					Gpu: &v1.GPU{
						Type:  "nvidia-tesla-invalid",
						Count: 128,
					},
					MinCores:    ptr.To(2),
					MinMemoryGb: ptr.To(4),
				},
			},
			wantHealthStatus:    metav1.ConditionFalse,
			wantMisconfigReason: conditions.NoSuitableMachineExistsReason,
		},
	}

	t.Run("RuleValidation_LegacyReporting", func(t *testing.T) {
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				crdObj := ccc.NewComputeClassBuilder(tc.name).
					WithNapEnabled().
					WithPriorities(tc.priorities...).
					Build()

				nodePool := integration.DefaultNodePool()

				testConfig := integration.NewTestConfig().
					WithNodePools(nodePool).
					WithCccCrds(crdObj).
					WithOverrides(
						integration.WithEnhancedCrdStatusReporting(false),
						integration.WithCccNodeAutoprovisioningEnabled(),
					)

				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					infra := integration.SetupInfrastructure(ctx, t)

					autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
					assert.NoError(t, err)
					defer integration_synctest.TearDown(cancel)

					integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)

					updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, tc.name, metav1.GetOptions{})
					assert.NoError(t, err)
					conds := updatedCCC.Status.Conditions

					healthCond := k8sapimeta.FindStatusCondition(conds, conditions.HealthCondition)
					assert.NotNil(t, healthCond, "Health condition should be present")
					if healthCond != nil {
						assert.Equal(t, tc.wantHealthStatus, healthCond.Status, "Health condition status mismatch")
					}

					misconfigCond := k8sapimeta.FindStatusCondition(conds, conditions.CrdMisconfiguredCondition)
					if tc.wantMisconfigReason == "" {
						assert.Nil(t, misconfigCond, "No CrdMisconfigured condition should exist for valid configs")
					} else {
						assert.NotNil(t, misconfigCond, "CrdMisconfigured condition should be present")
						if misconfigCond != nil {
							assert.Equal(t, metav1.ConditionTrue, misconfigCond.Status)
							assert.Equal(t, tc.wantMisconfigReason, misconfigCond.Reason)
						}
					}
				})
			})
		}
	})

	t.Run("RuleValidation_EnhancedReporting", func(t *testing.T) {
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				crdObj := ccc.NewComputeClassBuilder(tc.name).
					WithNapEnabled().
					WithPriorities(tc.priorities...).
					Build()

				nodePool := integration.DefaultNodePool()

				testConfig := integration.NewTestConfig().
					WithNodePools(nodePool).
					WithCccCrds(crdObj).
					WithOverrides(
						integration.WithEnhancedCrdStatusReporting(true),
						integration.WithCccNodeAutoprovisioningEnabled(),
					)

				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					infra := integration.SetupInfrastructure(ctx, t)

					autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
					assert.NoError(t, err)
					defer integration_synctest.TearDown(cancel)

					integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
					time.Sleep(30 * time.Second)

					updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, tc.name, metav1.GetOptions{})
					assert.NoError(t, err)
					conds := updatedCCC.Status.Conditions

					healthCond := k8sapimeta.FindStatusCondition(conds, conditions.HealthCondition)
					assert.NotNil(t, healthCond, "Health condition should be present")
					if healthCond != nil {
						assert.Equal(t, tc.wantHealthStatus, healthCond.Status, "Health condition status mismatch")
					}

					misconfigCond := k8sapimeta.FindStatusCondition(conds, conditions.CrdMisconfiguredCondition)
					if tc.wantMisconfigReason == "" {
						assert.Nil(t, misconfigCond, "No CrdMisconfigured condition should exist for valid configs")
					} else {
						assert.NotNil(t, misconfigCond, "CrdMisconfigured condition should be present")
						if misconfigCond != nil {
							assert.Equal(t, metav1.ConditionTrue, misconfigCond.Status)
							assert.Equal(t, tc.wantMisconfigReason, misconfigCond.Reason)
						}
					}
				})
			})
		}
	})

	t.Run("ConditionLifecycle_DeduplicationAndSpuriousUpdatePrevention", func(t *testing.T) {
		crdObj := ccc.NewComputeClassBuilder("dedup-ccc").
			WithNapEnabled().
			WithPriorities(v1.Priority{
				MachineFamily: ptr.To("nonexistent-dedup"),
				MinCores:      ptr.To(2),
				MinMemoryGb:   ptr.To(4),
			}).
			Build()

		nodePool := integration.DefaultNodePool()

		testConfig := integration.NewTestConfig().
			WithNodePools(nodePool).
			WithCccCrds(crdObj).
			WithOverrides(
				integration.WithEnhancedCrdStatusReporting(false),
				integration.WithCccNodeAutoprovisioningEnabled(),
			)

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			infra := integration.SetupInfrastructure(ctx, t)
			reactors.PrependComputeClassUpdate(infra.Fakes.CccClient)

			autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
			assert.NoError(t, err)
			defer integration_synctest.TearDown(cancel)

			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)

			updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, "dedup-ccc", metav1.GetOptions{})
			assert.NoError(t, err)
			initialConds := updatedCCC.Status.Conditions
			assert.Equal(t, 2, len(initialConds), "Should have exactly 2 conditions: Health and CrdMisconfigured")

			infra.Fakes.CccClient.ClearActions()

			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 3*time.Minute)

			for _, action := range infra.Fakes.CccClient.Actions() {
				assert.NotEqual(t, "update", action.GetVerb(), "Expected no update actions for spurious update prevention")
				assert.NotEqual(t, "patch", action.GetVerb(), "Expected no patch actions for spurious update prevention")
			}

			updatedCCC, err = infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, "dedup-ccc", metav1.GetOptions{})
			assert.NoError(t, err)
			finalConds := updatedCCC.Status.Conditions
			assert.Equal(t, 2, len(finalConds), "Conditions must remain fully deduplicated with no duplicated error entries")
		})
	})
}

func newFirewallTagClient(projectID string) *rmfake.Client {
	return rmfake.NewClient().
		WithTagKeys(&rmpb.TagKey{
			Name:           "tagKeys/123",
			ShortName:      "env",
			NamespacedName: fmt.Sprintf("%s/env", projectID),
			Purpose:        rmpb.Purpose_GCE_FIREWALL,
			PurposeData: map[string]string{
				"network": fakegce.DefaultNetworkSelfLinkWithId(projectID),
			},
		}).
		WithTagValues(&rmpb.TagValue{
			Name:           "tagValues/456",
			Parent:         "tagKeys/123",
			ShortName:      "prod",
			NamespacedName: fmt.Sprintf("%s/env/prod", projectID),
		}).
		WithIAMPermissions("tagValues/456", resourcemanager.TagsRequiredIamPermissions)
}

func newRMTagTestConfig(crdObj *v1.ComputeClass) *integration.TestConfig {
	return integration.NewTestConfig().
		WithNodePools(integration.DefaultNodePool()).
		WithCccCrds(crdObj).
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithCccNodeAutoprovisioningEnabled(),
			integration.WithEnhancedCrdStatusReportingEnabled(),
		).
		WithClusterOverrides(
			integration.WithClusterAutoProvisioningEnabled(),
		)
}

func TestCCCResourceManagerTagValidation(t *testing.T) {
	testCases := []struct {
		name                string
		tagValue            string
		registerFirewallTag bool
		injectNilTagClient  bool
		iamErr              error
		wantHealthStatus    metav1.ConditionStatus
		wantMisconfigReason string
		wantMessageSubstr   string
	}{
		{
			name:                "valid_firewall_tag",
			tagValue:            "tagValues/456",
			registerFirewallTag: true,
			wantHealthStatus:    metav1.ConditionTrue,
		},
		{
			name:                "default_fakeset_rejects_unregistered_tag",
			tagValue:            "tagValues/missing",
			wantHealthStatus:    metav1.ConditionFalse,
			wantMisconfigReason: conditions.RmTagValidationReason,
			wantMessageSubstr:   "not found",
		},
		{
			name:                "iam_rpc_error",
			tagValue:            "tagValues/456",
			registerFirewallTag: true,
			iamErr:              grpcstatus.Error(codes.Unavailable, "iam unavailable"),
			wantHealthStatus:    metav1.ConditionFalse,
			wantMisconfigReason: conditions.RmTagValidationReason,
			wantMessageSubstr:   "permission denied",
		},
		{
			name:               "nil_tag_client_fails_open",
			tagValue:           "tagValues/missing",
			injectNilTagClient: true,
			wantHealthStatus:   metav1.ConditionTrue,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			crdObj := ccc.NewComputeClassBuilder("ccc-rm-tags").
				WithNapEnabled().
				WithPriorities(v1.Priority{
					MachineType: ptr.To("n1-standard-2"),
				}).
				WithNodePoolConfig(&v1.NodePoolConfig{
					ResourceManagerTags: []v1.Tags{
						{Key: "tagKeys/123", Value: tc.tagValue},
					},
				}).
				Build()

			testConfig := newRMTagTestConfig(crdObj)
			var injectedClient *rmfake.Client
			if tc.injectNilTagClient {
				testConfig.WithTagClient(nil)
			} else if tc.registerFirewallTag {
				injectedClient = newFirewallTagClient(testConfig.ProjectID)
				injectedClient.SetValidateIamPermissionsError(tc.iamErr)
				testConfig.WithTagClient(injectedClient)
			}

			var observedFakeClient *rmfake.Client
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				infra := integration.SetupInfrastructure(ctx, t)
				observedFakeClient = injectedClient
				if observedFakeClient == nil && !tc.injectNilTagClient {
					observedFakeClient = infra.Fakes.TagClient
				}

				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)
				defer integration_synctest.TearDown(cancel)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, status.BatchFlushInterval+time.Second)

				updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, crdObj.Name, metav1.GetOptions{})
				require.NoError(t, err)
				healthCond := k8sapimeta.FindStatusCondition(updatedCCC.Status.Conditions, conditions.HealthCondition)
				require.NotNil(t, healthCond)
				assert.Equal(t, tc.wantHealthStatus, healthCond.Status)

				misconfigCond := k8sapimeta.FindStatusCondition(updatedCCC.Status.Conditions, conditions.CrdMisconfiguredCondition)
				if tc.wantMisconfigReason == "" {
					assert.Nil(t, misconfigCond)
				} else {
					require.NotNil(t, misconfigCond)
					assert.Equal(t, metav1.ConditionTrue, misconfigCond.Status)
					assert.Equal(t, tc.wantMisconfigReason, misconfigCond.Reason)
					assert.Contains(t, misconfigCond.Message, tc.wantMessageSubstr)
				}
			})

			if observedFakeClient != nil {
				assert.False(t, observedFakeClient.IsClosed())
			}
		})
	}
}

func TestCCCResourceManagerTagValidationCachesResults(t *testing.T) {
	crdObj := ccc.NewComputeClassBuilder("ccc-rm-tags-cache").
		WithNapEnabled().
		WithPriorities(v1.Priority{
			MachineType: ptr.To("n1-standard-2"),
		}).
		WithNodePoolConfig(&v1.NodePoolConfig{
			ResourceManagerTags: []v1.Tags{
				{Key: "tagKeys/123", Value: "tagValues/456"},
			},
		}).
		Build()

	testConfig := newRMTagTestConfig(crdObj)
	tagClient := newFirewallTagClient(testConfig.ProjectID)
	testConfig.WithTagClient(tagClient)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)
		defer integration_synctest.TearDown(cancel)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, status.BatchFlushInterval+time.Second)

		updatedCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, crdObj.Name, metav1.GetOptions{})
		require.NoError(t, err)
		healthCond := k8sapimeta.FindStatusCondition(updatedCCC.Status.Conditions, conditions.HealthCondition)
		require.NotNil(t, healthCond)
		assert.Equal(t, metav1.ConditionTrue, healthCond.Status)

		keyCalls, valCalls, iamCalls := tagClient.CallCounts()
		assert.Equal(t, 1, keyCalls)
		assert.Equal(t, 1, valCalls)
		assert.Equal(t, 1, iamCalls)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Minute+status.BatchFlushInterval)
		keyCalls2, valCalls2, iamCalls2 := tagClient.CallCounts()
		assert.Equal(t, 1, keyCalls2)
		assert.Equal(t, 1, valCalls2)
		assert.Equal(t, 1, iamCalls2)
	})

	assert.False(t, tagClient.IsClosed())
}
