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

package ccc_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

func TestDeletedComputeClassEmptyNodePoolCleanup(t *testing.T) {
	existingNapCCC := ccc.NewComputeClassBuilder("existing-nap-ccc").
		WithNapEnabled().
		WithPriorities(cccv1.Priority{MachineFamily: ptr.To("n2")}).
		Build()

	existingNoNapCCC := ccc.NewComputeClassBuilder("existing-no-nap-ccc").
		WithNapDisabled().
		WithPriorities(cccv1.Priority{MachineFamily: ptr.To("n2")}).
		Build()

	testCases := []struct {
		name               string
		clusterNapEnabled  bool
		cleanupFlagEnabled bool
		giraffeFlagOff     bool
		autoscalerNames    []string
		autoprovisioned    bool
		cccLabel           string
		cccs               []*cccv1.ComputeClass
		wantNodePoolCount  int
	}{
		{
			name:               "deleted ccc autoprovisioned pool is removed when flag is on",
			cleanupFlagEnabled: true,
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  0,
		},
		{
			name:               "deleted ccc autoprovisioned pool is kept when CLI flag is off",
			cleanupFlagEnabled: false,
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  1,
		},
		{
			name:               "deleted ccc autoprovisioned pool is kept when Giraffe kill switch is off",
			cleanupFlagEnabled: true,
			giraffeFlagOff:     true,
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  1,
		},
		{
			name:               "deleted ccc user-created pool is not removed",
			cleanupFlagEnabled: true,
			autoprovisioned:    false,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  1,
		},
		{
			name:               "autoprovisioned pool without compute class label is not removed",
			cleanupFlagEnabled: true,
			autoprovisioned:    true,
			cccLabel:           "",
			wantNodePoolCount:  1,
		},
		{
			name:               "autoprovisioned pool for predefined compute class is not removed",
			cleanupFlagEnabled: true,
			autoprovisioned:    true,
			cccLabel:           "Balanced",
			wantNodePoolCount:  1,
		},
		{
			name:               "existing ccc with NAP enabled still removes empty pool when CLI flag is off",
			cleanupFlagEnabled: false,
			autoprovisioned:    true,
			cccLabel:           existingNapCCC.Name,
			cccs:               []*cccv1.ComputeClass{existingNapCCC},
			wantNodePoolCount:  0,
		},
		{
			name:               "existing ccc with NAP disabled does not remove empty pool",
			cleanupFlagEnabled: true,
			autoprovisioned:    true,
			cccLabel:           existingNoNapCCC.Name,
			cccs:               []*cccv1.ComputeClass{existingNoNapCCC},
			wantNodePoolCount:  1,
		},
		{
			name:               "cluster NAP enabled removes deleted ccc pool even when CLI flag is off",
			clusterNapEnabled:  true,
			cleanupFlagEnabled: false,
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  0,
		},
		{
			name:               "dual CA standard instance removes deleted ccc pool",
			cleanupFlagEnabled: true,
			autoscalerNames:    []string{options.UnannotatedAutoscalerName, options.StandardAutoscalerName},
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  0,
		},
		{
			name:               "dual CA solver instance does not remove deleted ccc pool",
			cleanupFlagEnabled: true,
			autoscalerNames:    []string{options.SolverAutoscalerName},
			autoprovisioned:    true,
			cccLabel:           "deleted-ccc",
			wantNodePoolCount:  1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			poolBuilder := integration.EmptyNodePool("nap-test-pool").
				WithMachineType("n2-standard-2").
				WithLocations("us-central1-a").
				WithOptions(withNodePoolAutoprovisioned(tc.autoprovisioned))
			if tc.cccLabel != "" {
				poolBuilder = poolBuilder.WithCCCLabel(tc.cccLabel).WithCCCTaint(tc.cccLabel)
			}

			testConfig := integration.NewTestConfig().
				WithNodePools(poolBuilder.Build()).
				WithCccCrds(tc.cccs...).
				WithOverrides(
					integration.WithAutoProvisioningEnabled(),
					integration.WithCccNodeAutoprovisioningEnabled(),
					integration.WithDeletedCccNodePoolCleanupEnabled(tc.cleanupFlagEnabled),
					integration.WithAutoscalerNames(tc.autoscalerNames...),
				)
			if tc.clusterNapEnabled {
				testConfig = testConfig.WithClusterOverrides(integration.WithClusterAutoProvisioningEnabled())
			}
			if tc.giraffeFlagOff {
				testConfig = testConfig.WithExperimentOverrides(
					map[string]bool{experiments.DeletedCccNodePoolCleanupFlag: false},
					nil,
				)
			}

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)
				infra := integration.SetupInfrastructure(ctx, t)
				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

				cluster := integration.GetTestCluster(t, infra, testConfig)
				assert.Len(t, cluster.NodePools, tc.wantNodePoolCount)
			})
		})
	}
}

func TestDeletedComputeClassWorkloadScaleDownAndPoolCleanup(t *testing.T) {
	const ccName = "ephemeral-nap-ccc"

	ephemeralCCC := ccc.NewComputeClassBuilder(ccName).
		WithNapEnabled().
		WithWhenUnsatisfiable("DoNotScaleUp").
		WithPriorities(cccv1.Priority{MachineFamily: ptr.To("n2")}).
		Build()

	testConfig := integration.NewTestConfig().
		WithCccCrds(ephemeralCCC).
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithCccNodeAutoprovisioningEnabled(),
			integration.WithDeletedCccNodePoolCleanupEnabled(true),
			integration.WithScaleDownUnneededTime(time.Second),
			integration.WithScaleDownDelayAfterAdd(time.Second),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		// 1. Schedule a pod targeting the ComputeClass; NAP auto-creates a node pool.
		workloadPod := tu.BuildTestPod("workload-pod", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithCCC(ccName),
		)
		infra.Fakes.K8s.AddPod(workloadPod)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		cluster := integration.GetTestCluster(t, infra, testConfig)
		if !assert.Len(t, cluster.NodePools, 1, "expected NAP to create one node pool for the ComputeClass") {
			return
		}
		assert.True(t, cluster.NodePools[0].Autoscaling.Autoprovisioned)

		scheduledPod, err := infra.Fakes.KubeClient.CoreV1().Pods(workloadPod.Namespace).Get(ctx, workloadPod.Name, metav1.GetOptions{})
		assert.NoError(t, err)
		assert.NotEmpty(t, scheduledPod.Spec.NodeName, "expected pod to be scheduled on NAP node")

		// 2. Delete the ComputeClass while the workload is still running and verify the non-empty pool stays intact.
		err = infra.Fakes.CccClient.CloudV1().ComputeClasses().Delete(ctx, ccName, metav1.DeleteOptions{})
		assert.NoError(t, err)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)

		nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		assert.NoError(t, err)
		assert.Len(t, nodes.Items, 1, "expected NAP node to remain while workload is still running")

		cluster = integration.GetTestCluster(t, infra, testConfig)
		assert.Len(t, cluster.NodePools, 1, "expected non-empty NAP node pool to remain after ComputeClass deletion")

		// 3. Delete the workload and run CA loops so the node scales down to 0 and the empty node pool is deleted.
		err = infra.Fakes.KubeClient.CoreV1().Pods(workloadPod.Namespace).Delete(ctx, workloadPod.Name, metav1.DeleteOptions{})
		assert.NoError(t, err)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 5*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 5*time.Second)

		nodes, err = infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		assert.NoError(t, err)
		assert.Empty(t, nodes.Items, "expected NAP node to be scaled down")

		cluster = integration.GetTestCluster(t, infra, testConfig)
		assert.Empty(t, cluster.NodePools, "expected empty NAP node pool of deleted ComputeClass to be deleted")
	})
}

func withNodePoolAutoprovisioned(autoprovisioned bool) integration.Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.Autoprovisioned = autoprovisioned
		return np
	}
}
