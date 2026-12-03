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

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8sapimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/status/history"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// scaleUpStatus is the part of a ComputeClass priority status describing scale-ups.
type scaleUpStatus struct {
	inProgress  bool
	provisioned int
}

func mustGetScaleUpStatus(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, name string) scaleUpStatus {
	t.Helper()
	cc, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	var got scaleUpStatus
	if len(cc.Status.PriorityStatuses) == 0 {
		return got
	}
	ps := cc.Status.PriorityStatuses[0]
	got.inProgress = k8sapimeta.FindStatusCondition(ps.Conditions, history.ConditionTypeNodeProvisioningInProgress) != nil
	if ps.ScalingEventsHistory != nil {
		got.provisioned = ptr.Deref(ps.ScalingEventsHistory.ProvisionedNodesCount, 0)
	}
	return got
}

func mustCountAllNodes(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) int {
	t.Helper()
	nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	return len(nodes.Items)
}

// TestCCCStatusAsyncNapScaleUp verifies that a scale-up done by the initialization of
// an asynchronously created node pool is reported as in progress until its nodes
// register in Kubernetes, and as provisioned once they do (b/592530648).
func TestCCCStatusAsyncNapScaleUp(t *testing.T) {
	zones := []string{"us-central1-a", "us-central1-b", "us-central1-c"}
	cc := ccc.NewComputeClassBuilder("my-ccc").
		WithNapEnabled().
		WithPriorities(v1.Priority{MachineType: ptr.To("n1-standard-2")}).
		Build()
	testConfig := integration.NewTestConfig().
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithHighThroughputNAPEnabled(10, 100),
			integration.WithEnhancedCrdStatusReportingEnabled(),
			integration.WithMaxNodeProvisionTime(15*time.Minute),
		).
		WithClusterOverrides(
			integration.WithClusterAutoProvisioningEnabled(),
			integration.WithAutoprovisioningLocations(zones...),
		).
		WithCccCrds(cc)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)
		infra.Fakes.GkeService.DisableOperationDelay(true)
		infra.Fakes.GkeService.SetCreateNodePoolDelay(70 * time.Second)
		autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
		require.NoError(t, err)
		defer integration_synctest.TearDown(cancel)

		// VMs come up, but their nodes don't register until resumed.
		for _, z := range zones {
			infra.Fakes.GceService.PauseNodeRegistration(z)
		}
		initialNodes := mustCountAllNodes(ctx, t, infra)
		for i := range 3 {
			infra.Fakes.K8s.AddPod(tu.BuildTestPod(fmt.Sprintf("pod-%d", i), 1500, 1000, tu.MarkUnschedulable(), pod.WithCCC("my-ccc")))
		}

		// NAP starts creating the node pool asynchronously. It finishes at ~71s.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// The next loop refreshes the cluster at ~65s, while the node pool is
		// still being created, and gets the response only after the node pool
		// is created and initialized in the background. The loop then sees the
		// upcoming node pool, while the created MIGs are still hidden behind it.
		infra.Fakes.GkeService.SetGetClusterDelay(10 * time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 64*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		assert.Equal(t, scaleUpStatus{inProgress: true}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"),
			"scale-up must be in progress while its MIGs are hidden behind the upcoming node pool")

		// The following loops see the created MIGs.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		assert.Equal(t, initialNodes, mustCountAllNodes(ctx, t, infra), "nodes registered before resuming registration")
		assert.Equal(t, scaleUpStatus{inProgress: true}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"),
			"scale-up must be in progress while its nodes haven't registered")

		// Nodes register and the scale-up completes.
		for _, z := range zones {
			require.NoError(t, infra.Fakes.GceService.ResumeNodeRegistration(z))
		}
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		assert.Equal(t, initialNodes+3, mustCountAllNodes(ctx, t, infra))
		assert.Equal(t, scaleUpStatus{provisioned: 3}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"))
	})
}
