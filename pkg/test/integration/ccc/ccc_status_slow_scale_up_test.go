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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestCCCStatusSlowScaleUp verifies that a scale-up of a node group with a long max
// node provision time (e.g. TPUs or flex-start) is tracked until its nodes register,
// even if that takes longer than for regular node groups (b/592530648).
func TestCCCStatusSlowScaleUp(t *testing.T) {
	zone := "us-central1-b"
	cc := ccc.NewComputeClassBuilder("my-ccc").WithNodePoolsRules("ccc-pool").Build()
	nodePool := integration.EmptyNodePool("ccc-pool").
		WithMachineType("n1-standard-2").
		WithLocations(zone).
		WithCCCLabel("my-ccc").
		Build()

	testConfig := integration.NewTestConfig().
		WithNodePools(nodePool).
		WithCccCrds(cc).
		WithOverrides(
			integration.WithEnhancedCrdStatusReportingEnabled(),
			integration.WithMaxNodeProvisionTime(time.Hour),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
		require.NoError(t, err)
		defer integration_synctest.TearDown(cancel)

		infra.Fakes.GceService.PauseNodeRegistration(zone)
		for i := range 2 {
			infra.Fakes.K8s.AddPod(tu.BuildTestPod(fmt.Sprintf("pod-%d", i), 1500, 1000, tu.MarkUnschedulable(), pod.WithCCC("my-ccc")))
		}
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// Nodes take 30 minutes to register.
		for range 3 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Minute)
		}
		time.Sleep(ccc.ConditionsFlushInterval)
		require.Zero(t, mustCountAllNodes(ctx, t, infra))
		assert.Equal(t, scaleUpStatus{inProgress: true}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"))

		require.NoError(t, infra.Fakes.GceService.ResumeNodeRegistration(zone))
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		assert.Equal(t, 2, mustCountAllNodes(ctx, t, infra))
		assert.Equal(t, scaleUpStatus{provisioned: 2}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"))
	})
}
