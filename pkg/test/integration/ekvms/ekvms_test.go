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

package ekvms

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	k8stesting "k8s.io/client-go/testing"
	osconfig "k8s.io/gke-autoscaling/cluster-autoscaler/config"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/preemption"
	ekvmsize "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
	kube_test "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func ekNodePool(name string, initialCount, maxCount int, extraLabels map[string]string) *gke_api_beta.NodePool {
	return ekNodePoolWithOpts(name, nodePoolOpts{
		min:         1,
		initial:     initialCount,
		max:         maxCount,
		extraLabels: extraLabels,
	})
}

func findNodeBalloonPod(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, nodeName string) *apiv1.Pod {
	t.Helper()
	pods, err := infra.Fakes.KubeClient.CoreV1().Pods("kube-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list kube-system pods: %v", err)
	}
	for i := range pods.Items {
		if operationtracker.IsBalloonPod(&pods.Items[i]) && pods.Items[i].Spec.NodeName == nodeName {
			return &pods.Items[i]
		}
	}
	return nil
}

func TestEkvmsUpsizeAndBalloonPodIppr(t *testing.T) {
	for _, tc := range []struct {
		name              string
		nodeVersion       string
		freezePodLevelMem bool
		wantInPlaceResize bool
	}{
		{
			name:              "1.37_kubelet_resizes_in_place",
			nodeVersion:       "1.37.1-gke.3020000",
			wantInPlaceResize: true,
		},
		{
			name:              "1.36_kubelet_recreates_balloon_pod",
			nodeVersion:       "1.36.4-gke.2377000",
			freezePodLevelMem: true,
			wantInPlaceResize: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				infra.Fakes.BalloonPodReactor.SetFreezePodLevelMemoryOnResize(tc.freezePodLevelMem)

				// Start the ek-standard-8 VM at a downsized state (2 vCPU, 8 GiB) with max recommended size 8 vCPU, 32 GiB.
				initialVmSize := ekvmsize.VmSize{MilliCpus: 2000, KBytes: 8 * ekvmsize.GiBToKiB}
				maxVmSize := ekvmsize.VmSize{MilliCpus: 8000, KBytes: 32 * ekvmsize.GiBToKiB}
				infra.Fakes.ResizableVmClient.SetDefaultSize(initialVmSize)
				infra.Fakes.NodeSizeRecommender.SetDefaultMaxSize(maxVmSize)

				np := ekNodePool("ek-pool", 1, 3, nil)
				np.Version = tc.nodeVersion

				cfg := integration.NewTestConfig().
					WithClusterOverrides(integration.WithCurrentMasterVersion("1.37.1-gke.3020000")).
					WithNodePools(np).
					WithExperiments(experiments.BalloonPodIpprResizeMinCAVersionFlag).
					WithOverrides(integration.WithEkvmsEnabled(true))

				autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)
				ekNodeName := waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)[0]
				initialBP := findNodeBalloonPod(ctx, t, infra, ekNodeName)
				if initialBP == nil {
					t.Fatalf("expected initial balloon pod on node %q", ekNodeName)
				}

				// 16 GiB workload exceeds current 2 vCPU / 8 GiB size and only fits on the 32 GiB node once the
				// ~24 GiB balloon pod shrinks without leaving stale pod.Status.Resources.Requests[memory].
				pod := kube_test.BuildTestPod("ek-workload-pod", 3000, 16*1024*1024*1024, kube_test.MarkUnschedulable())
				pod.Namespace = "default"
				infra.Fakes.K8s.AddPod(pod)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
				time.Sleep(150 * time.Millisecond)
				synctest.Wait()

				calls := infra.Fakes.ResizableVmClient.ResizeCalls()
				if assert.GreaterOrEqual(t, len(calls), 1, "expected ResizableVmClient.ResizeVm to be called to upsize the EK node") {
					assert.Greater(t, calls[0].DesiredCPUMillicores, initialVmSize.MilliCpus)
				}

				afterBP := findNodeBalloonPod(ctx, t, infra, ekNodeName)
				if afterBP == nil {
					t.Fatalf("expected balloon pod on node %q after upsize", ekNodeName)
				}
				assert.Equal(t, tc.wantInPlaceResize, afterBP.UID == initialBP.UID, "unexpected balloon pod resize mechanism (initial UID %q, after UID %q)", initialBP.UID, afterBP.UID)

				cluster := integration.GetTestCluster(t, infra, cfg)
				if assert.Len(t, cluster.NodePools, 1) {
					assert.Equal(t, int64(1), infra.Fakes.GkeService.MustGetTargetSize(t, cluster.NodePools[0]), "expected ek-pool not to add a new node when upsizing existing EK VM suffices")
				}

				infra.Fakes.RunScheduler(ctx, t)
				scheduled, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
				if assert.NoError(t, err) {
					assert.Equal(t, ekNodeName, scheduled.Spec.NodeName)
				}
			})
		})
	}
}

func TestEkvmsResizableVmClientErrorsHandledGracefully(t *testing.T) {
	t.Run("BulkAndGetStateErrors", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer integration_synctest.TearDown(cancel)

			infra := integration.SetupInfrastructure(ctx, t)

			maxVmSize := ekvmsize.VmSize{MilliCpus: 8000, KBytes: 32 * ekvmsize.GiBToKiB}
			infra.Fakes.ResizableVmClient.SetBulkFetchError(errors.New("simulated BulkFetchCurrentResizableVmStates error"))
			infra.Fakes.ResizableVmClient.SetGetError(errors.New("simulated GetCurrentResizableVmState error"))
			infra.Fakes.NodeSizeRecommender.SetDefaultMaxSize(maxVmSize)

			pod := kube_test.BuildTestPod("pending-pod", 1000, 1*1024*1024*1024, kube_test.MarkUnschedulable())
			pod.Namespace = "default"
			infra.Fakes.K8s.AddPod(pod)

			cfg := integration.NewTestConfig().
				WithNodePools(ekNodePool("ek-pool", 1, 3, nil)).
				WithOverrides(integration.WithEkvmsEnabled(true))

			autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)

			for range 5 {
				time.Sleep(50 * time.Millisecond)
				synctest.Wait()
				bulkCalls, getCalls, _ := infra.Fakes.ResizableVmClient.CallCounts()
				if bulkCalls >= 1 && getCalls >= 1 {
					break
				}
			}
			bulkCalls, getCalls, _ := infra.Fakes.ResizableVmClient.CallCounts()
			assert.GreaterOrEqual(t, bulkCalls, 1)
			assert.GreaterOrEqual(t, getCalls, 1)

			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
		})
	})

	t.Run("ResizeVmErrorOnUpsize", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer integration_synctest.TearDown(cancel)

			infra := integration.SetupInfrastructure(ctx, t)

			initialVmSize := ekvmsize.VmSize{MilliCpus: 2000, KBytes: 8 * ekvmsize.GiBToKiB}
			maxVmSize := ekvmsize.VmSize{MilliCpus: 8000, KBytes: 32 * ekvmsize.GiBToKiB}
			infra.Fakes.ResizableVmClient.SetDefaultSize(initialVmSize)
			infra.Fakes.ResizableVmClient.SetResizeError(errors.New("simulated GCE ResizeVm failure"))
			infra.Fakes.NodeSizeRecommender.SetDefaultMaxSize(maxVmSize)

			cfg := integration.NewTestConfig().
				WithNodePools(ekNodePool("ek-pool", 1, 3, nil)).
				WithOverrides(integration.WithEkvmsEnabled(true))

			autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)

			waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)

			pod := kube_test.BuildTestPod("ek-upsize-fail-pod", 3000, 4*1024*1024*1024, kube_test.MarkUnschedulable())
			pod.Namespace = "default"
			infra.Fakes.K8s.AddPod(pod)

			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
			for range 5 {
				time.Sleep(50 * time.Millisecond)
				synctest.Wait()
				if len(infra.Fakes.ResizableVmClient.ResizeCalls()) >= 1 {
					break
				}
			}
			assert.GreaterOrEqual(t, len(infra.Fakes.ResizableVmClient.ResizeCalls()), 1, "expected ResizeVm to be attempted")

			// Subsequent RunOnce after ResizeVm failure and backoff/reconciliation must not panic.
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()
		})
	})
}

func TestEkvmsWithUnmanagedNodeAndComputeClassDoesNotPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)

		initialVmSize := ekvmsize.VmSize{MilliCpus: 2000, KBytes: 8 * ekvmsize.GiBToKiB}
		maxVmSize := ekvmsize.VmSize{MilliCpus: 8000, KBytes: 32 * ekvmsize.GiBToKiB}
		infra.Fakes.ResizableVmClient.SetDefaultSize(initialVmSize)
		infra.Fakes.NodeSizeRecommender.SetDefaultMaxSize(maxVmSize)

		ccc := &cccv1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ek-ccc",
			},
			Spec: cccv1.ComputeClassSpec{
				Priorities: []cccv1.Priority{
					{
						MachineFamily: ptr.To("ek"),
					},
				},
				NodePoolAutoCreation: &cccv1.NodePoolAutoCreation{
					Enabled: true,
				},
				WhenUnsatisfiable: "ScaleUpAnyway",
			},
		}

		cfg := integration.NewTestConfig().
			WithNodePools(ekNodePool("ek-ccc-pool", 1, 3, map[string]string{
				gkelabels.ComputeClassLabel: "ek-ccc",
			})).
			WithCccCrds(ccc).
			WithOverrides(integration.WithEkvmsEnabled(true))

		// Add an unmanaged EK node (with a ProviderID not belonging to any MIG, so GkeMigForNode returns (nil, nil))
		// and a pre-existing running balloon pod so OperationTracker adds it to nodeStateManager without needing
		// a MIG lookup. During RunOnce, ScaleUpNodeProcessor's calculateNodeRuleIndex will be invoked for this node.
		unmanagedNode := kube_test.BuildTestNode("unmanaged-ek-node", 8000, 32*1024*1024*1024)
		unmanagedNode.Spec.ProviderID = "gce://test-project/us-central1-a/unmanaged-ek-node"
		unmanagedNode.Labels = map[string]string{
			apiv1.LabelInstanceTypeStable: "ek-standard-8",
			gkelabels.MachineFamilyLabel:  "ek",
			gkelabels.ComputeClassLabel:   "ek-ccc",
		}
		kube_test.SetNodeReadyState(unmanagedNode, true, time.Now().Add(-10*time.Minute))

		bPod, err := operationtracker.GenerateBalloonPod(
			unmanagedNode,
			*resource.NewMilliQuantity(6000, resource.DecimalSI),
			*resource.NewQuantity(24*1024*1024*1024, resource.DecimalSI),
			true,
		)
		if !assert.NoError(t, err) {
			t.FailNow()
		}
		bPod.Status.Phase = apiv1.PodRunning
		infra.Fakes.K8s.AddPod(bPod)
		infra.Fakes.K8s.AddNode(unmanagedNode)

		autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)

		waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)

		// Add an unschedulable pod targeting ek-ccc to trigger ScaleUpNodeProcessor's CCC rule splitting.
		pod := kube_test.BuildTestPod("ek-ccc-pod", 3000, 4*1024*1024*1024, kube_test.MarkUnschedulable())
		pod.Namespace = "default"
		pod.Spec.NodeSelector = map[string]string{
			gkelabels.ComputeClassLabel: "ek-ccc",
		}
		infra.Fakes.K8s.AddPod(pod)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
		for range 5 {
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()
			if len(infra.Fakes.ResizableVmClient.ResizeCalls()) >= 1 {
				break
			}
		}

		assert.True(t, infra.Fakes.NodeSizeRecommender.HasSeenNode(unmanagedNode.Name), "expected unmanaged-ek-node to be processed without panic")
		assert.GreaterOrEqual(t, len(infra.Fakes.ResizableVmClient.ResizeCalls()), 1, "expected managed ek-ccc-pool node to be upsized")
	})
}

func TestEkvmsDisableResizePreemptionKillSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		eval := newResizePreemptionEvaluator()

		stdPool := stdNodePoolWithOpts("std-pool", nodePoolOpts{min: 1, initial: 1, max: 3})
		cfg := newResizePreemptionTestConfig(eval, stdPool)

		// Pre-seed a non-ready EK node carrying another owner's entry; keeping
		// it non-ready prevents OperationTracker from adding a balloon pod
		// that would match waitForEkNodesReady's lookup.
		ekOtherOwner := kube_test.BuildTestNode("ek-other-owner", 8000, 32*1024*1024*1024)
		ekOtherOwner.Labels = map[string]string{
			apiv1.LabelInstanceTypeStable: "ek-standard-8",
			gkelabels.MachineFamilyLabel:  "ek",
		}
		ekOtherOwner.Spec.PodPreemptionPolicy = &apiv1.NodePodPreemptionPolicy{
			DisableResizePreemption: []string{"other.io/owner"},
		}
		infra.Fakes.K8s.AddNode(ekOtherOwner)

		builder, err := integration.DefaultAutoscalingBuilder(ctx, t, cfg, infra)
		require.NoError(t, err)
		autoscaler, _, err := builder.Build(ctx, infra.Snapshotter, osconfig.OsReservedContent)
		require.NoError(t, err)

		ekNodeName := waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)[0]
		time.Sleep(30 * time.Second)
		synctest.Wait()

		assert.Equal(t, []string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))
		assert.Equal(t, []string{"other.io/owner", preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekOtherOwner.Name))

		stdNodes := stdPoolNodeNames(infra, []string{ekNodeName, ekOtherOwner.Name})
		require.Len(t, stdNodes, 1)
		stdNode, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, stdNodes[0], metav1.GetOptions{})
		require.NoError(t, err)
		assert.Nil(t, stdNode.Spec.PodPreemptionPolicy)

		// Flip the kill switch off and trigger OptionsTracker
		// recomputation (done per main loop iteration in prod), then
		// advance past the 30s reconcile interval.
		eval.enabled.Store(false)
		require.NoError(t, builder.GetOptionsTracker().RecomputeOptions())
		time.Sleep(30 * time.Second)
		synctest.Wait()

		assert.Nil(t, preemptionOwners(ctx, t, infra, ekNodeName))
		assert.Equal(t, []string{"other.io/owner"}, preemptionOwners(ctx, t, infra, ekOtherOwner.Name))
	})
}

func TestEkvmsDisableResizePreemptionGateCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)

		var gateEnabled atomic.Bool
		var policyPatchAttempts atomic.Int32
		infra.Fakes.KubeClient.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			patchAction, ok := action.(k8stesting.PatchAction)
			if !ok {
				return false, nil, nil
			}
			if strings.Contains(string(patchAction.GetPatch()), "podPreemptionPolicy") {
				policyPatchAttempts.Add(1)
				if !gateEnabled.Load() {
					return true, nil, apierrors.NewInvalid(
						schema.GroupKind{Kind: "Node"},
						patchAction.GetName(),
						field.ErrorList{field.Forbidden(field.NewPath("spec", "podPreemptionPolicy"), "")},
					)
				}
			}
			return false, nil, nil
		})

		eval := newResizePreemptionEvaluator()
		cfg := newResizePreemptionTestConfig(eval)

		autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)
		ekNodeName := waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)[0]

		// Initial pass attempted 1 patch and entered 1m cooldown (no
		// patch storm across the 30s reconcile tick).
		time.Sleep(45 * time.Second)
		synctest.Wait()
		assert.Equal(t, int32(1), policyPatchAttempts.Load())

		// Enable gate and advance past the 1m cooldown so the probe
		// succeeds.
		gateEnabled.Store(true)
		time.Sleep(30 * time.Second)
		synctest.Wait()

		assert.Equal(t, int32(2), policyPatchAttempts.Load())
		assert.Equal(t, []string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))
	})
}

func TestEkvmsDynamicResizePreemption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		eval := newResizePreemptionEvaluator()

		// Start the ek-standard-8 VM at 2 vCPU / 8 GiB with UAS max size capped
		// at 6.025 vCPU / 24 GiB (below physical 8 vCPU / 32 GiB). Since the EK VM
		// step size is 50m, RoundDownVmSize rounds ReachableMaxSize down to 6 vCPU.
		initialVmSize := ekvmsize.VmSize{MilliCpus: 2000, KBytes: 8 * ekvmsize.GiBToKiB}
		maxVmSize := ekvmsize.VmSize{MilliCpus: 6025, KBytes: 24 * ekvmsize.GiBToKiB}
		infra.Fakes.ResizableVmClient.SetDefaultSize(initialVmSize)
		infra.Fakes.NodeSizeRecommender.SetDefaultMaxSize(maxVmSize)

		cfg := newResizePreemptionTestConfig(eval)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)
		ekNodeName := waitForEkNodesReady(ctx, t, infra, autoscaler, 1, infra.Fakes.NodeSizeRecommender.HasSeenNode)[0]
		integration_synctest.WaitUntil(t, 45*time.Second, time.Second, func() bool {
			return slices.Equal([]string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))
		})

		// pod-a has a deferred resize (4.5 vCPU) that fits within the 6 vCPU cap
		// on its own, while pod-a + pod-b (6.5 vCPU) exceeds the cap.
		podA := kube_test.BuildTestPod("pod-a", 4500, 8*1024*1024*1024)
		podA.Namespace = "default"
		podA.Spec.NodeName = ekNodeName
		podA.Status.Phase = apiv1.PodRunning
		podA.Status.Conditions = []apiv1.PodCondition{{
			Type:   apiv1.PodResizePending,
			Status: apiv1.ConditionTrue,
			Reason: apiv1.PodReasonDeferred,
		}}
		podB := kube_test.BuildTestPod("pod-b", 2000, 4*1024*1024*1024)
		podB.Namespace = "default"
		podB.Spec.NodeName = ekNodeName
		podB.Status.Phase = apiv1.PodRunning
		infra.Fakes.K8s.AddPod(podA)
		infra.Fakes.K8s.AddPod(podB)

		// Advance 2s past the initial reconcile tick before triggering the upsize so
		// the next 30s tick falls within the 30s post-resize grace period.
		// CA clamps the deferred-resize upsize to the rounded-down 6 vCPU cap and
		// keeps disableResizePreemption during the grace period.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()

		calls := infra.Fakes.ResizableVmClient.ResizeCalls()
		require.Len(t, calls, 1, "expected CA to upsize node once to its rounded-down max size")
		assert.Equal(t, int64(6000), calls[0].DesiredCPUMillicores)
		assert.Equal(t, []string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))

		// Advance across the next 30s reconcile tick while still inside the 30s
		// post-resize grace period and run another autoscaler pass; CA must keep
		// disableResizePreemption and avoid sending a duplicate resize.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 28*time.Second)
		assert.Len(t, infra.Fakes.ResizableVmClient.ResizeCalls(), 1)
		assert.Equal(t, []string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))

		// Advance across another 30s reconcile tick past the grace period so CA
		// removes its owner entry.
		time.Sleep(30 * time.Second)
		synctest.Wait()
		assert.Nil(t, preemptionOwners(ctx, t, infra, ekNodeName))

		// Simulate preemption freeing pod-b; remaining pod-a fits within max size,
		// so CA restores its owner entry on the next pass.
		require.NoError(t, infra.Fakes.KubeClient.CoreV1().Pods("default").Delete(ctx, podB.Name, metav1.DeleteOptions{}))
		time.Sleep(30 * time.Second)
		synctest.Wait()
		assert.Equal(t, []string{preemption.DisableResizePreemptionOwner}, preemptionOwners(ctx, t, infra, ekNodeName))
	})
}

// resizePreemptionEvaluator turns on the ResizableVmUpsizeBeforeIpprPreemption
// experiment and lets tests turn its kill switch off at runtime.
type resizePreemptionEvaluator struct {
	enabled atomic.Bool
}

func newResizePreemptionEvaluator() *resizePreemptionEvaluator {
	e := &resizePreemptionEvaluator{}
	e.enabled.Store(true)
	return e
}

func (e *resizePreemptionEvaluator) UpdateReleaseChannel(string)              {}
func (e *resizePreemptionEvaluator) SubscribeToUpdate(experiments.Subscriber) {}

func (e *resizePreemptionEvaluator) EvaluateStringFlagOrFailsafe(flag, failsafe string) string {
	if flag == experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag {
		return "0.0.0"
	}
	return failsafe
}

func (e *resizePreemptionEvaluator) EvaluateBoolFlagOrFailsafe(flag string, failsafe bool) bool {
	if flag == experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag {
		return e.enabled.Load()
	}
	return failsafe
}

func (e *resizePreemptionEvaluator) DirectLaunchBoolFlag(string) bool {
	return true
}

func newResizePreemptionTestConfig(eval experiments.Evaluator, extraPools ...*gke_api_beta.NodePool) *integration.TestConfig {
	pools := append([]*gke_api_beta.NodePool{ekNodePool("ek-pool", 1, 3, nil)}, extraPools...)
	cfg := integration.NewTestConfig().
		WithNodePools(pools...).
		WithOverrides(integration.WithEkvmsEnabled(true)).
		WithClusterOverrides(integration.WithKubernetesAlphaEnabled())
	cfg.ExperimentEvaluator = eval
	return cfg
}

// preemptionOwners returns the node's disableResizePreemption owners.
func preemptionOwners(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, nodeName string) []string {
	t.Helper()
	node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	if node.Spec.PodPreemptionPolicy == nil {
		return nil
	}
	return node.Spec.PodPreemptionPolicy.DisableResizePreemption
}
