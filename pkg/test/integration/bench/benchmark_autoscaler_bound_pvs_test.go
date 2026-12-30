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

package bench

import (
	"fmt"
	"maps"
	"strconv"
	"testing"
	"time"

	"google.golang.org/api/container/v1beta1"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/component-helpers/storage/ephemeral"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/utils/ptr"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	boundPVsStorageClass = "standard-rwo"
	boundPVsVolumeName   = "data"
)

// BenchmarkRunOnceScaleUpWithManyBoundPVs reproduces the VolumeBinding
// bottleneck when many Bound PVs share a WaitForFirstConsumer StorageClass and
// pending StatefulSet pods each have a generic ephemeral volume backed by an
// unbound PVC. On each predicate check across FilterOutSchedulable,
// PredicatePodShardFilter, SchedulablePodGroups, and
// BinpackingNodeEstimator.Estimate, PVAssumeCache.ListPVs copies every Bound PV
// in the StorageClass, and VolumeBinding.Filter (FindMatchingVolume) scans that
// slice on every passing worker-node check.
//
// The scale follows snapshots of an affected production cluster taken over two
// days: 2.9k-10.3k PVs (p50 5.8k), all Bound and none Available, and 0-2.7k
// pending pods with an unbound ephemeral PVC (p50 1.2k, p90 2.2k). The
// benchmark uses 15,000 Bound PVs, within the 10k-20k reported for the
// incident, and 500 pending pods to keep one iteration around half a minute.
func BenchmarkRunOnceScaleUpWithManyBoundPVs(b *testing.B) {
	// 15,000 Bound PVs, 500 pending pods with unique ephemeral PVCs, 7 regional
	// pools (21 node groups).
	for _, tc := range []struct {
		name          string
		filterPVIndex bool
	}{
		{name: "unfiltered", filterPVIndex: false},
		{name: "filtered", filterPVIndex: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			boundPVsScaleUp(15000, 500, 7, tc.filterPVIndex).run(b)
		})
	}
}

// TestRunOnceScaleUpWithManyBoundPVs runs the bound-PVs benchmark scenario at a
// small scale in CI to ensure it stays functional.
func TestRunOnceScaleUpWithManyBoundPVs(t *testing.T) {
	for _, filterPVIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("filter=%t", filterPVIndex), func(t *testing.T) {
			boundPVsScaleUp(50, 10, 2, filterPVIndex).run(t)
		})
	}
}

// TestRunOnceScaleUpWithAvailableZonalPV verifies that an Available
// WaitForFirstConsumer PV pinned to a specific zone still steers scale-up
// identically with --filter-pv-storage-class-index enabled and disabled.
func TestRunOnceScaleUpWithAvailableZonalPV(t *testing.T) {
	const (
		staticSC   = "local-zonal"
		targetZone = "us-central1-b"
	)

	for _, filterPVIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("filter=%t", filterPVIndex), func(t *testing.T) {
			scenario{
				given: func() *integration.TestConfig {
					return integration.NewTestConfig().
						WithOverrides(integration.WithFilterPVStorageClassIndex(filterPVIndex)).
						WithNodePools(
							integration.DefaultNodePool(
								integration.WithNodePoolName("anchor-pool"),
								integration.WithNodePoolMachineType("e2-standard-2"),
								integration.WithNodePoolSize(1),
								integration.WithNodePoolAutoscalingEnabled(false),
								integration.WithNodePoolTaints(&container.NodeTaint{
									Key:    "bench-anchor",
									Value:  "true",
									Effect: "NO_SCHEDULE",
								}),
							),
							integration.DefaultNodePool(
								integration.WithNodePoolName("worker-pool"),
								integration.WithNodePoolMachineType("e2-standard-4"),
								integration.WithNodePoolSize(0),
								integration.WithNodePoolMax(10),
							),
						)
				},
				when: func(infra *integration.TestInfrastructure) {
					tracker := infra.Fakes.KubeClient.Tracker()
					mustAdd := func(obj runtime.Object) {
						if err := tracker.Add(obj); err != nil {
							panic(fmt.Errorf("adding %T to fake tracker: %w", obj, err))
						}
					}

					// Use kubernetes.io/no-provisioner so dynamic provisioning cannot
					// satisfy the PVC; only the Available zonal PV in targetZone can
					// make a zone feasible.
					mustAdd(&storagev1.StorageClass{
						ObjectMeta:        metav1.ObjectMeta{Name: staticSC},
						Provisioner:       "kubernetes.io/no-provisioner",
						VolumeBindingMode: ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
					})

					pvStorage := apiv1.ResourceList{apiv1.ResourceStorage: resource.MustParse("10Gi")}
					for i := 0; i < 50; i++ {
						claimName := fmt.Sprintf("bound-pvc-%d", i)
						mustAdd(&apiv1.PersistentVolume{
							ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("bound-pv-%d", i)},
							Spec: apiv1.PersistentVolumeSpec{
								Capacity:         pvStorage,
								AccessModes:      []apiv1.PersistentVolumeAccessMode{apiv1.ReadWriteOnce},
								StorageClassName: staticSC,
								ClaimRef: &apiv1.ObjectReference{
									Namespace: apiv1.NamespaceDefault,
									Name:      claimName,
									UID:       types.UID(claimName),
								},
							},
							Status: apiv1.PersistentVolumeStatus{Phase: apiv1.VolumeBound},
						})
					}

					mustAdd(&apiv1.PersistentVolume{
						ObjectMeta: metav1.ObjectMeta{Name: "available-zonal-pv"},
						Spec: apiv1.PersistentVolumeSpec{
							Capacity:         pvStorage,
							AccessModes:      []apiv1.PersistentVolumeAccessMode{apiv1.ReadWriteOnce},
							StorageClassName: staticSC,
							NodeAffinity: &apiv1.VolumeNodeAffinity{
								Required: &apiv1.NodeSelector{
									NodeSelectorTerms: []apiv1.NodeSelectorTerm{{
										MatchExpressions: []apiv1.NodeSelectorRequirement{{
											Key:      apiv1.LabelTopologyZone,
											Operator: apiv1.NodeSelectorOpIn,
											Values:   []string{targetZone},
										}},
									}},
								},
							},
						},
						Status: apiv1.PersistentVolumeStatus{Phase: apiv1.VolumeAvailable},
					})

					mustAdd(&apiv1.PersistentVolumeClaim{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "zonal-pvc",
							Namespace: apiv1.NamespaceDefault,
						},
						Spec: apiv1.PersistentVolumeClaimSpec{
							AccessModes:      []apiv1.PersistentVolumeAccessMode{apiv1.ReadWriteOnce},
							StorageClassName: ptr.To(staticSC),
							Resources:        apiv1.VolumeResourceRequirements{Requests: pvStorage},
						},
						Status: apiv1.PersistentVolumeClaimStatus{Phase: apiv1.ClaimPending},
					})

					pod := tu.BuildTestPod("zonal-pod", 1000, 1024*1024*1024, tu.MarkUnschedulable())
					pod.Spec.Volumes = []apiv1.Volume{{
						Name: boundPVsVolumeName,
						VolumeSource: apiv1.VolumeSource{
							PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{ClaimName: "zonal-pvc"},
						},
					}}
					mustAdd(pod)
				},
				then: func(tb testing.TB, infra *integration.TestInfrastructure) {
					tb.Helper()
					workerTargets := make(map[string]int64, len(integration.DefaultZones))
					for _, zone := range integration.DefaultZones {
						migs, err := infra.Fakes.GceService.FetchAllMigs(zone)
						if err != nil {
							tb.Fatalf("FetchAllMigs(%s): %v", zone, err)
						}
						for _, mig := range migs {
							if mig.Name == "worker-pool" {
								workerTargets[zone] = mig.TargetSize
							}
						}
					}
					want := map[string]int64{
						"us-central1-a": 0,
						"us-central1-b": 1,
						"us-central1-c": 0,
					}
					if !maps.Equal(workerTargets, want) {
						tb.Fatalf("worker-pool target sizes = %v, want %v", workerTargets, want)
					}
				},
			}.run(t)
		})
	}
}

func boundPVsScaleUp(numBoundPVs, numPendingPods, numPools int, filterPVIndex bool) scenario {
	anchorNodes := len(integration.DefaultZones)
	// On e2-standard-32 (32 vCPU minus OS reserved), ~30 pods of 1000m fit per node.
	minAdded := (numPendingPods + 31) / 32
	maxAdded := (numPendingPods + 24) / 25
	return scenario{
		given: func() *integration.TestConfig {
			cfg := integration.NewTestConfig().
				WithClusterWideLimits(2000, 64000, 256000*1024*1024*1024).
				WithOverrides(
					integration.WithMaxBinpackingTime(300*time.Second),
					integration.WithMaxNodesPerScaleUp(numPendingPods),
					integration.WithFilterPVStorageClassIndex(filterPVIndex),
				).
				WithNodePools(integration.DefaultNodePool(
					integration.WithNodePoolName("anchor-pool"),
					integration.WithNodePoolMachineType("e2-standard-2"),
					integration.WithNodePoolSize(1),
					integration.WithNodePoolAutoscalingEnabled(false),
					integration.WithNodePoolTaints(&container.NodeTaint{
						Key:    "bench-anchor",
						Value:  "true",
						Effect: "NO_SCHEDULE",
					}),
				))

			for i := 0; i < numPools; i++ {
				cfg = cfg.WithNodePools(integration.DefaultNodePool(
					integration.WithNodePoolName(fmt.Sprintf("worker-pool-%d", i)),
					integration.WithNodePoolMachineType("e2-standard-32"),
					integration.WithNodePoolSize(0),
					integration.WithNodePoolMax(1000),
				))
			}
			return cfg
		},
		when: func(infra *integration.TestInfrastructure) {
			tracker := infra.Fakes.KubeClient.Tracker()
			mustAdd := func(obj runtime.Object) {
				if err := tracker.Add(obj); err != nil {
					panic(fmt.Errorf("failed to add %T to fake tracker: %w", obj, err))
				}
			}

			mustAdd(&storagev1.StorageClass{
				ObjectMeta:        metav1.ObjectMeta{Name: boundPVsStorageClass},
				Provisioner:       "pd.csi.storage.gke.io",
				VolumeBindingMode: ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
			})

			// Seed Bound PVs directly in the tracker before informers start to avoid
			// watch-channel overhead during setup.
			pvStorage := apiv1.ResourceList{apiv1.ResourceStorage: resource.MustParse("10Gi")}
			for i := 0; i < numBoundPVs; i++ {
				claimName := fmt.Sprintf("bound-pvc-%d", i)
				mustAdd(&apiv1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("bound-pv-%d", i)},
					Spec: apiv1.PersistentVolumeSpec{
						Capacity:         pvStorage,
						AccessModes:      []apiv1.PersistentVolumeAccessMode{apiv1.ReadWriteOnce},
						StorageClassName: boundPVsStorageClass,
						ClaimRef: &apiv1.ObjectReference{
							Namespace: apiv1.NamespaceDefault,
							Name:      claimName,
							UID:       types.UID(claimName),
						},
					},
					Status: apiv1.PersistentVolumeStatus{Phase: apiv1.VolumeBound},
				})
			}

			// Pending pods belong to one StatefulSet and have identical specs: each
			// has a generic ephemeral volume from the same template. The per-pod
			// StatefulSet labels keep them in separate equivalence groups, as in
			// production. Each pod gets the unbound PVC that the ephemeral volume
			// controller would create: named <pod>-<volume> and controlled by the
			// pod, without which VolumeBinding rejects the pod before listing PVs.
			claimSpec := apiv1.PersistentVolumeClaimSpec{
				AccessModes:      []apiv1.PersistentVolumeAccessMode{apiv1.ReadWriteOnce},
				StorageClassName: ptr.To(boundPVsStorageClass),
				Resources:        apiv1.VolumeResourceRequirements{Requests: pvStorage},
			}
			for i := 0; i < numPendingPods; i++ {
				podName := fmt.Sprintf("bound-pvs-sts-%d", i)
				pod := tu.BuildTestPod(
					podName, 1000, 1024*1024*1024,
					tu.MarkUnschedulable(),
					tu.WithControllerOwnerRef("bound-pvs-sts", "StatefulSet", "bound-pvs-sts-uid"),
					tu.WithLabels(map[string]string{
						appsv1.StatefulSetPodNameLabel: podName,
						appsv1.PodIndexLabel:           strconv.Itoa(i),
					}),
				)
				pod.Spec.Volumes = []apiv1.Volume{{
					Name: boundPVsVolumeName,
					VolumeSource: apiv1.VolumeSource{
						Ephemeral: &apiv1.EphemeralVolumeSource{
							VolumeClaimTemplate: &apiv1.PersistentVolumeClaimTemplate{Spec: claimSpec},
						},
					},
				}}
				mustAdd(pod)

				mustAdd(&apiv1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:            ephemeral.VolumeClaimName(pod, &pod.Spec.Volumes[0]),
						Namespace:       pod.Namespace,
						OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(pod, apiv1.SchemeGroupVersion.WithKind("Pod"))},
					},
					Spec:   claimSpec,
					Status: apiv1.PersistentVolumeClaimStatus{Phase: apiv1.ClaimPending},
				})
			}
		},
		then: verifyTargetNumberOfNodesInRange(anchorNodes+minAdded, anchorNodes+maxAdded),
	}
}
