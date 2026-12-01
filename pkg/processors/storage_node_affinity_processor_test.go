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

package processors

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/utils/ptr"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
)

type mockSerenityCloudProvider struct {
	ProcessorsCloudProvider
	autopilotEnabled bool
}

func (m *mockSerenityCloudProvider) IsMachineSerenityLabelsEnabled() bool {
	return true
}

func (m *mockSerenityCloudProvider) IsAutopilotEnabled() bool {
	return m.autopilotEnabled
}

func TestStorageNodeAffinityPodListProcessor(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)

	scName := "hd-sc"
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "hyperdisk-balanced"},
	}
	err := scInformer.Informer().GetIndexer().Add(sc)
	assert.NoError(t, err)

	pvc := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "hd-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(pvc)
	assert.NoError(t, err)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{
				{
					Name: "data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "hd-pvc",
						},
					},
				},
			},
		},
	}

	ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
	processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 1)
	assert.Equal(t, "true", processedPods[0].Spec.NodeSelector["disk-type.gke.io/hyperdisk-balanced"])
}

func TestStorageNodeAffinityPodListProcessor_DualStorage(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)

	hdSCName := "hd-sc"
	hdSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: hdSCName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "hyperdisk-balanced"},
	}
	err := scInformer.Informer().GetIndexer().Add(hdSC)
	assert.NoError(t, err)

	pdSCName := "pd-sc"
	pdSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: pdSCName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "pd-balanced"},
	}
	err = scInformer.Informer().GetIndexer().Add(pdSC)
	assert.NoError(t, err)

	hdPVC := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "hd-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &hdSCName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(hdPVC)
	assert.NoError(t, err)

	pdPVC := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &pdSCName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(pdPVC)
	assert.NoError(t, err)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dual-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{
				{
					Name: "hd-data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "hd-pvc",
						},
					},
				},
				{
					Name: "pd-data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "pd-pvc",
						},
					},
				},
			},
		},
	}

	ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
	processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 1)
	assert.Equal(t, "true", processedPods[0].Spec.NodeSelector["disk-type.gke.io/hyperdisk-balanced"])
	assert.Equal(t, "true", processedPods[0].Spec.NodeSelector["disk-type.gke.io/pd-balanced"])

	// Test skip when experiment flag is disabled (ctx is nil or IsMachineSerenityLabelsEnabled is false)
	skippedPods, err := processor.Process(context.TODO(), nil, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, skippedPods, 1)
	assert.Nil(t, skippedPods[0].Spec.NodeSelector)
}

func TestStorageNodeAffinityPodListProcessor_NonGkePdCsiDriver(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)

	scName := "filestore-sc"
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "filestore.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "multishare"},
	}
	err := scInformer.Informer().GetIndexer().Add(sc)
	assert.NoError(t, err)

	pvc := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "filestore-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(pvc)
	assert.NoError(t, err)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "filestore-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{
				{
					Name: "data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "filestore-pvc",
						},
					},
				},
			},
		},
	}

	ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
	processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 1)
	assert.Nil(t, processedPods[0].Spec.NodeSelector)
}

func TestStorageNodeAffinityPodListProcessor_DynamicDiskType(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)

	scName := "dynamic-sc"
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "dynamic"},
	}
	err := scInformer.Informer().GetIndexer().Add(sc)
	assert.NoError(t, err)

	pvc := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "dynamic-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(pvc)
	assert.NoError(t, err)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dynamic-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{
				{
					Name: "data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "dynamic-pvc",
						},
					},
				},
			},
		},
	}

	ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
	processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 1)
	assert.Nil(t, processedPods[0].Spec.NodeSelector)
}

func TestStorageNodeAffinityPodListProcessor_BoundPV(t *testing.T) {
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)

	scName := "hd-sc"
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "hyperdisk-balanced"},
	}
	err := scInformer.Informer().GetIndexer().Add(sc)
	assert.NoError(t, err)

	pvName := "bound-pv"
	pv := &apiv1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: apiv1.PersistentVolumeSpec{
			PersistentVolumeSource: apiv1.PersistentVolumeSource{
				CSI: &apiv1.CSIPersistentVolumeSource{
					Driver: "pd.csi.storage.gke.io",
				},
			},
		},
	}
	err = pvInformer.Informer().GetIndexer().Add(pv)
	assert.NoError(t, err)

	pvc := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "bound-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			VolumeName:       pvName,
		},
	}
	err = pvcInformer.Informer().GetIndexer().Add(pvc)
	assert.NoError(t, err)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "bound-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{
				{
					Name: "data",
					VolumeSource: apiv1.VolumeSource{
						PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
							ClaimName: "bound-pvc",
						},
					},
				},
			},
		},
	}

	ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
	processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 1)
	assert.Equal(t, "true", processedPods[0].Spec.NodeSelector["disk-type.gke.io/hyperdisk-balanced"])
}

func TestStorageNodeAffinityPodListProcessor_BoundNonPdPVAndEmptyStorageClass(t *testing.T) {
	emptySC := ""
	defaultSCName := "standard-rwo"
	defaultSC := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:        defaultSCName,
			Annotations: map[string]string{isDefaultStorageClassAnnotation: "true"},
		},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "pd-balanced"},
	}

	filestorePV := &apiv1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "filestore-pv"},
		Spec: apiv1.PersistentVolumeSpec{
			PersistentVolumeSource: apiv1.PersistentVolumeSource{
				CSI: &apiv1.CSIPersistentVolumeSource{
					Driver: "filestore.csi.storage.gke.io",
				},
			},
		},
	}
	pdPVWithoutTypeAttr := &apiv1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-pv"},
		Spec: apiv1.PersistentVolumeSpec{
			PersistentVolumeSource: apiv1.PersistentVolumeSource{
				CSI: &apiv1.CSIPersistentVolumeSource{
					Driver: "pd.csi.storage.gke.io",
				},
			},
		},
	}

	tests := []struct {
		name             string
		pvc              *apiv1.PersistentVolumeClaim
		wantNodeSelector map[string]string
	}{
		{
			name: "bound to Filestore CSI PV with empty storageClassName does not fall back to default PD StorageClass",
			pvc: &apiv1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "default"},
				Spec: apiv1.PersistentVolumeClaimSpec{
					StorageClassName: &emptySC,
					VolumeName:       "filestore-pv",
				},
			},
			wantNodeSelector: nil,
		},
		{
			name: "unbound PVC with explicit empty storageClassName does not fall back to default PD StorageClass",
			pvc: &apiv1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "default"},
				Spec: apiv1.PersistentVolumeClaimSpec{
					StorageClassName: &emptySC,
				},
			},
			wantNodeSelector: nil,
		},
		{
			name: "bound to PD CSI PV without volumeAttributes type falls back to PVC StorageClass",
			pvc: &apiv1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "default"},
				Spec: apiv1.PersistentVolumeClaimSpec{
					StorageClassName: &defaultSCName,
					VolumeName:       "pd-pv",
				},
			},
			wantNodeSelector: map[string]string{"disk-type.gke.io/pd-balanced": "true"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			informerFactory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
			pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
			scInformer := informerFactory.Storage().V1().StorageClasses()
			pvInformer := informerFactory.Core().V1().PersistentVolumes()

			assert.NoError(t, scInformer.Informer().GetIndexer().Add(defaultSC))
			assert.NoError(t, pvInformer.Informer().GetIndexer().Add(filestorePV))
			assert.NoError(t, pvInformer.Informer().GetIndexer().Add(pdPVWithoutTypeAttr))
			assert.NoError(t, pvcInformer.Informer().GetIndexer().Add(tc.pvc))

			processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), nil, nil)
			pod := &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
				Spec: apiv1.PodSpec{
					Volumes: []apiv1.Volume{
						{
							Name: "data",
							VolumeSource: apiv1.VolumeSource{
								PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
									ClaimName: tc.pvc.Name,
								},
							},
						},
					},
				},
			}

			ctx := &ca_context.AutoscalingContext{CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: true}}
			processedPods, err := processor.Process(context.TODO(), ctx, []*apiv1.Pod{pod})
			assert.NoError(t, err)
			assert.Len(t, processedPods, 1)
			assert.Equal(t, tc.wantNodeSelector, processedPods[0].Spec.NodeSelector)
		})
	}
}

func TestStorageNodeAffinityPodListProcessor_ComputeClassScoping(t *testing.T) {
	scName := "pd-sc"
	pdSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "pd-balanced"},
	}
	pdPVC := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-pvc", Namespace: "default"},
		Spec: apiv1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}

	newPodWithPVC := func(name string, nodeSelector map[string]string, affinity *apiv1.Affinity) *apiv1.Pod {
		return &apiv1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: apiv1.PodSpec{
				NodeSelector: nodeSelector,
				Affinity:     affinity,
				Volumes: []apiv1.Volume{
					{
						Name: "data",
						VolumeSource: apiv1.VolumeSource{
							PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{
								ClaimName: pdPVC.Name,
							},
						},
					},
				},
			},
		}
	}

	nodeAffinityForCC := func(ccName string) *apiv1.Affinity {
		return &apiv1.Affinity{
			NodeAffinity: &apiv1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
					NodeSelectorTerms: []apiv1.NodeSelectorTerm{
						{
							MatchExpressions: []apiv1.NodeSelectorRequirement{
								{
									Key:      gkelabels.ComputeClassLabel,
									Operator: apiv1.NodeSelectorOpIn,
									Values:   []string{ccName},
								},
							},
						},
					},
				},
			},
		}
	}

	newCCC := func(name string, opts ...crd.TestCrdOption) crd.CRD {
		allOpts := append([]crd.TestCrdOption{
			crd.WithName(name),
			crd.WithLabel(gkelabels.ComputeClassLabel),
		}, opts...)
		return crd.NewTestCrd(allOpts...)
	}

	gpRule := rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily)))
	gpSpotRule := rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily)), rules.WithSpotRule(ptr.To(true)))
	gpArmRule := rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposeArmPodFamily)))
	n2FamilyRule := rules.NewRule(rules.WithMachineFamilyRule(ptr.To("n2")))
	customMachineRule := rules.NewRule(rules.WithMachineTypeRule(ptr.To("e2-custom-4-10240")))
	n1CustomMachineRule := rules.NewRule(rules.WithMachineTypeRule(ptr.To("custom-4-16384")))
	standardMachineRule := rules.NewRule(rules.WithMachineTypeRule(ptr.To("e2-standard-4")))

	tests := []struct {
		name             string
		autopilotCluster bool
		crds             []crd.CRD
		defaultCRDName   string
		nilCCCLister     bool
		pod              *apiv1.Pod
		wantInjected     bool
	}{
		// Standard cluster cases
		{
			name:             "standard cluster plain pod without compute class is skipped",
			autopilotCluster: false,
			pod:              newPodWithPVC("std-plain", nil, nil),
			wantInjected:     false,
		},
		{
			name:             "standard cluster custom compute class with machineFamily only is skipped",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("std-n2", crd.WithRules([]rules.Rule{n2FamilyRule})),
			},
			pod:          newPodWithPVC("std-ccc-n2", map[string]string{gkelabels.ComputeClassLabel: "std-n2"}, nil),
			wantInjected: false,
		},
		{
			name:             "standard cluster custom compute class with custom machineType is skipped",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("std-custom", crd.WithRules([]rules.Rule{customMachineRule})),
			},
			pod:          newPodWithPVC("std-ccc-custom", map[string]string{gkelabels.ComputeClassLabel: "std-custom"}, nil),
			wantInjected: false,
		},
		{
			name:             "standard cluster compute class with podFamily but autopilot disabled is skipped",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("non-ap-podfamily", crd.WithRules([]rules.Rule{gpRule})),
			},
			pod:          newPodWithPVC("std-non-ap-pf", map[string]string{gkelabels.ComputeClassLabel: "non-ap-podfamily"}, nil),
			wantInjected: false,
		},
		{
			name:             "standard cluster autopilot-managed compute class without podFamily is skipped",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("ap-managed-n2", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{n2FamilyRule})),
			},
			pod:          newPodWithPVC("std-ap-n2", map[string]string{gkelabels.ComputeClassLabel: "ap-managed-n2"}, nil),
			wantInjected: false,
		},
		{
			name:             "standard cluster built-in autopilot compute class via nodeSelector is injected",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("autopilot", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpRule})),
			},
			pod:          newPodWithPVC("std-autopilot", map[string]string{gkelabels.ComputeClassLabel: "autopilot"}, nil),
			wantInjected: true,
		},
		{
			name:             "standard cluster built-in autopilot compute class via nodeAffinity is injected",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("autopilot", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpRule})),
			},
			pod:          newPodWithPVC("std-autopilot-affinity", nil, nodeAffinityForCC("autopilot")),
			wantInjected: true,
		},
		{
			name:             "standard cluster built-in autopilot-spot compute class is injected",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("autopilot-spot", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpSpotRule})),
			},
			pod:          newPodWithPVC("std-autopilot-spot", nil, nodeAffinityForCC("autopilot-spot")),
			wantInjected: true,
		},
		{
			name:             "standard cluster autopilot-arm compute class is skipped",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("autopilot-arm", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpArmRule})),
			},
			pod:          newPodWithPVC("std-autopilot-arm", map[string]string{gkelabels.ComputeClassLabel: "autopilot-arm"}, nil),
			wantInjected: false,
		},
		{
			name:             "standard cluster custom compute class with mixed priorities including general-purpose podFamily is injected",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC("custom-mixed", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{n2FamilyRule, gpRule})),
			},
			pod:          newPodWithPVC("std-custom-mixed", map[string]string{gkelabels.ComputeClassLabel: "custom-mixed"}, nil),
			wantInjected: true,
		},
		{
			name:             "standard cluster default compute class with autopilot general-purpose podFamily is injected",
			autopilotCluster: false,
			crds: []crd.CRD{
				newCCC(gkelabels.DefaultCCCName, crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpRule})),
			},
			defaultCRDName: gkelabels.DefaultCCCName,
			pod:            newPodWithPVC("std-default-cc", nil, nil),
			wantInjected:   true,
		},
		{
			name:             "standard cluster pod referencing missing compute class is skipped",
			autopilotCluster: false,
			pod:              newPodWithPVC("std-missing-cc", map[string]string{gkelabels.ComputeClassLabel: "does-not-exist"}, nil),
			wantInjected:     false,
		},
		{
			name:             "standard cluster with nil cccLister is skipped",
			autopilotCluster: false,
			nilCCCLister:     true,
			pod:              newPodWithPVC("std-nil-lister", map[string]string{gkelabels.ComputeClassLabel: "autopilot"}, nil),
			wantInjected:     false,
		},
		// Autopilot cluster cases (inject for all pods except DoNotScaleUp custom-machineType-only ComputeClasses)
		{
			name:             "autopilot cluster default pod without compute class is injected",
			autopilotCluster: true,
			pod:              newPodWithPVC("ap-default", nil, nil),
			wantInjected:     true,
		},
		{
			name:             "autopilot cluster predefined Balanced compute class is injected",
			autopilotCluster: true,
			pod:              newPodWithPVC("ap-balanced", map[string]string{gkelabels.ComputeClassLabel: "Balanced"}, nil),
			wantInjected:     true,
		},
		{
			name:             "autopilot cluster custom compute class with general-purpose podFamily is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-gp", crd.WithRules([]rules.Rule{gpRule})),
			},
			pod:          newPodWithPVC("ap-ccc-gp", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-gp"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster autopilot-spot compute class is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("autopilot-spot", crd.WithAutopilotManaged(), crd.WithRules([]rules.Rule{gpSpotRule})),
			},
			pod:          newPodWithPVC("ap-spot", map[string]string{gkelabels.ComputeClassLabel: "autopilot-spot"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster custom compute class with ScaleUpAnyway is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-fallback", crd.WithRules([]rules.Rule{n2FamilyRule}), crd.WithScaleUpAnyway()),
			},
			pod:          newPodWithPVC("ap-ccc-fallback", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-fallback"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster DoNotScaleUp compute class with only custom machineType rule is skipped",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-only", crd.WithRules([]rules.Rule{customMachineRule})),
			},
			pod:          newPodWithPVC("ap-ccc-custom-only", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-only"}, nil),
			wantInjected: false,
		},
		{
			name:             "autopilot cluster DoNotScaleUp compute class with multiple custom machineType rules is skipped",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-multi-custom", crd.WithRules([]rules.Rule{customMachineRule, n1CustomMachineRule})),
			},
			pod:          newPodWithPVC("ap-ccc-multi-custom", map[string]string{gkelabels.ComputeClassLabel: "ap-multi-custom"}, nil),
			wantInjected: false,
		},
		{
			name:             "autopilot cluster ScaleUpAnyway compute class with only custom machineType rules is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-scaleupanyway", crd.WithRules([]rules.Rule{customMachineRule}), crd.WithScaleUpAnyway()),
			},
			pod:          newPodWithPVC("ap-ccc-custom-scaleupanyway", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-scaleupanyway"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster DoNotScaleUp compute class mixing custom and standard machineTypes is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-and-standard", crd.WithRules([]rules.Rule{customMachineRule, standardMachineRule})),
			},
			pod:          newPodWithPVC("ap-ccc-custom-standard", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-and-standard"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster DoNotScaleUp compute class mixing custom machineType and general-purpose podFamily is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-custom-and-gp", crd.WithRules([]rules.Rule{customMachineRule, gpRule})),
			},
			pod:          newPodWithPVC("ap-ccc-custom-gp", map[string]string{gkelabels.ComputeClassLabel: "ap-custom-and-gp"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster DoNotScaleUp compute class with empty rules is injected",
			autopilotCluster: true,
			crds: []crd.CRD{
				newCCC("ap-empty-rules"),
			},
			pod:          newPodWithPVC("ap-ccc-empty", map[string]string{gkelabels.ComputeClassLabel: "ap-empty-rules"}, nil),
			wantInjected: true,
		},
		{
			name:             "autopilot cluster with nil cccLister is injected",
			autopilotCluster: true,
			nilCCCLister:     true,
			pod:              newPodWithPVC("ap-nil-lister", nil, nil),
			wantInjected:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			informerFactory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
			pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
			scInformer := informerFactory.Storage().V1().StorageClasses()
			pvInformer := informerFactory.Core().V1().PersistentVolumes()

			assert.NoError(t, scInformer.Informer().GetIndexer().Add(pdSC))
			assert.NoError(t, pvcInformer.Informer().GetIndexer().Add(pdPVC))

			var cccLister lister.Lister
			if !tc.nilCCCLister {
				mockLister := lister.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
				if tc.defaultCRDName != "" {
					mockLister.SetDefaultCrdName(tc.defaultCRDName)
				}
				cccLister = mockLister
			}

			processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), cccLister, experiments.NewMockManager())
			ctx := &ca_context.AutoscalingContext{
				CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: tc.autopilotCluster},
			}

			processedPods, err := processor.Process(t.Context(), ctx, []*apiv1.Pod{tc.pod})
			assert.NoError(t, err)
			assert.Len(t, processedPods, 1)

			diskLabelKey := gkelabels.SupportedDiskTypeKey("pd-balanced")
			if tc.wantInjected {
				assert.Equal(t, "true", processedPods[0].Spec.NodeSelector[diskLabelKey])
				// Verify the original cached pod was not mutated in place.
				assert.Empty(t, tc.pod.Spec.NodeSelector[diskLabelKey])
			} else {
				assert.Empty(t, processedPods[0].Spec.NodeSelector[diskLabelKey])
			}
		})
	}
}

func TestStorageNodeAffinityPodListProcessor_ScopeFlagDisabled(t *testing.T) {
	scName := "pd-sc"
	pdSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "pd-balanced"},
	}
	pdPVC := &apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-pvc", Namespace: "default"},
		Spec:       apiv1.PersistentVolumeClaimSpec{StorageClassName: &scName},
	}
	pvcVolumes := []apiv1.Volume{
		{
			Name: "data",
			VolumeSource: apiv1.VolumeSource{
				PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{ClaimName: pdPVC.Name},
			},
		},
	}
	customOnlyCC := crd.NewTestCrd(
		crd.WithName("ap-custom-only"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithMachineTypeRule(ptr.To("e2-custom-4-10240"))),
		}),
	)
	disabledManager := experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
		experiments.ScopeStorageNodeAffinityFlag: false,
	}, nil)

	tests := []struct {
		name               string
		autopilotCluster   bool
		experimentsManager experiments.Manager
		pod                *apiv1.Pod
	}{
		{
			name:               "standard cluster direct-launch flag disabled injects plain pod",
			autopilotCluster:   false,
			experimentsManager: disabledManager,
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "std-killswitch-off", Namespace: "default"},
				Spec:       apiv1.PodSpec{Volumes: pvcVolumes},
			},
		},
		{
			name:               "standard cluster nil experimentsManager injects plain pod",
			autopilotCluster:   false,
			experimentsManager: nil,
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "std-nil-em", Namespace: "default"},
				Spec:       apiv1.PodSpec{Volumes: pvcVolumes},
			},
		},
		{
			name:               "autopilot cluster direct-launch flag disabled injects custom machineType DoNotScaleUp pod",
			autopilotCluster:   true,
			experimentsManager: disabledManager,
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "ap-killswitch-off", Namespace: "default"},
				Spec: apiv1.PodSpec{
					NodeSelector: map[string]string{gkelabels.ComputeClassLabel: "ap-custom-only"},
					Volumes:      pvcVolumes,
				},
			},
		},
		{
			name:               "autopilot cluster nil experimentsManager injects custom machineType DoNotScaleUp pod",
			autopilotCluster:   true,
			experimentsManager: nil,
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "ap-nil-em", Namespace: "default"},
				Spec: apiv1.PodSpec{
					NodeSelector: map[string]string{gkelabels.ComputeClassLabel: "ap-custom-only"},
					Volumes:      pvcVolumes,
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			informerFactory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
			pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
			scInformer := informerFactory.Storage().V1().StorageClasses()
			pvInformer := informerFactory.Core().V1().PersistentVolumes()

			assert.NoError(t, scInformer.Informer().GetIndexer().Add(pdSC))
			assert.NoError(t, pvcInformer.Informer().GetIndexer().Add(pdPVC))

			cccLister := lister.NewMockCrdListerWithLabel([]crd.CRD{customOnlyCC}, gkelabels.ComputeClassLabel)
			processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), cccLister, tc.experimentsManager)
			ctx := &ca_context.AutoscalingContext{
				CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: tc.autopilotCluster},
			}

			processedPods, err := processor.Process(t.Context(), ctx, []*apiv1.Pod{tc.pod})
			assert.NoError(t, err)
			assert.Len(t, processedPods, 1)

			diskLabelKey := gkelabels.SupportedDiskTypeKey("pd-balanced")
			assert.Equal(t, "true", processedPods[0].Spec.NodeSelector[diskLabelKey])
			assert.Empty(t, tc.pod.Spec.NodeSelector[diskLabelKey])
		})
	}
}

func TestStorageNodeAffinityPodListProcessor_MixedPodsInStandardCluster(t *testing.T) {
	informerFactory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()

	scName := "pd-sc"
	assert.NoError(t, scInformer.Informer().GetIndexer().Add(&storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: "pd.csi.storage.gke.io",
		Parameters:  map[string]string{"type": "pd-balanced"},
	}))
	assert.NoError(t, pvcInformer.Informer().GetIndexer().Add(&apiv1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-pvc", Namespace: "default"},
		Spec:       apiv1.PersistentVolumeClaimSpec{StorageClassName: &scName},
	}))

	autopilotCC := crd.NewTestCrd(
		crd.WithName("autopilot"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAutopilotManaged(),
		crd.WithRules([]rules.Rule{
			rules.NewRule(rules.WithPodFamilyRule(ptr.To(rules.GeneralPurposePodFamily))),
		}),
	)
	cccLister := lister.NewMockCrdListerWithLabel([]crd.CRD{autopilotCC}, gkelabels.ComputeClassLabel)
	processor := NewStorageNodeAffinityPodListProcessor(pvcInformer.Lister(), scInformer.Lister(), pvInformer.Lister(), cccLister, experiments.NewMockManager())

	pvcVolumes := []apiv1.Volume{
		{
			Name: "data",
			VolumeSource: apiv1.VolumeSource{
				PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{ClaimName: "pd-pvc"},
			},
		},
	}
	standardPod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "standard-pod", Namespace: "default"},
		Spec:       apiv1.PodSpec{Volumes: pvcVolumes},
	}
	autopilotCCPod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "autopilot-cc-pod", Namespace: "default"},
		Spec: apiv1.PodSpec{
			NodeSelector: map[string]string{gkelabels.ComputeClassLabel: "autopilot"},
			Volumes:      pvcVolumes,
		},
	}

	ctx := &ca_context.AutoscalingContext{
		CloudProvider: &mockSerenityCloudProvider{autopilotEnabled: false},
	}
	processedPods, err := processor.Process(t.Context(), ctx, []*apiv1.Pod{standardPod, autopilotCCPod})
	assert.NoError(t, err)
	assert.Len(t, processedPods, 2)

	// Plain Standard pod must be untouched.
	assert.Same(t, standardPod, processedPods[0])
	assert.Nil(t, processedPods[0].Spec.NodeSelector)

	// Autopilot ComputeClass pod must be copied and injected while keeping its existing selector.
	assert.NotSame(t, autopilotCCPod, processedPods[1])
	assert.Equal(t, map[string]string{
		gkelabels.ComputeClassLabel:                   "autopilot",
		gkelabels.SupportedDiskTypeKey("pd-balanced"): "true",
	}, processedPods[1].Spec.NodeSelector)
}
