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

package autoscaler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"
	ossconfig "sigs.k8s.io/cluster-autoscaler/pkg/config"
)

func TestOverrideInformer(t *testing.T) {
	testCases := []struct {
		name                  string
		resource              string
		verb                  string
		options               internalopts.AutoscalingOptions
		expectedLabelSelector string
		expectedFieldSelector string
	}{
		{
			name:     "pod list calls filter by label and field selectors",
			resource: "pods",
			verb:     "list",
			options: internalopts.AutoscalingOptions{
				InternalOptions: internalopts.InternalOptions{
					PodWatchLabelSelector: "ca-ignore!=true",
					PodWatchFieldSelector: "spec.schedulerName!=ignored1,spec.schedulerName!=ignored2",
				},
			},
			expectedLabelSelector: "ca-ignore!=true",
			expectedFieldSelector: "spec.schedulerName!=ignored1,spec.schedulerName!=ignored2",
		},
		{
			name:     "pod watch calls filter by label and field selectors",
			resource: "pods",
			verb:     "watch",
			options: internalopts.AutoscalingOptions{
				InternalOptions: internalopts.InternalOptions{
					PodWatchLabelSelector: "ca-ignore!=true",
					PodWatchFieldSelector: "spec.schedulerName!=ignored1,spec.schedulerName!=ignored2",
				},
			},
			expectedLabelSelector: "ca-ignore!=true",
			expectedFieldSelector: "spec.schedulerName!=ignored1,spec.schedulerName!=ignored2",
		},
		{
			name:     "node list calls filter by label and field selectors",
			resource: "nodes",
			verb:     "list",
			options: internalopts.AutoscalingOptions{
				InternalOptions: internalopts.InternalOptions{
					NodeWatchLabelSelector: "type!=unsupported",
					NodeWatchFieldSelector: "spec.unschedulable=false",
				},
			},
			expectedLabelSelector: "type!=unsupported",
			expectedFieldSelector: "spec.unschedulable=false",
		},
		{
			name:     "node watch calls filter by label and field selectors",
			resource: "nodes",
			verb:     "watch",
			options: internalopts.AutoscalingOptions{
				InternalOptions: internalopts.InternalOptions{
					NodeWatchLabelSelector: "type!=unsupported",
					NodeWatchFieldSelector: "spec.unschedulable=false",
				},
			},
			expectedLabelSelector: "type!=unsupported",
			expectedFieldSelector: "spec.unschedulable=false",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := fake.NewSimpleClientset()
			if tc.verb == "list" {
				fakeClient.PrependWatchReactor(tc.resource, func(action k8stesting.Action) (handled bool, ret watch.Interface, err error) {
					return true, nil, errors.New("forcing watchlist fallback to list")
				})
			}

			factory := NewSharedInformerFactory(tc.options, fakeClient, 0)
			factory.StartWithContext(t.Context())

			assert.Eventually(t, func() bool {
				for _, action := range fakeClient.Actions() {
					if action.GetResource().Resource == tc.resource && action.GetVerb() == tc.verb {
						var labelSelector, fieldSelector string

						switch tc.verb {
						case "list":
							if listAction, ok := action.(k8stesting.ListAction); ok {
								restrictions := listAction.GetListRestrictions()
								labelSelector = restrictions.Labels.String()
								fieldSelector = restrictions.Fields.String()
							}
						case "watch":
							if watchAction, ok := action.(k8stesting.WatchAction); ok {
								restrictions := watchAction.GetWatchRestrictions()
								labelSelector = restrictions.Labels.String()
								fieldSelector = restrictions.Fields.String()
							}
						}

						t.Logf("found action %q on resource %q with label selector %q and field selector %q",
							action.GetVerb(), action.GetResource().Resource, labelSelector, fieldSelector)
						if labelSelector == tc.expectedLabelSelector && fieldSelector == tc.expectedFieldSelector {
							return true
						}
					}
				}
				return false
			}, 2*time.Second, 100*time.Millisecond, "did not find action with expected selectors")
		})
	}
}

func TestCreateResourceManagerTagClient(t *testing.T) {
	tokenSource := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test-token"})

	assert.Nil(t, CreateResourceManagerTagClient(t.Context(), internalopts.AutoscalingOptions{}, tokenSource, ""))

	withCloudCfg := internalopts.AutoscalingOptions{
		AutoscalingOptions: ossconfig.AutoscalingOptions{
			CloudConfig: "/etc/gce.conf",
		},
	}
	assert.Nil(t, CreateResourceManagerTagClient(t.Context(), withCloudCfg, nil, ""))

	ctx, cancel := context.WithCancel(t.Context())
	client := CreateResourceManagerTagClient(ctx, withCloudCfg, tokenSource, "")
	require.NotNil(t, client)
	cancel()
}

func TestResourceManagerEndpoint(t *testing.T) {
	testCases := []struct {
		name           string
		gkeAPIEndpoint string
		wantEndpoint   string
	}{
		{
			name:         "empty flag - returns default cloudresourcemanager endpoint",
			wantEndpoint: "cloudresourcemanager.googleapis.com:443",
		},
		{
			name:           "default universe endpoint - returns default cloudresourcemanager endpoint",
			gkeAPIEndpoint: "https://container.googleapis.com",
			wantEndpoint:   "cloudresourcemanager.googleapis.com:443",
		},
		{
			name:           "default universe subdomain endpoint - collapses to googleapis.com",
			gkeAPIEndpoint: "https://custom-container.sub.googleapis.com/",
			wantEndpoint:   "cloudresourcemanager.googleapis.com:443",
		},
		{
			name:           "non-default universe endpoint - returns universe endpoint",
			gkeAPIEndpoint: "https://container.example.test",
			wantEndpoint:   "cloudresourcemanager.example.test:443",
		},
		{
			name:           "non-default universe endpoint with port and path - returns universe endpoint",
			gkeAPIEndpoint: "https://container.sub.example.test:443/",
			wantEndpoint:   "cloudresourcemanager.sub.example.test:443",
		},
		{
			name:           "host ending in evilgoogleapis.com - does not collapse to googleapis.com",
			gkeAPIEndpoint: "https://container.evilgoogleapis.com/",
			wantEndpoint:   "cloudresourcemanager.evilgoogleapis.com:443",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resourceManagerEndpoint(tc.gkeAPIEndpoint)
			assert.NoError(t, err)
			assert.Equal(t, tc.wantEndpoint, got)
		})
	}
}

func TestResourceManagerEndpoint_Errors(t *testing.T) {
	testCases := []struct {
		name           string
		gkeAPIEndpoint string
	}{
		{
			name:           "malformed URL",
			gkeAPIEndpoint: "https://container.example.test:badport/",
		},
		{
			name:           "bare host without scheme",
			gkeAPIEndpoint: "container.example.test",
		},
		{
			name:           "non-https scheme",
			gkeAPIEndpoint: "http://container.example.test/",
		},
		{
			name:           "missing host",
			gkeAPIEndpoint: "https://:443/",
		},
		{
			name:           "IP literal",
			gkeAPIEndpoint: "https://10.0.0.1/",
		},
		{
			name:           "bare googleapis.com",
			gkeAPIEndpoint: "https://googleapis.com/",
		},
		{
			name:           "unexpected host prefix",
			gkeAPIEndpoint: "https://other.example.test/",
		},
		{
			name:           "empty universe after container prefix",
			gkeAPIEndpoint: "https://container.",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resourceManagerEndpoint(tc.gkeAPIEndpoint)
			assert.Error(t, err)
			assert.Empty(t, got)
		})
	}
}

func TestNewResourceManagerTagClient(t *testing.T) {
	tokenSource := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test-token"})
	opts := internalopts.AutoscalingOptions{
		AutoscalingOptions: ossconfig.AutoscalingOptions{
			CloudConfig: "/etc/gce.conf",
		},
	}

	testCases := []struct {
		name           string
		gkeAPIEndpoint string
		wantEndpoint   string
	}{
		{
			name:         "empty gke-api-endpoint - dials default endpoint",
			wantEndpoint: "cloudresourcemanager.googleapis.com:443",
		},
		{
			name:           "default universe gke-api-endpoint - dials default endpoint",
			gkeAPIEndpoint: "https://container.googleapis.com",
			wantEndpoint:   "cloudresourcemanager.googleapis.com:443",
		},
		{
			name:           "non-default universe gke-api-endpoint - dials universe endpoint",
			gkeAPIEndpoint: "https://container.example.test",
			wantEndpoint:   "cloudresourcemanager.example.test:443",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var dialedEndpoint string
			recordingFactory := func(target string, dialOpts ...grpc.DialOption) (*grpc.ClientConn, error) {
				dialedEndpoint = target
				return grpc.NewClient(target, dialOpts...)
			}

			client := newResourceManagerTagClient(t.Context(), opts, tokenSource, tc.gkeAPIEndpoint, recordingFactory)
			require.NotNil(t, client)
			assert.Equal(t, tc.wantEndpoint, dialedEndpoint)
		})
	}

	t.Run("invalid gke-api-endpoint - returns nil without dialing", func(t *testing.T) {
		called := false
		recordingFactory := func(target string, dialOpts ...grpc.DialOption) (*grpc.ClientConn, error) {
			called = true
			return grpc.NewClient(target, dialOpts...)
		}

		client := newResourceManagerTagClient(t.Context(), opts, tokenSource, "http://127.0.0.1:8080", recordingFactory)
		assert.Nil(t, client)
		assert.False(t, called)
	})

	t.Run("gRPC client factory error - returns nil", func(t *testing.T) {
		failingFactory := func(target string, dialOpts ...grpc.DialOption) (*grpc.ClientConn, error) {
			return nil, errors.New("dial boom")
		}

		client := newResourceManagerTagClient(t.Context(), opts, tokenSource, "https://container.example.test", failingFactory)
		assert.Nil(t, client)
	})
}

func newPV(name, sc string, phase apiv1.PersistentVolumePhase, mutate func(*apiv1.PersistentVolume)) *apiv1.PersistentVolume {
	pv := &apiv1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       apiv1.PersistentVolumeSpec{StorageClassName: sc},
		Status:     apiv1.PersistentVolumeStatus{Phase: phase},
	}
	if mutate != nil {
		mutate(pv)
	}
	return pv
}

func mustListNames(t *testing.T, pvCache volumebinding.PVAssumeCache, sc string) []string {
	t.Helper()
	got, err := pvCache.ListPVs(sc)
	require.NoError(t, err)
	names := make([]string, 0, len(got))
	for _, pv := range got {
		names = append(names, pv.Name)
	}
	return names
}

func TestFilteredPVStorageClassIndex_Enabled(t *testing.T) {
	now := metav1.Now()
	pvs := []*apiv1.PersistentVolume{
		newPV("pv-available", "standard-rwo", apiv1.VolumeAvailable, nil),
		newPV("pv-prebound", "standard-rwo", apiv1.VolumeAvailable, func(pv *apiv1.PersistentVolume) {
			pv.Spec.ClaimRef = &apiv1.ObjectReference{Namespace: "default", Name: "pvc-1"}
		}),
		newPV("pv-pending", "standard-rwo", apiv1.VolumePending, nil),
		newPV("pv-unset-phase", "standard-rwo", "", nil),
		newPV("pv-beta-sc", "", apiv1.VolumeAvailable, func(pv *apiv1.PersistentVolume) {
			pv.Annotations = map[string]string{apiv1.BetaStorageClassAnnotation: "standard-rwo"}
		}),
		newPV("pv-empty-sc", "", apiv1.VolumeAvailable, nil),
		newPV("pv-bound", "standard-rwo", apiv1.VolumeBound, nil),
		newPV("pv-released", "standard-rwo", apiv1.VolumeReleased, nil),
		newPV("pv-failed", "standard-rwo", apiv1.VolumeFailed, nil),
		newPV("pv-deleting", "standard-rwo", apiv1.VolumeAvailable, func(pv *apiv1.PersistentVolume) {
			pv.DeletionTimestamp = &now
		}),
	}

	opts := internalopts.AutoscalingOptions{
		InternalOptions: internalopts.InternalOptions{FilterPVStorageClassIndex: true},
	}
	factory := NewSharedInformerFactory(opts, fake.NewSimpleClientset(), 0)
	pvInformer := factory.Core().V1().PersistentVolumes()

	// NewPVAssumeCache must reuse the pre-registered index without error.
	pvCache, err := volumebinding.NewPVAssumeCache(klog.Background(), pvInformer.Informer())
	require.NoError(t, err)
	for _, pv := range pvs {
		require.NoError(t, pvInformer.Informer().GetIndexer().Add(pv))
	}

	assert.ElementsMatch(t, []string{"pv-available", "pv-prebound", "pv-pending", "pv-unset-phase", "pv-beta-sc"}, mustListNames(t, pvCache, "standard-rwo"))
	assert.ElementsMatch(t, []string{"pv-empty-sc"}, mustListNames(t, pvCache, ""))

	// Primary store lookups still return all PVs, including excluded ones.
	for _, pv := range pvs {
		_, err := pvInformer.Lister().Get(pv.Name)
		assert.NoError(t, err, "expected primary lister to retain %s", pv.Name)
	}

	// Transitioning Available -> Bound removes the PV; Released -> Available adds it back.
	boundCopy := newPV("pv-available", "standard-rwo", apiv1.VolumeBound, nil)
	require.NoError(t, pvInformer.Informer().GetIndexer().Update(boundCopy))
	recycledCopy := newPV("pv-released", "standard-rwo", apiv1.VolumeAvailable, nil)
	require.NoError(t, pvInformer.Informer().GetIndexer().Update(recycledCopy))

	assert.ElementsMatch(t, []string{"pv-released", "pv-prebound", "pv-pending", "pv-unset-phase", "pv-beta-sc"}, mustListNames(t, pvCache, "standard-rwo"))
}

func TestFilteredPVStorageClassIndex_Disabled(t *testing.T) {
	factory := NewSharedInformerFactory(internalopts.AutoscalingOptions{}, fake.NewSimpleClientset(), 0)
	pvInformer := factory.Core().V1().PersistentVolumes()

	pvCache, err := volumebinding.NewPVAssumeCache(klog.Background(), pvInformer.Informer())
	require.NoError(t, err)
	require.NoError(t, pvInformer.Informer().GetIndexer().Add(newPV("pv-bound", "standard-rwo", apiv1.VolumeBound, nil)))

	assert.ElementsMatch(t, []string{"pv-bound"}, mustListNames(t, pvCache, "standard-rwo"))
}
