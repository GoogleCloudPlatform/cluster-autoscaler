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

package gkeclient_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	gke_api_beta "google.golang.org/api/container/v1beta1"
	caerrors "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	gkeclientfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

func TestCreateNodePoolOperationWaitTimeout(t *testing.T) {
	anpSpec := &gkeclient.NodePoolSpec{
		MachineType:         "n2d-standard-4",
		SelfServiceMetadata: map[string]string{labels.AcceleratorNetworkProfileLabel: "auto"},
	}
	defaultSpec := &gkeclient.NodePoolSpec{MachineType: "n2d-standard-4"}

	for _, tc := range []struct {
		name              string
		spec              *gkeclient.NodePoolSpec
		flags             map[string]string
		opCompletionDelay time.Duration
		wantWaitTime      time.Duration
	}{
		{
			name:              "non-ANP pool times out at default 2m and ignores flag",
			spec:              defaultSpec,
			flags:             map[string]string{experiments.ANPCreateOperationWaitTimeoutSecondsFlag: "900"},
			opCompletionDelay: time.Hour,
			wantWaitTime:      2 * time.Minute,
		},
		{
			name:              "ANP pool times out at 10m",
			spec:              anpSpec,
			opCompletionDelay: time.Hour,
			wantWaitTime:      10 * time.Minute,
		},
		{
			name:              "ANP pool uses Giraffe override",
			spec:              anpSpec,
			flags:             map[string]string{experiments.ANPCreateOperationWaitTimeoutSecondsFlag: "900"},
			opCompletionDelay: time.Hour,
			wantWaitTime:      15 * time.Minute,
		},
		{
			name:              "ANP pool override below default floors at 2m",
			spec:              anpSpec,
			flags:             map[string]string{experiments.ANPCreateOperationWaitTimeoutSecondsFlag: "0"},
			opCompletionDelay: time.Hour,
			wantWaitTime:      2 * time.Minute,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newTestCreateOpClient(t, tc.opCompletionDelay, tc.flags)

				start := time.Now()
				err := client.CreateNodePool("anp-pool", tc.spec)
				gotWaitTime := time.Since(start)

				var ae caerrors.AutoscalerError
				if !errors.As(err, &ae) || ae.Type() != gkeclient.GkeOperationTimeoutError {
					t.Errorf("CreateNodePool(%q, %+v) with flags %v, opCompletionDelay %v = %v, want error type %q", "anp-pool", tc.spec, tc.flags, tc.opCompletionDelay, err, gkeclient.GkeOperationTimeoutError)
				}
				if gotWaitTime != tc.wantWaitTime {
					t.Errorf("CreateNodePool(%q, %+v) with flags %v, opCompletionDelay %v waited %v, want %v", "anp-pool", tc.spec, tc.flags, tc.opCompletionDelay, gotWaitTime, tc.wantWaitTime)
				}
			})
		})
	}
}

func TestCreateNodePoolANPSucceedsAfterDefaultTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const opCompletionDelay = 5 * time.Minute
		client := newTestCreateOpClient(t, opCompletionDelay, nil)

		spec := &gkeclient.NodePoolSpec{
			MachineType:         "n2d-standard-4",
			SelfServiceMetadata: map[string]string{labels.AcceleratorNetworkProfileLabel: "auto"},
		}
		if err := client.CreateNodePool("anp-pool", spec); err != nil {
			t.Errorf("CreateNodePool(%q, %+v) with opCompletionDelay %v = %v, want nil", "anp-pool", spec, opCompletionDelay, err)
		}
	})
}

func newTestCreateOpClient(t *testing.T, opCompletionDelay time.Duration, flags map[string]string) gkeclient.AutoscalingGkeClient {
	t.Helper()
	apiClient, err := gkeclientfake.NewClient(nil, nil).
		WithProject("project1").
		WithLocation("us-central1-b").
		WithCluster(&gke_api_beta.Cluster{Name: "cluster-1"})
	if err != nil {
		t.Fatalf("gkeclientfake.WithCluster() unexpected error: %v", err)
	}
	apiClient.SetOperationCompletionDelay(opCompletionDelay)
	expMgr := experiments.NewMockManagerWithOptions(version.Version{}, nil, flags)
	client, err := gkeclient.NewAutoscalingGkeClientV1beta1(apiClient, nil, "project1", "us-central1-b", "cluster-1", machinetypes.NewMachineConfigProvider(nil), 1000, expMgr, selfservice.NewRegistry(expMgr))
	if err != nil {
		t.Fatalf("NewAutoscalingGkeClientV1beta1() unexpected error: %v", err)
	}
	return client
}
