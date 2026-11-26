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

package fake

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gcev1 "google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	gceinternal "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
)

func TestFetchNetwork(t *testing.T) {
	inputCustom := &gcev1.Network{
		Name:           "custom-vpc",
		SelfLinkWithId: "https://www.googleapis.com/compute/v1/projects/test-project/global/networks/999",
		Subnetworks:    []string{"subnet-a", "subnet-b"},
		RoutingConfig:  &gcev1.NetworkRoutingConfig{RoutingMode: "REGIONAL"},
		Params:         &gcev1.NetworkParams{ResourceManagerTags: map[string]string{"tagKeys/1": "tagValues/2"}},
		Peerings:       []*gcev1.NetworkPeering{{Name: "peer-1", State: "ACTIVE"}},
	}
	client := NewGceClient(t, nil).
		WithNetworks("test-project", &gcev1.Network{Name: "early-vpc"}).
		WithDefaultNetwork("").
		WithDefaultNetwork("test-project").
		WithNetworks("test-project", inputCustom)

	// Mutating the caller's input after registration must not mutate stored
	// state.
	inputCustom.Subnetworks[0] = "mutated-input-subnet"
	inputCustom.RoutingConfig.RoutingMode = "GLOBAL"
	inputCustom.Params.ResourceManagerTags["tagKeys/1"] = "mutated-input-tag"
	inputCustom.Peerings[0].State = "INACTIVE"

	defaultNet, err := client.FetchNetwork("test-project", "default")
	require.NoError(t, err)
	assert.Equal(t, "default", defaultNet.Name)
	assert.NotEmpty(t, defaultNet.SelfLink)
	assert.Equal(t, DefaultNetworkSelfLinkWithId("test-project"), defaultNet.SelfLinkWithId)

	earlyNet, err := client.FetchNetwork("test-project", "early-vpc")
	require.NoError(t, err)
	assert.NotEqual(t, defaultNet.Id, earlyNet.Id)

	// Mutating the returned struct must not mutate the stored network.
	defaultNet.Name = "mutated"
	defaultNetAgain, err := client.FetchNetwork("test-project", "default")
	require.NoError(t, err)
	assert.Equal(t, "default", defaultNetAgain.Name)

	customNet, err := client.FetchNetwork("test-project", "custom-vpc")
	require.NoError(t, err)
	assert.Equal(t, "https://www.googleapis.com/compute/v1/projects/test-project/global/networks/999", customNet.SelfLinkWithId)
	assert.Equal(t, []string{"subnet-a", "subnet-b"}, customNet.Subnetworks)
	assert.Equal(t, "REGIONAL", customNet.RoutingConfig.RoutingMode)
	assert.Equal(t, "tagValues/2", customNet.Params.ResourceManagerTags["tagKeys/1"])
	assert.Equal(t, "ACTIVE", customNet.Peerings[0].State)

	// Mutating nested slices, maps, or pointers on the returned struct must
	// not mutate stored state.
	customNet.Subnetworks[0] = "mutated-output-subnet"
	customNet.RoutingConfig.RoutingMode = "GLOBAL"
	customNet.Params.ResourceManagerTags["tagKeys/1"] = "mutated-output-tag"
	customNet.Peerings[0].State = "INACTIVE"

	customNetAgain, err := client.FetchNetwork("test-project", "custom-vpc")
	require.NoError(t, err)
	assert.Equal(t, []string{"subnet-a", "subnet-b"}, customNetAgain.Subnetworks)
	assert.Equal(t, "REGIONAL", customNetAgain.RoutingConfig.RoutingMode)
	assert.Equal(t, "tagValues/2", customNetAgain.Params.ResourceManagerTags["tagKeys/1"])
	assert.Equal(t, "ACTIVE", customNetAgain.Peerings[0].State)

	_, err = client.FetchNetwork("test-project", "nonexistent")
	var apiErr *googleapi.Error
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusNotFound, apiErr.Code)

	_, err = client.FetchNetwork("", "default")
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusBadRequest, apiErr.Code)
}

func TestCreateInstancesWithRecommendation(t *testing.T) {
	mig := newDefaultMig(2)
	client := newDefaultGceClient(t).
		WithTemplates(mig.template).
		WithMigs(mig.mig)

	names, err := client.CreateInstancesWithRecommendation(testMigRef(), testTemplate, mig.size, nil, "1/rec1//spec1")
	assert.NoError(t, err)
	assert.Len(t, names, 2)

	recs := client.GetRecordedRecommendations(testMigRef())
	assert.Equal(t, []string{"1/rec1//spec1"}, recs)
}

func TestZoneScopedCallsAreCountedAndFail(t *testing.T) {
	const zone, otherZone = "us-central1-a", "us-central1-b"
	ctx := context.Background()
	ref := gceinternal.GceRef{Project: "test-project", Zone: zone, Name: "test-mig"}
	zoneErr := errors.New("zone is down")

	tests := map[string]func(c *GceClient) error{
		"FetchAllMigs":                     func(c *GceClient) error { _, err := c.FetchAllMigs(zone); return err },
		"FetchMig":                         func(c *GceClient) error { _, err := c.FetchMig(ctx, ref); return err },
		"FetchAllInstances":                func(c *GceClient) error { _, err := c.FetchAllInstances(ctx, ref.Project, zone, ""); return err },
		"FetchMigTargetSize":               func(c *GceClient) error { _, err := c.FetchMigTargetSize(ctx, ref); return err },
		"FetchMigBasename":                 func(c *GceClient) error { _, err := c.FetchMigBasename(ctx, ref); return err },
		"FetchMigInstances":                func(c *GceClient) error { _, err := c.FetchMigInstances(ctx, ref); return err },
		"FetchMigTemplateName":             func(c *GceClient) error { _, err := c.FetchMigTemplateName(ctx, ref); return err },
		"FetchMigTemplate":                 func(c *GceClient) error { _, err := c.FetchMigTemplate(ctx, ref, "tmpl", false); return err },
		"FetchMigsWithName":                func(c *GceClient) error { _, err := c.FetchMigsWithName(ctx, zone, nil); return err },
		"FetchListManagedInstancesResults": func(c *GceClient) error { _, err := c.FetchListManagedInstancesResults(ctx, ref); return err },
		"FetchManagedInstances":            func(c *GceClient) error { _, err := c.FetchManagedInstances(ref, ""); return err },
		"FetchMachineType":                 func(c *GceClient) error { _, err := c.FetchMachineType(ctx, zone, "n1-standard-4"); return err },
		"FetchMachineTypes":                func(c *GceClient) error { _, err := c.FetchMachineTypes(zone); return err },
		"FetchAvailableDiskTypes":          func(c *GceClient) error { _, err := c.FetchAvailableDiskTypes(zone); return err },
		"FetchAcceleratorTypes":            func(c *GceClient) error { _, err := c.FetchAcceleratorTypes(zone); return err },
		"ResizeMig":                        func(c *GceClient) error { return c.ResizeMig(ctx, ref, 1) },
		"DeleteInstances":                  func(c *GceClient) error { return c.DeleteInstances(ctx, ref, nil) },
		"CreateInstances":                  func(c *GceClient) error { _, err := c.CreateInstances(ctx, ref, "tmpl", 1, nil); return err },
		"CreateInstancesWithRecommendation": func(c *GceClient) error {
			_, err := c.CreateInstancesWithRecommendation(ref, "tmpl", 1, nil, "rec")
			return err
		},
		"ResizeAtomically": func(c *GceClient) error { return c.ResizeAtomically(ref, "tmpl", nil) },
		"ResumeInstances":  func(c *GceClient) error { return c.ResumeInstances(ref, nil) },
		"SuspendInstances": func(c *GceClient) error { return c.SuspendInstances(ref, nil, false) },
		"WaitForOperation": func(c *GceClient) error { return c.WaitForOperation(ctx, "op", "insert", ref.Project, zone) },
		"InsertInstanceGroupManager": func(c *GceClient) error {
			return c.InsertInstanceGroupManager(ref.Project, zone, &gcev1.InstanceGroupManager{Name: ref.Name})
		},
		"DeleteInstanceGroupManager": func(c *GceClient) error { return c.DeleteInstanceGroupManager(zone, ref.Name) },
	}

	for name, call := range tests {
		t.Run(name, func(t *testing.T) {
			client := NewGceClient(t, nil)
			client.SetZoneError(zone, zoneErr)

			assert.ErrorIs(t, call(client), zoneErr)
			assert.Equal(t, 1, client.TotalCallsForZone(zone))
			assert.Equal(t, 0, client.TotalCallsForZone(otherZone))
		})
	}
}

func TestCreateInstancesCallsForZone(t *testing.T) {
	ctx := t.Context()
	mig := newDefaultMig(0)
	client := newDefaultGceClient(t).
		WithTemplates(mig.template).
		WithMigs(mig.mig)
	ref := testMigRef()

	created, err := client.CreateInstances(ctx, ref, testTemplate, 1, nil)
	if err != nil {
		t.Fatalf("CreateInstances(%v) failed: %v", ref, err)
	}
	if _, err := client.CreateInstancesWithRecommendation(ref, testTemplate, 1, created, "rec"); err != nil {
		t.Fatalf("CreateInstancesWithRecommendation(%v) failed: %v", ref, err)
	}
	if got := client.CreateInstancesCallsForZone(testZone); got != 2 {
		t.Errorf("CreateInstancesCallsForZone(%q) = %d, want 2", testZone, got)
	}
	client.ResetCallCounts()
	if got := client.CreateInstancesCallsForZone(testZone); got != 0 {
		t.Errorf("CreateInstancesCallsForZone(%q) after ResetCallCounts = %d, want 0", testZone, got)
	}
}

func TestZoneWriteErrorFailsWritesOnly(t *testing.T) {
	const otherZone = "us-central1-b"
	ctx := t.Context()
	mig := newDefaultMig(0)
	otherMig := newDefaultMig(0)
	otherMig.mig.Zone = otherZone
	client := newDefaultGceClient(t).
		WithTemplates(mig.template).
		WithMigs(mig.mig, otherMig.mig)
	ref := testMigRef()
	otherRef := gceinternal.GceRef{Project: testProject, Zone: otherZone, Name: testMig}
	if err := client.ResizeMig(ctx, ref, 1); err != nil {
		t.Fatalf("ResizeMig(%v, 1) failed: %v", ref, err)
	}

	client.SetZoneWriteError(testZone, nil)
	var urlErr *url.Error
	if err := client.ResizeMig(ctx, ref, 2); !errors.As(err, &urlErr) || !urlErr.Timeout() {
		t.Errorf("ResizeMig(%v, 2) with nil SetZoneWriteError got err %v, want timeout *url.Error", ref, err)
	}

	writeErr := errors.New("zonal write error")
	client.SetZoneWriteError(testZone, writeErr)

	if _, err := client.FetchAllMigs(testZone); err != nil {
		t.Errorf("FetchAllMigs(%q) got err %v, want nil while only writes fail", testZone, err)
	}
	if gotSize, err := client.FetchMigTargetSize(ctx, ref); err != nil || gotSize != 1 {
		t.Errorf("FetchMigTargetSize(%v) = (%d, %v), want (1, nil)", ref, gotSize, err)
	}

	writeCalls := []struct {
		desc string
		call func() error
	}{
		{
			desc: fmt.Sprintf("CreateInstances(%v, %q, 1, nil)", ref, testTemplate),
			call: func() error { _, err := client.CreateInstances(ctx, ref, testTemplate, 1, nil); return err },
		},
		{
			desc: fmt.Sprintf("CreateInstancesWithRecommendation(%v, %q, 1, nil, %q)", ref, testTemplate, "rec"),
			call: func() error {
				_, err := client.CreateInstancesWithRecommendation(ref, testTemplate, 1, nil, "rec")
				return err
			},
		},
		{
			desc: fmt.Sprintf("ResizeMig(%v, 2)", ref),
			call: func() error { return client.ResizeMig(ctx, ref, 2) },
		},
		{
			desc: fmt.Sprintf("DeleteInstances(%v, nil)", ref),
			call: func() error { return client.DeleteInstances(ctx, ref, nil) },
		},
		{
			desc: fmt.Sprintf("ResizeAtomically(%v, %q, nil)", ref, testTemplate),
			call: func() error { return client.ResizeAtomically(ref, testTemplate, nil) },
		},
		{
			desc: fmt.Sprintf("ResumeInstances(%v, nil)", ref),
			call: func() error { return client.ResumeInstances(ref, nil) },
		},
		{
			desc: fmt.Sprintf("SuspendInstances(%v, nil, false)", ref),
			call: func() error { return client.SuspendInstances(ref, nil, false) },
		},
		{
			desc: fmt.Sprintf("InsertInstanceGroupManager(%q, %q, %q)", testProject, testZone, "new-mig"),
			call: func() error {
				return client.InsertInstanceGroupManager(testProject, testZone, &gcev1.InstanceGroupManager{Name: "new-mig"})
			},
		},
		{
			desc: fmt.Sprintf("DeleteInstanceGroupManager(%q, %q)", testZone, testMig),
			call: func() error { return client.DeleteInstanceGroupManager(testZone, testMig) },
		},
	}
	for _, wc := range writeCalls {
		if err := wc.call(); !errors.Is(err, writeErr) {
			t.Errorf("%s got err %v, want %v", wc.desc, err, writeErr)
		}
	}
	if got := client.CreateInstancesCallsForZone(testZone); got != 2 {
		t.Errorf("CreateInstancesCallsForZone(%q) = %d, want 2", testZone, got)
	}
	if got := client.CreateInstancesCallsForZone(otherZone); got != 0 {
		t.Errorf("CreateInstancesCallsForZone(%q) before writing to it = %d, want 0", otherZone, got)
	}
	if _, err := client.CreateInstances(ctx, otherRef, testTemplate, 1, nil); err != nil {
		t.Errorf("CreateInstances(%v, %q, 1, nil) got err %v, want nil while only %q fails writes", otherRef, testTemplate, err, testZone)
	}
	if err := client.ResizeMig(ctx, otherRef, 2); err != nil {
		t.Errorf("ResizeMig(%v, 2) got err %v, want nil while only %q fails writes", otherRef, err, testZone)
	}
	if got := client.CreateInstancesCallsForZone(otherZone); got != 1 {
		t.Errorf("CreateInstancesCallsForZone(%q) = %d, want 1", otherZone, got)
	}
}
