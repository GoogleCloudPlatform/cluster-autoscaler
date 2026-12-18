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

package gke

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	computebeta "google.golang.org/api/compute/v0.beta"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
)

const (
	mtTestZone           = "us-central1-a"
	mtTestOtherZone      = "us-central1-b"
	mtTestHealthyProject = "cluster-project"
	mtTestTenantProject  = "tenant-project"
	mtTestHealthyMigName = "healthy-mig"
	mtTestTenantMigName  = "tenant-mig"
)

var (
	mtTestHealthyRef     = gce.GceRef{Project: mtTestHealthyProject, Zone: mtTestZone, Name: mtTestHealthyMigName}
	mtTestOtherZoneRef   = gce.GceRef{Project: mtTestHealthyProject, Zone: mtTestOtherZone, Name: "other-mig"}
	mtTestTenantRef      = gce.GceRef{Project: mtTestTenantProject, Zone: mtTestZone, Name: mtTestTenantMigName}
	mtTestTenantInstance = gce.GceRef{Project: mtTestTenantProject, Zone: mtTestZone, Name: "tenant-mig-node-1"}
)

type rewriteHostTransport struct {
	target *url.URL
	base   http.RoundTripper
}

func (r *rewriteHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.URL.Scheme = r.target.Scheme
	cloned.URL.Host = r.target.Host
	return r.base.RoundTrip(cloned)
}

type mtFakeGCEServer struct {
	healthyGetCalls atomic.Int32
	tenantListCalls atomic.Int32
	tenantGetCalls  atomic.Int32
	healthyListCode atomic.Int32
	healthyReason   string
	tenantListCode  atomic.Int32
	tenantGetCode   atomic.Int32
	tenantReason    string
}

func makeMTTestIGM(ref gce.GceRef, size int64) *compute.InstanceGroupManager {
	return &compute.InstanceGroupManager{
		Name:             ref.Name,
		BaseInstanceName: ref.Name,
		TargetSize:       size,
		SelfLink:         fmt.Sprintf("https://www.googleapis.com/compute/v1/projects/%s/zones/%s/instanceGroupManagers/%s", ref.Project, ref.Zone, ref.Name),
		InstanceTemplate: fmt.Sprintf("https://www.googleapis.com/compute/v1/projects/%s/global/instanceTemplates/%s-tpl", ref.Project, ref.Name),
		Status:           &compute.InstanceGroupManagerStatus{IsStable: true},
	}
}

func writeMTTestJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func writeMTTestError(w http.ResponseWriter, code int, reason string) {
	writeMTTestJSON(w, code, map[string]any{"error": map[string]any{
		"code": code, "message": fmt.Sprintf("HTTP %d", code),
		"errors": []map[string]string{{"reason": reason, "message": reason}},
	}})
}

func setupMTMigInfoProvider(t *testing.T, fakeServer *mtFakeGCEServer, maxErrs int) (gce.MigInfoProvider, *GkeCache, *gkeMigLister) {
	t.Helper()
	provider, gkeCache, migLister, _ := setupMTMigInfoProviderWithClient(t, fakeServer, maxErrs, true)
	return provider, gkeCache, migLister
}

func setupMTMigInfoProviderWithClient(t *testing.T, fakeServer *mtFakeGCEServer, maxErrs int, addTenant bool) (gce.MigInfoProvider, *GkeCache, *gkeMigLister, gceclient.MultitenancyGCEClient) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch p := r.URL.Path; {
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers", mtTestHealthyProject, mtTestZone)):
			if c := int(fakeServer.healthyListCode.Load()); c != 0 {
				writeMTTestError(w, c, fakeServer.healthyReason)
				return
			}
			writeMTTestJSON(w, http.StatusOK, &compute.InstanceGroupManagerList{Items: []*compute.InstanceGroupManager{makeMTTestIGM(mtTestHealthyRef, 3)}})
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers", mtTestHealthyProject, mtTestOtherZone)):
			writeMTTestJSON(w, http.StatusOK, &compute.InstanceGroupManagerList{Items: []*compute.InstanceGroupManager{makeMTTestIGM(mtTestOtherZoneRef, 1)}})
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers", mtTestTenantProject, mtTestOtherZone)):
			writeMTTestJSON(w, http.StatusOK, &compute.InstanceGroupManagerList{})
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers/%s", mtTestHealthyProject, mtTestZone, mtTestHealthyMigName)):
			fakeServer.healthyGetCalls.Add(1)
			writeMTTestJSON(w, http.StatusOK, makeMTTestIGM(mtTestHealthyRef, 3))
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers", mtTestTenantProject, mtTestZone)):
			fakeServer.tenantListCalls.Add(1)
			if c := int(fakeServer.tenantListCode.Load()); c != 0 {
				writeMTTestError(w, c, fakeServer.tenantReason)
				return
			}
			writeMTTestJSON(w, http.StatusOK, &compute.InstanceGroupManagerList{Items: []*compute.InstanceGroupManager{makeMTTestIGM(mtTestTenantRef, 5)}})
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers/%s", mtTestTenantProject, mtTestZone, mtTestTenantMigName)):
			fakeServer.tenantGetCalls.Add(1)
			if c := int(fakeServer.tenantGetCode.Load()); c != 0 {
				writeMTTestError(w, c, fakeServer.tenantReason)
				return
			}
			writeMTTestJSON(w, http.StatusOK, makeMTTestIGM(mtTestTenantRef, 5))
		case strings.HasSuffix(p, fmt.Sprintf("/projects/%s/zones/%s/instanceGroupManagers/%s/listManagedInstances", mtTestTenantProject, mtTestZone, mtTestTenantMigName)):
			if c := int(fakeServer.tenantGetCode.Load()); c != 0 {
				writeMTTestError(w, c, fakeServer.tenantReason)
				return
			}
			writeMTTestJSON(w, http.StatusOK, &computebeta.InstanceGroupManagersListManagedInstancesResponse{
				ManagedInstances: []*computebeta.ManagedInstance{{
					Name:           mtTestTenantInstance.Name,
					Instance:       fmt.Sprintf("https://www.googleapis.com/compute/v1/projects/%s/zones/%s/instances/%s", mtTestTenantInstance.Project, mtTestTenantInstance.Zone, mtTestTenantInstance.Name),
					InstanceStatus: "RUNNING",
				}},
			})
		default:
			t.Errorf("unexpected request path: %s", p)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	targetURL, err := url.Parse(srv.URL)
	require.NoError(t, err)
	httpClient := &http.Client{Transport: &rewriteHostTransport{target: targetURL, base: srv.Client().Transport}}

	gceCache := gce.NewGceCache()
	gkeCache := NewGkeCache(gceCache, nodetemplate.NewCache(100))
	gkeCache.RegisterMig(&GkeMig{gceRef: mtTestHealthyRef})
	gkeCache.RegisterMig(&GkeMig{gceRef: mtTestTenantRef})
	migLister := NewGkeMigLister(gkeCache, 15*time.Minute, 24*time.Hour, maxErrs)

	mtClient, err := gceclient.NewMultitenancyGCEClient(
		httpClient, gkeCache, mtTestHealthyProject, 12345, "test-cluster", "test-agent",
		time.Minute, time.Second, experiments.NewMockManager(), false,
	)
	require.NoError(t, err)
	if addTenant {
		require.NoError(t, mtClient.AddProviderConfig(&multitenancy.ProviderConfig{Name: "tenant-pc", ProjectID: mtTestTenantProject}))
	}

	provider := gce.NewCachingMigInfoProvider(gceCache, migLister, mtClient, mtTestHealthyProject, 1, 0, false, true)
	return provider, gkeCache, migLister, mtClient
}

func TestCachingMigInfoProviderMTTransientListErrorRecoversViaFetchMig(t *testing.T) {
	fakeServer := &mtFakeGCEServer{tenantReason: "backendError"}
	fakeServer.tenantListCode.Store(http.StatusServiceUnavailable)
	provider, gkeCache, migLister := setupMTMigInfoProvider(t, fakeServer, 3)

	gotHealthySize, err := provider.GetMigTargetSize(t.Context(), mtTestHealthyRef)
	require.NoError(t, err)
	assert.Equal(t, int64(3), gotHealthySize)
	assert.Equal(t, int32(0), fakeServer.healthyGetCalls.Load(), "healthy MIG should be populated by FetchAllMigs")
	assert.Equal(t, int32(1), fakeServer.tenantListCalls.Load())
	assert.Len(t, migLister.GetMigs(), 2)
	assert.False(t, gkeCache.IsMigBlocked(mtTestHealthyRef))
	assert.False(t, gkeCache.IsMigBlocked(mtTestTenantRef))

	gotTenantSize, err := provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
	require.NoError(t, err)
	assert.Equal(t, int64(5), gotTenantSize)
	assert.Equal(t, int32(1), fakeServer.tenantGetCalls.Load())

	gotMig, err := provider.GetMigForInstance(t.Context(), mtTestTenantInstance)
	require.NoError(t, err)
	require.NotNil(t, gotMig)
	assert.Equal(t, mtTestTenantRef, gotMig.GceRef())
}

func TestCachingMigInfoProviderMTTransientProjectErrorIsolatesHealthyProject(t *testing.T) {
	tests := []struct {
		name              string
		statusCode        int
		reason            string
		wantTenantBlocked bool
	}{
		{name: "transient_403_quota_exceeded_on_one_project", statusCode: http.StatusForbidden, reason: "quotaExceeded", wantTenantBlocked: false},
		{name: "rate_limit_403_on_one_project", statusCode: http.StatusForbidden, reason: "rateLimitExceeded", wantTenantBlocked: false},
		{name: "permanent_403_forbidden_on_one_project", statusCode: http.StatusForbidden, reason: "forbidden", wantTenantBlocked: true},
		{name: "transient_503_on_one_project", statusCode: http.StatusServiceUnavailable, reason: "backendError", wantTenantBlocked: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeServer := &mtFakeGCEServer{tenantReason: tc.reason}
			fakeServer.tenantListCode.Store(int32(tc.statusCode))
			fakeServer.tenantGetCode.Store(int32(tc.statusCode))

			const maxErrs = 2
			provider, gkeCache, migLister := setupMTMigInfoProvider(t, fakeServer, maxErrs)
			for range maxErrs {
				gkeCache.InvalidateAllMigTargetSizes(t.Context())
				gkeCache.InvalidateMigListingErrors()

				gotHealthySize, err := provider.GetMigTargetSize(t.Context(), mtTestHealthyRef)
				require.NoError(t, err)
				assert.Equal(t, int64(3), gotHealthySize)

				_, err = provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
				require.Error(t, err)
				var gErr *googleapi.Error
				require.True(t, errors.As(err, &gErr))
				assert.Equal(t, tc.statusCode, gErr.Code)
			}

			assert.Equal(t, int32(0), fakeServer.healthyGetCalls.Load(), "healthy MIG should never fall back to per-MIG FetchMig")
			assert.False(t, gkeCache.IsMigBlocked(mtTestHealthyRef))
			assert.Equal(t, tc.wantTenantBlocked, gkeCache.IsMigBlocked(mtTestTenantRef))

			fakeServer.tenantListCode.Store(0)
			fakeServer.tenantGetCode.Store(0)
			if gkeCache.IsMigBlocked(mtTestTenantRef) {
				gkeCache.InvalidateBlockedIrretrievableMigs()
			}
			gkeCache.InvalidateAllMigTargetSizes(t.Context())
			gkeCache.InvalidateAllMigBasenames()
			gkeCache.InvalidateAllMigInstances(t.Context())
			gkeCache.InvalidateMigListingErrors()

			assert.Len(t, migLister.GetMigs(), 2)
			gotTenantSize, err := provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
			require.NoError(t, err)
			assert.Equal(t, int64(5), gotTenantSize)

			gotMig, err := provider.GetMigForInstance(t.Context(), mtTestTenantInstance)
			require.NoError(t, err)
			require.NotNil(t, gotMig)
			assert.Equal(t, mtTestTenantRef, gotMig.GceRef())
		})
	}
}

func TestCachingMigInfoProviderMTAllProjectsFailIsolatesPerMig(t *testing.T) {
	fakeServer := &mtFakeGCEServer{healthyReason: "backendError", tenantReason: "notFound"}
	fakeServer.healthyListCode.Store(http.StatusServiceUnavailable)
	fakeServer.tenantListCode.Store(http.StatusNotFound)
	fakeServer.tenantGetCode.Store(http.StatusNotFound)

	// Register a second healthy zone so fillMigInfoCache runs its zone-wide
	// HandleMigIssue loop instead of returning early on all-zones failure.
	provider, gkeCache, _ := setupMTMigInfoProvider(t, fakeServer, 1)
	gkeCache.RegisterMig(&GkeMig{gceRef: mtTestOtherZoneRef})

	// Healthy project's per-MIG FetchMig succeeds; the zone-wide mixed
	// 404+503 FetchAllMigs error must not block mtTestHealthyRef.
	gotHealthySize, err := provider.GetMigTargetSize(t.Context(), mtTestHealthyRef)
	require.NoError(t, err)
	assert.Equal(t, int64(3), gotHealthySize)
	assert.False(t, gkeCache.IsMigBlocked(mtTestHealthyRef))

	_, err = provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
	require.Error(t, err)
	tenantBlocked, tenantReason := gkeCache.BlockReason(mtTestTenantRef)
	assert.True(t, tenantBlocked)
	assert.Equal(t, IrretrievableMigReasonNotFound, tenantReason)
}

func TestCachingMigInfoProviderMTStartupMissingClientUnblockedOnAddProviderConfig(t *testing.T) {
	fakeServer := &mtFakeGCEServer{}
	// Register tenant MIG before its ProviderConfig informer Add event arrives.
	provider, gkeCache, migLister, mtClient := setupMTMigInfoProviderWithClient(t, fakeServer, 3, false)

	_, err := provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
	require.ErrorIs(t, err, gceclient.ErrMissingClient)
	_, err = provider.GetMigBasename(t.Context(), mtTestTenantRef)
	require.ErrorIs(t, err, gceclient.ErrMissingClient)
	_, err = provider.GetMigInstances(t.Context(), mtTestTenantRef)
	require.ErrorIs(t, err, gceclient.ErrMissingClient)
	assert.True(t, gkeCache.IsMigBlocked(mtTestTenantRef))

	// Once ProviderConfig arrives, AddProviderConfig clears startup marks/blocks immediately.
	require.NoError(t, mtClient.AddProviderConfig(&multitenancy.ProviderConfig{Name: "tenant-pc", ProjectID: mtTestTenantProject}))
	assert.False(t, gkeCache.IsMigBlocked(mtTestTenantRef))
	assert.Len(t, migLister.GetMigs(), 2)

	gkeCache.InvalidateAllMigTargetSizes(t.Context())
	gotTenantSize, err := provider.GetMigTargetSize(t.Context(), mtTestTenantRef)
	require.NoError(t, err)
	assert.Equal(t, int64(5), gotTenantSize)
}
