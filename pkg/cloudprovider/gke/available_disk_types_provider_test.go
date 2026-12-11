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
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/api/googleapi"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
)

type stubDiskTypesGceClient struct {
	gce.AutoscalingGceClient
	results map[string][]string
	errs    map[string]error
	calls   map[string]int
}

func (s *stubDiskTypesGceClient) FetchAvailableDiskTypes(zone string) ([]string, error) {
	s.calls[zone]++
	if err := s.errs[zone]; err != nil {
		return nil, err
	}
	return s.results[zone], nil
}

func TestCachingAvailableDiskTypesProviderForbiddenBackoffAndPerZoneInvalidation(t *testing.T) {
	forbiddenErr := &googleapi.Error{
		Code:    http.StatusForbidden,
		Message: "Location policy violated",
		Errors:  []googleapi.ErrorItem{{Reason: "forbidden"}},
	}

	synctest.Test(t, func(t *testing.T) {
		cache := NewGkeCache(&MockGceCache{}, nodetemplate.NewCache(100))
		client := &stubDiskTypesGceClient{
			results: map[string][]string{
				"us-central1-a": {"pd-balanced"},
				"us-central1-b": {"pd-balanced", "pd-ssd"},
			},
			errs:  map[string]error{},
			calls: map[string]int{},
		}
		provider := NewCachingAvailableDiskTypesProvider(cache, client)

		// Populate both zones while healthy.
		diskTypes, err := provider.GetAvailableDiskTypes("us-central1-a")
		assert.NoError(t, err)
		assert.Equal(t, []string{"pd-balanced"}, diskTypes)
		assert.Equal(t, 1, client.calls["us-central1-a"])

		diskTypes, err = provider.GetAvailableDiskTypes("us-central1-b")
		assert.NoError(t, err)
		assert.Equal(t, []string{"pd-balanced", "pd-ssd"}, diskTypes)
		assert.Equal(t, 1, client.calls["us-central1-b"])

		// Advance past cache refresh interval and refresh zoneB first so zoneB is fresh
		// while zoneA is expired, then inject 403 on zoneA.
		time.Sleep(2 * baseCacheRefreshInterval)
		diskTypes, err = provider.GetAvailableDiskTypes("us-central1-b")
		assert.NoError(t, err)
		assert.Equal(t, []string{"pd-balanced", "pd-ssd"}, diskTypes)
		assert.Equal(t, 2, client.calls["us-central1-b"])

		client.errs["us-central1-a"] = forbiddenErr
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 2, client.calls["us-central1-a"], "expired zoneA should be evicted and refetched")

		// Healthy zoneB must still be served from cache without being evicted by zoneA's invalidation.
		diskTypes, err = provider.GetAvailableDiskTypes("us-central1-b")
		assert.NoError(t, err)
		assert.Equal(t, []string{"pd-balanced", "pd-ssd"}, diskTypes)
		assert.Equal(t, 2, client.calls["us-central1-b"])

		// Within the 15m initial backoff window, repeated calls return cached error with zero GCE calls.
		time.Sleep(initialForbiddenZoneBackoff - time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 2, client.calls["us-central1-a"])

		// Past 15m backoff -> retries once and doubles backoff to 30m cap.
		time.Sleep(2 * time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 3, client.calls["us-central1-a"])

		// Within the 30m doubled backoff window -> zero GCE calls.
		time.Sleep(maxForbiddenZoneBackoff - time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 3, client.calls["us-central1-a"])

		// Past 30m -> retries once and stays capped at 30m.
		time.Sleep(2 * time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 4, client.calls["us-central1-a"])

		time.Sleep(maxForbiddenZoneBackoff - time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 4, client.calls["us-central1-a"])

		// Recover zoneA after 30m backoff -> clears backoff and caches disk types.
		delete(client.errs, "us-central1-a")
		time.Sleep(2 * time.Minute)
		diskTypes, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.NoError(t, err)
		assert.Equal(t, []string{"pd-balanced"}, diskTypes)
		assert.Equal(t, 5, client.calls["us-central1-a"])

		// Verify recovery reset backoff to initialForbiddenZoneBackoff (15m) rather than staying at 30m.
		time.Sleep(2 * baseCacheRefreshInterval)
		client.errs["us-central1-a"] = forbiddenErr
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 6, client.calls["us-central1-a"])

		time.Sleep(initialForbiddenZoneBackoff + time.Minute)
		_, err = provider.GetAvailableDiskTypes("us-central1-a")
		assert.ErrorIs(t, err, forbiddenErr)
		assert.Equal(t, 7, client.calls["us-central1-a"])
	})
}

func TestCachingAvailableDiskTypesProviderRateLimitDoesNotBackoff(t *testing.T) {
	rateLimitErr := &googleapi.Error{
		Code:    http.StatusForbidden,
		Message: "Rate limit exceeded",
		Errors:  []googleapi.ErrorItem{{Reason: "rateLimitExceeded"}},
	}

	cache := NewGkeCache(&MockGceCache{}, nodetemplate.NewCache(100))
	client := &stubDiskTypesGceClient{
		errs: map[string]error{
			"us-central1-a": rateLimitErr,
		},
		calls: map[string]int{},
	}
	provider := NewCachingAvailableDiskTypesProvider(cache, client)

	_, err := provider.GetAvailableDiskTypes("us-central1-a")
	assert.ErrorIs(t, err, rateLimitErr)
	_, err = provider.GetAvailableDiskTypes("us-central1-a")
	assert.ErrorIs(t, err, rateLimitErr)
	assert.Equal(t, 2, client.calls["us-central1-a"])
}
