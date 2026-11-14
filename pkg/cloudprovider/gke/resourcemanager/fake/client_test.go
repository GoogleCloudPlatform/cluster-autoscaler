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
	"testing"

	rmpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
)

func TestFakeTagClient(t *testing.T) {
	ctx := t.Context()
	inputKey := &rmpb.TagKey{
		Name:           "tagKeys/123",
		ShortName:      "env",
		NamespacedName: "test-project/env",
		Purpose:        rmpb.Purpose_GCE_FIREWALL,
		PurposeData:    map[string]string{"network": "projects/test-project/global/networks/1"},
	}
	inputVal := &rmpb.TagValue{
		Name:           "tagValues/456",
		Parent:         "tagKeys/123",
		ShortName:      "prod",
		NamespacedName: "test-project/env/prod",
	}

	client := NewClient().
		WithTagKeys(nil, inputKey).
		WithTagValues(nil, inputVal).
		WithIAMPermissions("tagValues/456", append(append([]string{}, resourcemanager.TagsRequiredIamPermissions...), "extra.unused.perm"))

	// Mutating caller input after registration must not affect stored state.
	inputKey.ShortName = "mutated"
	inputVal.ShortName = "mutated"

	gotByID, err := client.GetTagKey(ctx, "tagKeys/123")
	require.NoError(t, err)
	assert.Equal(t, "env", gotByID.GetShortName())
	gotByID.ShortName = "caller-mutated"

	gotByNS, err := client.GetTagKey(ctx, "test-project/env")
	require.NoError(t, err)
	assert.Equal(t, "env", gotByNS.GetShortName())

	_, err = client.GetTagKey(ctx, "tagKeys/missing")
	assert.Equal(t, codes.NotFound, status.Code(err))

	valByID, err := client.GetTagValue(ctx, "tagValues/456")
	require.NoError(t, err)
	assert.Equal(t, "prod", valByID.GetShortName())
	valByID.ShortName = "caller-mutated"

	valByNS, err := client.GetTagValue(ctx, "test-project/env/prod")
	require.NoError(t, err)
	assert.Equal(t, "prod", valByNS.GetShortName())

	_, err = client.GetTagValue(ctx, "test-project/env/missing")
	assert.Equal(t, codes.NotFound, status.Code(err))

	// ValidateIamPermissions filters to TagsRequiredIamPermissions and rejects non-ID format.
	iamResp, err := client.ValidateIamPermissions(ctx, "tagValues/456")
	require.NoError(t, err)
	assert.ElementsMatch(t, resourcemanager.TagsRequiredIamPermissions, iamResp.GetPermissions())

	emptyIam, err := client.ValidateIamPermissions(ctx, "tagValues/999")
	require.NoError(t, err)
	assert.Empty(t, emptyIam.GetPermissions())

	_, err = client.ValidateIamPermissions(ctx, "test-project/env/prod")
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	keyCalls, valCalls, iamCalls := client.CallCounts()
	assert.Equal(t, 3, keyCalls)
	assert.Equal(t, 3, valCalls)
	assert.Equal(t, 3, iamCalls)

	client.ResetCallCounts()
	keyCalls, valCalls, iamCalls = client.CallCounts()
	assert.Zero(t, keyCalls)
	assert.Zero(t, valCalls)
	assert.Zero(t, iamCalls)

	// Overwriting an existing ID evicts its previous NamespacedName index entry.
	client.WithTagKeys(&rmpb.TagKey{
		Name:           "tagKeys/123",
		ShortName:      "env2",
		NamespacedName: "test-project/env2",
	})
	_, err = client.GetTagKey(ctx, "test-project/env")
	assert.Equal(t, codes.NotFound, status.Code(err))
	reindexedKey, err := client.GetTagKey(ctx, "test-project/env2")
	require.NoError(t, err)
	assert.Equal(t, "env2", reindexedKey.GetShortName())

	assert.False(t, client.IsClosed())
	require.NoError(t, client.Close())
	assert.True(t, client.IsClosed())

	_, err = client.GetTagKey(ctx, "tagKeys/123")
	assert.Equal(t, codes.Canceled, status.Code(err))
	_, err = client.GetTagValue(ctx, "tagValues/456")
	assert.Equal(t, codes.Canceled, status.Code(err))
	_, err = client.ValidateIamPermissions(ctx, "tagValues/456")
	assert.Equal(t, codes.Canceled, status.Code(err))
}

func TestFakeTagClientErrorInjectionAndValidation(t *testing.T) {
	ctx := t.Context()
	client := NewClient().
		WithTagKeys(&rmpb.TagKey{
			Name:           "tagKeys/1",
			ShortName:      "k",
			NamespacedName: "proj/k",
		}).
		WithTagValues(&rmpb.TagValue{
			Name:           "tagValues/1",
			Parent:         "tagKeys/1",
			ShortName:      "v",
			NamespacedName: "proj/k/v",
		}).
		WithIAMPermissions("tagValues/1", resourcemanager.TagsRequiredIamPermissions)

	perKeyErr := status.Error(codes.Unavailable, "transient key failure")
	globalKeyErr := status.Error(codes.Internal, "global key failure")
	client.SetTagKeyError("tagKeys/1", perKeyErr)
	client.SetGetTagKeyError(globalKeyErr)
	_, err := client.GetTagKey(ctx, "tagKeys/1")
	assert.ErrorIs(t, err, perKeyErr)
	_, err = client.GetTagKey(ctx, "proj/k")
	assert.ErrorIs(t, err, globalKeyErr)
	client.SetTagKeyError("tagKeys/1", nil)
	client.SetGetTagKeyError(nil)
	_, err = client.GetTagKey(ctx, "tagKeys/1")
	require.NoError(t, err)

	perValErr := status.Error(codes.Unavailable, "transient value failure")
	globalValErr := status.Error(codes.Internal, "global value failure")
	client.SetTagValueError("tagValues/1", perValErr)
	client.SetGetTagValueError(globalValErr)
	_, err = client.GetTagValue(ctx, "tagValues/1")
	assert.ErrorIs(t, err, perValErr)
	_, err = client.GetTagValue(ctx, "proj/k/v")
	assert.ErrorIs(t, err, globalValErr)
	client.SetTagValueError("tagValues/1", nil)
	client.SetGetTagValueError(nil)
	_, err = client.GetTagValue(ctx, "tagValues/1")
	require.NoError(t, err)

	perIamErr := status.Error(codes.PermissionDenied, "iam rpc denied")
	globalIamErr := status.Error(codes.Unavailable, "iam backend unavailable")
	client.SetTagValueIAMError("tagValues/1", perIamErr)
	client.SetValidateIamPermissionsError(globalIamErr)
	_, err = client.ValidateIamPermissions(ctx, "tagValues/1")
	assert.ErrorIs(t, err, perIamErr)
	client.SetTagValueIAMError("tagValues/1", nil)
	_, err = client.ValidateIamPermissions(ctx, "tagValues/1")
	assert.ErrorIs(t, err, globalIamErr)
	client.SetValidateIamPermissionsError(nil)
	_, err = client.ValidateIamPermissions(ctx, "tagValues/1")
	require.NoError(t, err)

	assert.Panics(t, func() {
		client.WithTagKeys(&rmpb.TagKey{Name: "proj/not-an-id"})
	})
	assert.Panics(t, func() {
		client.WithTagKeys(&rmpb.TagKey{Name: "tagKeys/2", NamespacedName: "tagKeys/2"})
	})
	assert.Panics(t, func() {
		client.WithTagValues(&rmpb.TagValue{Name: "tagValues/"})
	})
	assert.Panics(t, func() {
		client.WithTagValues(&rmpb.TagValue{Name: "tagValues/2", NamespacedName: "tagValues/2"})
	})
	assert.Panics(t, func() {
		client.WithIAMPermissions("proj/k/v", resourcemanager.TagsRequiredIamPermissions)
	})
}
