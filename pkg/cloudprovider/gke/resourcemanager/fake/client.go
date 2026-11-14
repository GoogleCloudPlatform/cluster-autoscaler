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
	"fmt"
	"slices"
	"strings"
	"sync"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	rmpb "cloud.google.com/go/resourcemanager/apiv3/resourcemanagerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
)

// Client is an in-memory stateful fake for resourcemanager.TagClient.
type Client struct {
	mu                  sync.Mutex
	tagKeysByID         map[string]*rmpb.TagKey
	tagKeysByNamespaced map[string]*rmpb.TagKey
	tagValuesByID       map[string]*rmpb.TagValue
	tagValuesByName     map[string]*rmpb.TagValue
	iamPermissions      map[string][]string

	getTagKeyErr   error
	tagKeyErrors   map[string]error
	getTagValueErr error
	tagValueErrors map[string]error
	validateIamErr error
	iamErrors      map[string]error

	getTagKeyCalls   int
	getTagValueCalls int
	validateIamCalls int
	closed           bool
}

var _ resourcemanager.TagClient = (*Client)(nil)

// NewClient returns an empty stateful fake Resource Manager TagClient.
func NewClient() *Client {
	return &Client{
		tagKeysByID:         make(map[string]*rmpb.TagKey),
		tagKeysByNamespaced: make(map[string]*rmpb.TagKey),
		tagValuesByID:       make(map[string]*rmpb.TagValue),
		tagValuesByName:     make(map[string]*rmpb.TagValue),
		iamPermissions:      make(map[string][]string),
		tagKeyErrors:        make(map[string]error),
		tagValueErrors:      make(map[string]error),
		iamErrors:           make(map[string]error),
	}
}

func hasCanonicalPrefix(value, prefix string) bool {
	return strings.HasPrefix(value, prefix) && len(value) > len(prefix)
}

// WithTagKeys registers one or more TagKeys in the fake store, indexed by
// canonical Name ("tagKeys/{id}") and optional NamespacedName. Panics if a
// TagKey has a missing/non-canonical Name or a NamespacedName with "tagKeys/".
func (c *Client) WithTagKeys(keys ...*rmpb.TagKey) *Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		if k == nil {
			continue
		}
		name := k.GetName()
		if !hasCanonicalPrefix(name, resourcemanager.TagKeysPrefix) {
			panic(fmt.Sprintf("fake TagClient: TagKey.Name must match %q+{id}, got %q", resourcemanager.TagKeysPrefix, name))
		}
		ns := k.GetNamespacedName()
		if strings.HasPrefix(ns, resourcemanager.TagKeysPrefix) {
			panic(fmt.Sprintf("fake TagClient: TagKey.NamespacedName must not have prefix %q, got %q", resourcemanager.TagKeysPrefix, ns))
		}

		cloned := proto.Clone(k).(*rmpb.TagKey)
		if prev, ok := c.tagKeysByID[name]; ok && prev.GetNamespacedName() != "" {
			delete(c.tagKeysByNamespaced, prev.GetNamespacedName())
		}
		if ns != "" {
			if prev, ok := c.tagKeysByNamespaced[ns]; ok && prev.GetName() != "" {
				delete(c.tagKeysByID, prev.GetName())
			}
		}
		c.tagKeysByID[name] = cloned
		if ns != "" {
			c.tagKeysByNamespaced[ns] = cloned
		}
	}
	return c
}

// WithTagValues registers one or more TagValues in the fake store, indexed by
// canonical Name ("tagValues/{id}") and optional NamespacedName. Panics if a
// TagValue has a missing/non-canonical Name or a NamespacedName with "tagValues/".
func (c *Client) WithTagValues(values ...*rmpb.TagValue) *Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range values {
		if v == nil {
			continue
		}
		name := v.GetName()
		if !hasCanonicalPrefix(name, resourcemanager.TagValuesPrefix) {
			panic(fmt.Sprintf("fake TagClient: TagValue.Name must match %q+{id}, got %q", resourcemanager.TagValuesPrefix, name))
		}
		ns := v.GetNamespacedName()
		if strings.HasPrefix(ns, resourcemanager.TagValuesPrefix) {
			panic(fmt.Sprintf("fake TagClient: TagValue.NamespacedName must not have prefix %q, got %q", resourcemanager.TagValuesPrefix, ns))
		}

		cloned := proto.Clone(v).(*rmpb.TagValue)
		if prev, ok := c.tagValuesByID[name]; ok && prev.GetNamespacedName() != "" {
			delete(c.tagValuesByName, prev.GetNamespacedName())
		}
		if ns != "" {
			if prev, ok := c.tagValuesByName[ns]; ok && prev.GetName() != "" {
				delete(c.tagValuesByID, prev.GetName())
			}
		}
		c.tagValuesByID[name] = cloned
		if ns != "" {
			c.tagValuesByName[ns] = cloned
		}
	}
	return c
}

// WithIAMPermissions configures the granted IAM permissions on a canonical
// tagValue resource ID ("tagValues/{id}"). Panics if tagValue is not in
// canonical "tagValues/{id}" format.
func (c *Client) WithIAMPermissions(tagValue string, permissions []string) *Client {
	if !hasCanonicalPrefix(tagValue, resourcemanager.TagValuesPrefix) {
		panic(fmt.Sprintf("fake TagClient: tagValue must match %q+{id}, got %q", resourcemanager.TagValuesPrefix, tagValue))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.iamPermissions[tagValue] = slices.Clone(permissions)
	return c
}

// SetGetTagKeyError sets or clears (when nil) a global error returned by GetTagKey.
func (c *Client) SetGetTagKeyError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getTagKeyErr = err
}

// SetTagKeyError sets or clears (when nil) an error returned by GetTagKey for a
// specific query key (ID or namespaced name).
func (c *Client) SetTagKeyError(name string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.tagKeyErrors, name)
		return
	}
	c.tagKeyErrors[name] = err
}

// SetGetTagValueError sets or clears (when nil) a global error returned by GetTagValue.
func (c *Client) SetGetTagValueError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getTagValueErr = err
}

// SetTagValueError sets or clears (when nil) an error returned by GetTagValue for
// a specific query value (ID or namespaced name).
func (c *Client) SetTagValueError(name string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.tagValueErrors, name)
		return
	}
	c.tagValueErrors[name] = err
}

// SetValidateIamPermissionsError sets or clears (when nil) a global error
// returned by ValidateIamPermissions.
func (c *Client) SetValidateIamPermissionsError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.validateIamErr = err
}

// SetTagValueIAMError sets or clears (when nil) an error returned by
// ValidateIamPermissions for a specific canonical tagValue ID.
func (c *Client) SetTagValueIAMError(tagValue string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.iamErrors, tagValue)
		return
	}
	c.iamErrors[tagValue] = err
}

// CallCounts returns the number of GetTagKey, GetTagValue, and
// ValidateIamPermissions calls observed so far.
func (c *Client) CallCounts() (getTagKeyCalls, getTagValueCalls, validateIamCalls int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getTagKeyCalls, c.getTagValueCalls, c.validateIamCalls
}

// ResetCallCounts resets all recorded RPC call counters to zero.
func (c *Client) ResetCallCounts() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getTagKeyCalls = 0
	c.getTagValueCalls = 0
	c.validateIamCalls = 0
}

// GetTagKey returns a deep-copied TagKey by tag key ID ("tagKeys/...") or
// namespaced name ("{project_or_org}/{short_name}"), or codes.NotFound if
// unregistered.
func (c *Client) GetTagKey(_ context.Context, name string) (*rmpb.TagKey, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getTagKeyCalls++
	if c.closed {
		return nil, status.Error(codes.Canceled, "tag client is closed")
	}
	if err, ok := c.tagKeyErrors[name]; ok && err != nil {
		return nil, err
	}
	if c.getTagKeyErr != nil {
		return nil, c.getTagKeyErr
	}

	var found *rmpb.TagKey
	if strings.HasPrefix(name, resourcemanager.TagKeysPrefix) {
		found = c.tagKeysByID[name]
	} else {
		found = c.tagKeysByNamespaced[name]
	}
	if found == nil {
		return nil, status.Errorf(codes.NotFound, "tag key %q not found", name)
	}
	return proto.Clone(found).(*rmpb.TagKey), nil
}

// GetTagValue returns a deep-copied TagValue by tag value ID ("tagValues/...")
// or namespaced name ("{project_or_org}/{key_short}/{value_short}"), or
// codes.NotFound if unregistered.
func (c *Client) GetTagValue(_ context.Context, name string) (*rmpb.TagValue, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getTagValueCalls++
	if c.closed {
		return nil, status.Error(codes.Canceled, "tag client is closed")
	}
	if err, ok := c.tagValueErrors[name]; ok && err != nil {
		return nil, err
	}
	if c.getTagValueErr != nil {
		return nil, c.getTagValueErr
	}

	var found *rmpb.TagValue
	if strings.HasPrefix(name, resourcemanager.TagValuesPrefix) {
		found = c.tagValuesByID[name]
	} else {
		found = c.tagValuesByName[name]
	}
	if found == nil {
		return nil, status.Errorf(codes.NotFound, "tag value %q not found", name)
	}
	return proto.Clone(found).(*rmpb.TagValue), nil
}

// ValidateIamPermissions returns the subset of TagsRequiredIamPermissions
// granted on tagValue ("tagValues/{id}").
func (c *Client) ValidateIamPermissions(_ context.Context, tagValue string) (*iampb.TestIamPermissionsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.validateIamCalls++
	if c.closed {
		return nil, status.Error(codes.Canceled, "tag client is closed")
	}
	if !hasCanonicalPrefix(tagValue, resourcemanager.TagValuesPrefix) {
		return nil, status.Errorf(codes.InvalidArgument, "want tag value format 'tagValues/{tag_value_id}', got %q", tagValue)
	}
	if err, ok := c.iamErrors[tagValue]; ok && err != nil {
		return nil, err
	}
	if c.validateIamErr != nil {
		return nil, c.validateIamErr
	}

	granted := c.iamPermissions[tagValue]
	var allowed []string
	for _, reqPerm := range resourcemanager.TagsRequiredIamPermissions {
		if slices.Contains(granted, reqPerm) {
			allowed = append(allowed, reqPerm)
		}
	}
	return &iampb.TestIamPermissionsResponse{Permissions: allowed}, nil
}

// Close marks the fake client closed so subsequent RPCs return codes.Canceled.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// IsClosed reports whether Close has been called.
func (c *Client) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}
