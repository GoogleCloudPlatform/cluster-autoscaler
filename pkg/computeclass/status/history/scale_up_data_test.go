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

package history

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestScaleUpData_ExpiresUnseenNodeGroupsEarly(t *testing.T) {
	testCases := []struct {
		name        string
		seen        bool
		wantExpired bool
	}{
		{
			name:        "node group that never showed up",
			wantExpired: true,
		},
		{
			name: "node group that showed up",
			seen: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sd := NewScaleUpData()
			sd.registerScaleUp("nodepool-1", ScaleUpDelta{addedNodes: 1, targetSize: 1}, 10*time.Hour)
			info := sd.unfinishedScaleUps["nodepool-1"]
			assert.WithinDuration(t, time.Now().Add(eventExpirationTimeout), info.unseenExpirationTime, time.Minute)
			if tc.seen {
				sd.markSeen("nodepool-1")
			}

			// Past the unseen expiration time, but well within the timeout.
			info.unseenExpirationTime = time.Now().Add(-time.Second)
			expired := sd.periodicCleanup()

			assert.Equal(t, tc.wantExpired, len(expired) == 1)
			assert.Equal(t, tc.wantExpired, len(sd.getUnfinishedNodeGroups()) == 0)
		})
	}
}
