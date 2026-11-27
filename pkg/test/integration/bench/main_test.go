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
	"flag"
	"os"
	"testing"

	"k8s.io/klog/v2"
)

// TestMain configures global benchmark and logging flags.
func TestMain(m *testing.M) {
	klog.InitFlags(nil)
	flag.Parse()
	if err := flag.Set("v", "4"); err != nil {
		klog.Warningf("Failed to set verbosity flag: %v", err)
	}
	os.Exit(m.Run())
}
