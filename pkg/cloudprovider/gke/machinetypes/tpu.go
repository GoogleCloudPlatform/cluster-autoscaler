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

package machinetypes

import (
	"fmt"
	"strconv"
	"strings"
)

// TPU describes a TPU type supported by a machine family.
type TPU struct {
	name string
	// isNAPSupported defines if the TPU is supported by NAP.
	isNAPSupported bool
	// maxChipsPerNode is the largest number of chips attached to a single machine of the family.
	maxChipsPerNode int64
}

func parseTopologyString(topology string) ([]int, error) {
	splitted := strings.Split(topology, "x")
	dimensionValues := make([]int, 0, len(splitted))
	for _, dim := range splitted {
		val, err := strconv.Atoi(dim)
		if err != nil {
			return nil, fmt.Errorf("invalid topology string: %s (cannot convert %v to integer)", topology, dim)
		}
		if val <= 0 {
			return nil, fmt.Errorf("invalid topology string: %s (dimension %d is not positive)", topology, val)
		}
		dimensionValues = append(dimensionValues, val)
	}
	return dimensionValues, nil
}

// numChipsFromTopology returns the number of chips in the given TPU topology, e.g. 8 for "2x4".
func numChipsFromTopology(topology string) (int64, error) {
	dimensions, err := parseTopologyString(topology)
	if err != nil {
		return 0, err
	}
	chips := int64(1)
	for _, dim := range dimensions {
		chips *= int64(dim)
	}
	return chips, nil
}
