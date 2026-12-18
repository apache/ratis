// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"

	"github.com/anishathalye/porcupine"
)

type registerCommand string

const (
	registerGet registerCommand = "get"
	registerPut registerCommand = "put"
	registerCAS registerCommand = "cas"
)

type RegisterInput struct {
	Key     string  `json:"key"`
	Value   *string `json:"value,omitempty"`
	Version *int64  `json:"version,omitempty"`
	command registerCommand
}

type RegisterOutput struct {
	Value   *string `json:"value"`
	Version *int64  `json:"version"`
	Success *bool   `json:"success"`
}

type registerState struct {
	Value   string
	Version int64
}

func registerAdapter(initial json.RawMessage) (modelAdapter, error) {
	var state *struct {
		Value   *string `json:"value"`
		Version *int64  `json:"version"`
	}
	if err := decodeJSON(initial, &state); err != nil {
		return modelAdapter{}, err
	}
	if state == nil || state.Value == nil || state.Version == nil || *state.Value != "" || *state.Version != 0 {
		return modelAdapter{}, fmt.Errorf("register initial state requires empty value and version zero")
	}
	return modelAdapter{
		Model: registerModel(),
		DecodeInput: func(function string, data json.RawMessage) (interface{}, error) {
			var in *RegisterInput
			if err := decodeJSON(data, &in); err != nil {
				return nil, err
			}
			if in == nil || in.Key == "" {
				return nil, fmt.Errorf("register input requires a key")
			}
			command := registerCommand(function)
			switch command {
			case registerGet:
				if in.Value != nil || in.Version != nil {
					return nil, fmt.Errorf("get has no value or precondition")
				}
			case registerPut:
				if in.Value == nil || in.Version != nil {
					return nil, fmt.Errorf("put requires a value and no precondition")
				}
			case registerCAS:
				if in.Value == nil || in.Version == nil || *in.Version < 0 {
					return nil, fmt.Errorf("cas requires a value and nonnegative version")
				}
			default:
				return nil, fmt.Errorf("unknown register function %q", function)
			}
			in.command = command
			return *in, nil
		},
		DecodeOutput: func(data json.RawMessage) (interface{}, error) {
			var out *RegisterOutput
			if err := decodeJSON(data, &out); err != nil {
				return nil, err
			}
			if out == nil || out.Value == nil || out.Version == nil || *out.Version < 0 || out.Success == nil {
				return nil, fmt.Errorf("output requires value, nonnegative version and success")
			}
			return *out, nil
		},
	}, nil
}

func registerModel() porcupine.Model {
	// A timeout or lost reply can leave a write's outcome unknown: it may have taken
	// effect or left the register unchanged. Track both possibilities, enforcing CAS conditions.
	model := porcupine.NondeterministicModel{
		// Check each key separately because no operation spans keys.
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			for _, op := range history {
				key := op.Input.(ModelInput).Value.(RegisterInput).Key
				byKey[key] = append(byKey[key], op)
			}
			keys := make([]string, 0, len(byKey))
			for key := range byKey {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			parts := make([][]porcupine.Operation, 0, len(keys))
			for _, key := range keys {
				parts = append(parts, byKey[key])
			}
			return parts
		},
		// Start each key with an empty value and version zero.
		Init: func() []interface{} { return []interface{}{registerState{}} },
		// Check replies and return legal next states; uncertain writes must still obey CAS conditions.
		// Stop checking when the context is canceled.
		StepContext: func(ctx context.Context, state, input, output interface{}) []interface{} {
			if ctx.Err() != nil {
				return nil
			}
			current, request, result := state.(registerState), input.(ModelInput), output.(ModelOutput)
			in := request.Value.(RegisterInput)
			next, success := current, true
			switch in.command {
			case registerGet:
			case registerPut, registerCAS:
				success = in.command == registerPut || *in.Version == current.Version
				if success {
					if current.Version == math.MaxInt64 {
						return nil
					}
					next = registerState{*in.Value, current.Version + 1}
				}
			default:
				return nil
			}
			if result.Outcome == "fail" {
				return []interface{}{current}
			}
			if result.Outcome == "unknown" {
				if next == current {
					return []interface{}{current}
				}
				return []interface{}{current, next}
			}
			out := result.Value.(RegisterOutput)
			if *out.Success != success || *out.Value != next.Value || *out.Version != next.Version {
				return nil
			}
			return []interface{}{next}
		},
		// Register states are equal when both their value and version match.
		Equal: func(a, b interface{}) bool { return a.(registerState) == b.(registerState) },
		// Speed up state comparisons; equal states must have equal hashes.
		Hash: func(state interface{}) uint64 {
			s := state.(registerState)
			h := uint64(s.Version)
			for _, c := range s.Value {
				h = h*131 + uint64(c)
			}
			return h
		},
		// Show the value and version in the HTML report.
		DescribeState: func(state interface{}) string {
			s := state.(registerState)
			return fmt.Sprintf("%q @ %d", s.Value, s.Version)
		},
		// Label requests, replies and outcomes in the HTML report.
		DescribeOperation: describeOperation,
		// Show original operation details, including the call ID, in the HTML report.
		DescribeOperationMetadata: describeOperationMetadata,
	}
	return model.ToModel()
}
