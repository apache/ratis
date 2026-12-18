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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/anishathalye/porcupine"
)

type counterCommand string

const (
	counterIncrement counterCommand = "increment"
	counterQuery     counterCommand = "query"
)

type counterInput struct {
	command counterCommand
}

// Counter commands carry no payload in history JSON; the command is normalized metadata.
func (counterInput) MarshalJSON() ([]byte, error) {
	return []byte("null"), nil
}

func counterAdapter(initial json.RawMessage) (modelAdapter, error) {
	var value *int64
	if err := decodeJSON(initial, &value); err != nil {
		return modelAdapter{}, err
	}
	if value == nil || *value != 0 {
		return modelAdapter{}, fmt.Errorf("counter initial state must be zero")
	}
	return modelAdapter{
		Model: counterModel(*value),
		DecodeInput: func(function string, data json.RawMessage) (interface{}, error) {
			if !bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
				return nil, fmt.Errorf("counter input must be null")
			}
			command := counterCommand(function)
			switch command {
			case counterIncrement, counterQuery:
				return counterInput{command: command}, nil
			default:
				return nil, fmt.Errorf("unknown counter function %q", function)
			}
		},
		DecodeOutput: func(data json.RawMessage) (interface{}, error) {
			var value *int64
			if err := decodeJSON(data, &value); err != nil {
				return nil, err
			}
			if value == nil || *value < 0 {
				return nil, fmt.Errorf("counter output requires a nonnegative integer")
			}
			return *value, nil
		},
	}, nil
}

func counterModel(initial int64) porcupine.Model {
	// A timeout or lost reply can leave an increment's outcome unknown: it may have
	// taken effect or left the counter unchanged. Track both possible states.
	model := porcupine.NondeterministicModel{
		// Start with the recorded initial counter value.
		Init: func() []interface{} { return []interface{}{initial} },
		// Check replies and return legal next states; uncertain increments may or may not take effect.
		// Stop checking when the context is canceled.
		StepContext: func(ctx context.Context, state, input, output interface{}) []interface{} {
			if ctx.Err() != nil {
				return nil
			}
			n, in, out := state.(int64), input.(ModelInput), output.(ModelOutput)
			command := in.Value.(counterInput).command
			switch command {
			case counterIncrement, counterQuery:
			default:
				return nil
			}
			if out.Outcome == "fail" || (out.Outcome == "unknown" && command == counterQuery) {
				return []interface{}{n}
			}
			if out.Outcome == "unknown" {
				if n == math.MaxInt64 {
					return []interface{}{n}
				}
				return []interface{}{n, n + 1}
			}
			if command == counterQuery && out.Value.(int64) == n {
				return []interface{}{n}
			}
			if command == counterIncrement && n < math.MaxInt64 && out.Value.(int64) == n+1 {
				return []interface{}{n + 1}
			}
			return nil
		},
		// Counter states are equal when their values match.
		Equal: func(a, b interface{}) bool { return a.(int64) == b.(int64) },
		// Speed up state comparisons; equal states must have equal hashes.
		Hash: func(state interface{}) uint64 { return uint64(state.(int64)) },
		// Label requests, replies and outcomes in the HTML report.
		DescribeOperation: describeOperation,
		// Show the counter value in the HTML report.
		DescribeState: func(state interface{}) string { return fmt.Sprint(state) },
		// Show original operation details, including the call ID, in the HTML report.
		DescribeOperationMetadata: describeOperationMetadata,
	}
	return model.ToModel()
}
