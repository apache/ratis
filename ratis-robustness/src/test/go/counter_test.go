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
	"encoding/json"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func value(n int64) *int64 { return &n }

func operation(id int64, function string, call, ret int64, outcome string, result *int64) Operation {
	return Operation{ID: id, Client: int(id), Function: function, Call: call, Return: ret, Outcome: outcome, Input: json.RawMessage("null"), Output: counterOutput(result)}
}

func counterOutput(result *int64) json.RawMessage {
	if result == nil {
		return nil
	}
	data, _ := json.Marshal(*result)
	return data
}

func TestCounterHistories(t *testing.T) {
	tests := []struct {
		name       string
		operations []Operation
		want       porcupine.CheckResult
	}{
		{"sequential", []Operation{
			operation(1, "increment", 1, 2, "ok", value(1)),
			operation(2, "query", 3, 4, "ok", value(1)),
		}, porcupine.Ok},
		{"stale read", []Operation{
			operation(1, "increment", 1, 2, "ok", value(1)),
			operation(2, "query", 3, 4, "ok", value(0)),
		}, porcupine.Illegal},
		{"overlapping old read", []Operation{
			operation(1, "increment", 1, 4, "ok", value(1)),
			operation(2, "query", 2, 3, "ok", value(0)),
		}, porcupine.Ok},
		{"contradictory reads", []Operation{
			operation(1, "increment", 1, 6, "ok", value(1)),
			operation(2, "query", 2, 3, "ok", value(1)),
			operation(3, "query", 4, 5, "ok", value(0)),
		}, porcupine.Illegal},
		{"unknown write takes effect after timeout", []Operation{
			operation(1, "increment", 1, 2, "unknown", nil),
			operation(2, "query", 3, 4, "ok", value(0)),
			operation(3, "query", 5, 6, "ok", value(1)),
		}, porcupine.Ok},
		{"unknown write absent", []Operation{
			operation(1, "increment", 1, 2, "unknown", nil),
			operation(2, "query", 3, 4, "ok", value(0)),
		}, porcupine.Ok},
		{"unknown cannot execute twice", []Operation{
			operation(1, "increment", 1, 2, "unknown", nil),
			operation(2, "query", 3, 4, "ok", value(2)),
		}, porcupine.Illegal},
		{"pending write", []Operation{
			operation(1, "increment", 1, 0, "unknown", nil),
			operation(2, "query", 2, 3, "ok", value(1)),
		}, porcupine.Ok},
		{"definite failure has no effect", []Operation{
			operation(1, "increment", 1, 2, "fail", nil),
			operation(2, "query", 3, 4, "ok", value(1)),
		}, porcupine.Illegal},
		{"duplicate successful increments", []Operation{
			operation(1, "increment", 1, 4, "ok", value(1)),
			operation(2, "increment", 2, 3, "ok", value(1)),
		}, porcupine.Illegal},
		{"unknown read does not change state", []Operation{
			operation(1, "query", 1, 2, "unknown", nil),
			operation(2, "query", 3, 4, "ok", value(1)),
		}, porcupine.Illegal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := History{Version: 1, Model: "counter", Initial: json.RawMessage("0"), Operations: tt.operations}
			model, operations, err := h.normalize()
			if err != nil {
				t.Fatal(err)
			}
			got, _ := porcupine.CheckOperationsVerbose(model, operations, time.Second)
			if got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCounterRejectsInvalidInitialState(t *testing.T) {
	if _, err := counterAdapter(json.RawMessage("5")); err == nil {
		t.Fatal("accepted a nonzero initial counter state")
	}
}
