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
	"reflect"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestModelsUseDecodedCommands(t *testing.T) {
	cases := []struct {
		model, initial, function, input, output string
	}{
		{"counter", `0`, "increment", `null`, `1`},
		{"counter", `0`, "query", `null`, `0`},
		{"register", `{"value":"","version":0}`, "get", `{"key":"x"}`, `{"value":"","version":0,"success":true}`},
		{"register", `{"value":"","version":0}`, "put", `{"key":"x","value":"A"}`, `{"value":"A","version":1,"success":true}`},
		{"register", `{"value":"","version":0}`, "cas", `{"key":"x","value":"A","version":0}`, `{"value":"A","version":1,"success":true}`},
	}
	for _, tt := range cases {
		t.Run(tt.model+"/"+tt.function, func(t *testing.T) {
			adapter, err := modelRegistry[tt.model](json.RawMessage(tt.initial))
			if err != nil {
				t.Fatal(err)
			}
			input, err := adapter.DecodeInput(tt.function, json.RawMessage(tt.input))
			if err != nil {
				t.Fatal(err)
			}
			output, err := adapter.DecodeOutput(json.RawMessage(tt.output))
			if err != nil {
				t.Fatal(err)
			}
			// The model consumes the decoded command; the common function field is diagnostic metadata.
			history := []porcupine.Operation{{Call: 1, Return: 2,
				Input: ModelInput{Function: "diagnostic-only", Value: input}, Output: ModelOutput{Outcome: "ok", Value: output}}}
			if verdict := porcupine.CheckOperationsTimeout(adapter.Model, history, time.Second); verdict != porcupine.Ok {
				t.Fatalf("model did not use the decoded %s command: %v", tt.function, verdict)
			}
			encoded, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			var want, got interface{}
			if err := json.Unmarshal([]byte(tt.input), &want); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("decoded command changed payload JSON: got %s, want %s", encoded, tt.input)
			}
		})
	}
}

func TestModelAdaptersRejectUnknownCommands(t *testing.T) {
	for _, tt := range []struct {
		model, initial, input string
	}{
		{"counter", `0`, `null`},
		{"register", `{"value":"","version":0}`, `{"key":"x"}`},
	} {
		adapter, err := modelRegistry[tt.model](json.RawMessage(tt.initial))
		if err != nil {
			t.Fatal(err)
		}
		for _, command := range []string{"", "typo", "GET", "INCREMENT"} {
			if _, err := adapter.DecodeInput(command, json.RawMessage(tt.input)); err == nil {
				t.Errorf("%s accepted unknown command %q", tt.model, command)
			}
		}
	}
}
