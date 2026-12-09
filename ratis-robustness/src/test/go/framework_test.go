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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anishathalye/porcupine"
)

func TestUniformHistoryFormat(t *testing.T) {
	cases := []struct {
		name, history string
		code          int
	}{
		{"counter", `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"increment","input":null,"call":1,"return":2,"outcome":"ok","output":1}]}`, 0},
		{"register", `{"version":1,"model":"register","initial":{"value":"","version":0},"operations":[{"id":1,"function":"get","input":{"key":"x"},"call":1,"return":2,"outcome":"ok","output":{"value":"","version":0,"success":true}}]}`, 0},
		{"unregistered", `{"version":1,"model":"unregistered","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`, 3},
		{"missing input", `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","call":1,"return":2,"outcome":"ok","output":0}]}`, 3},
		{"unexpected register input field", `{"version":1,"model":"register","initial":{"value":"","version":0},"operations":[{"id":1,"function":"get","input":{"key":"x","typo":1},"call":1,"return":2,"outcome":"ok","output":{"value":"","version":0,"success":true}}]}`, 3},
		{"missing initial version", `{"version":1,"model":"register","initial":{"value":""},"operations":[{"id":1,"function":"get","input":{"key":"x"},"call":1,"return":2,"outcome":"ok","output":{"value":"","version":0,"success":true}}]}`, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "input.json")
			if err := os.WriteFile(path, []byte(tc.history), 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if code := run([]string{"-history", path, "-output", filepath.Join(dir, "report")}, &out); code != tc.code {
				t.Fatalf("exit %d, want %d: %s", code, tc.code, out.String())
			}
		})
	}
}

// A test-only adapter proves that structural validation and dispatch do not know workload payloads.
func TestRegisteredAdapterUsesCommonPipeline(t *testing.T) {
	modelRegistry["array"] = func(initial json.RawMessage) (modelAdapter, error) {
		var state []string
		if err := decodeJSON(initial, &state); err != nil {
			return modelAdapter{}, err
		}
		return modelAdapter{
			Model: porcupine.Model{
				Init: func() interface{} { return strings.Join(state, ",") },
				Step: func(state, input, output interface{}) (bool, interface{}) {
					out := output.(ModelOutput)
					if out.Outcome == "unknown" {
						return true, state
					}
					return out.Value.(bool), input.(ModelInput).Value.(string)
				},
			},
			DecodeInput: func(function string, data json.RawMessage) (interface{}, error) {
				var value string
				err := decodeJSON(data, &value)
				return value, err
			},
			DecodeOutput: func(data json.RawMessage) (interface{}, error) {
				var value bool
				err := decodeJSON(data, &value)
				return value, err
			},
		}, nil
	}
	t.Cleanup(func() { delete(modelRegistry, "array") })
	history := `{"version":1,"model":"array","initial":["before"],"operations":[{"id":1,"function":"replace","input":"maybe","call":1,"return":2,"outcome":"unknown"},{"id":2,"function":"replace","input":"after","call":3,"return":4,"outcome":"ok","output":true}]}`
	var h History
	if err := decodeJSON([]byte(history), &h); err != nil {
		t.Fatal(err)
	}
	_, operations, err := h.normalize()
	if err != nil {
		t.Fatal(err)
	}
	if operations[0].Return != 5 {
		t.Fatal("common normalizer truncated uncertain execution")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "input.json")
	if err := os.WriteFile(path, []byte(history), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := run([]string{"-history", path, "-output", filepath.Join(dir, "report")}, &out); code != 0 {
		t.Fatalf("exit %d: %s", code, out.String())
	}
	var result Result
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Model != "array" || result.Unknown != 1 || result.Version != 1 {
		t.Fatalf("incorrect generic result: %+v", result)
	}
}
