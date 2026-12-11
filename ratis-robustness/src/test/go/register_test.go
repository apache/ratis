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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func registerOperation(id int, function, input, output string) string {
	return fmt.Sprintf(`{"id":%d,"client":%d,"function":%q,"input":%s,"call":%d,"return":%d,"outcome":"ok","output":%s}`, id, id, function, input, id*2-1, id*2, output)
}

func TestRegisterHistories(t *testing.T) {
	putA := registerOperation(1, "put", `{"key":"x","value":"A"}`, `{"value":"A","version":1,"success":true}`)
	putB := registerOperation(2, "put", `{"key":"x","value":"B"}`, `{"value":"B","version":2,"success":true}`)
	putAAgain := registerOperation(3, "put", `{"key":"x","value":"A"}`, `{"value":"A","version":3,"success":true}`)
	cases := []struct {
		name, ops string
		code      int
	}{
		{"ABA rejection", putA + "," + putB + "," + putAAgain + "," + registerOperation(4, "cas", `{"key":"x","value":"C","version":1}`, `{"value":"A","version":3,"success":false}`), 0},
		{"ABA accepted with stale version", putA + "," + putB + "," + putAAgain + "," + registerOperation(4, "cas", `{"key":"x","value":"C","version":1}`, `{"value":"C","version":4,"success":true}`), 1},
		{"successful CAS", putA + "," + registerOperation(2, "cas", `{"key":"x","value":"B","version":1}`, `{"value":"B","version":2,"success":true}`), 0},
		{"rejected CAS returns wrong value", putA + "," + registerOperation(2, "cas", `{"key":"x","value":"B","version":0}`, `{"value":"B","version":1,"success":false}`), 1},
		{"Get returns wrong version", putA + "," + registerOperation(2, "get", `{"key":"x"}`, `{"value":"A","version":0,"success":true}`), 1},
		{"Get returns failure", putA + "," + registerOperation(2, "get", `{"key":"x"}`, `{"value":"A","version":1,"success":false}`), 1},
		{"independent keys", putA + "," + registerOperation(2, "get", `{"key":"y"}`, `{"value":"","version":0,"success":true}`), 0},
		{"unknown Put executes after timeout", `{"id":1,"function":"put","input":{"key":"x","value":"A"},"call":1,"return":2,"outcome":"unknown"},` + registerOperation(2, "get", `{"key":"x"}`, `{"value":"","version":0,"success":true}`) + "," + registerOperation(3, "get", `{"key":"x"}`, `{"value":"A","version":1,"success":true}`), 0},
		{"unknown CAS cannot ignore its precondition", putA + `,{"id":2,"function":"cas","input":{"key":"x","value":"B","version":0},"call":3,"return":4,"outcome":"unknown"},` + registerOperation(3, "get", `{"key":"x"}`, `{"value":"B","version":2,"success":true}`), 1},
		{"unknown Put cannot execute twice", `{"id":1,"function":"put","input":{"key":"x","value":"A"},"call":1,"return":0,"outcome":"unknown"},` + registerOperation(2, "get", `{"key":"x"}`, `{"value":"A","version":2,"success":true}`), 1},
		{"missing success field", registerOperation(1, "get", `{"key":"x"}`, `{"value":"","version":0}`), 3},
		{"missing version field", registerOperation(1, "get", `{"key":"x"}`, `{"value":"","success":true}`), 3},
		{"missing CAS precondition", registerOperation(1, "cas", `{"key":"x","value":"A"}`, `{"value":"A","version":1,"success":true}`), 3},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			history := filepath.Join(dir, "input.json")
			input := `{"version":1,"model":"register","initial":{"value":"","version":0},"operations":[` + tt.ops + `],"faults":[{"index":100,"action":"heal","detail":"all peers"}]}`
			if err := os.WriteFile(history, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if code := run([]string{"-history", history, "-output", filepath.Join(dir, "report")}, &out); code != tt.code {
				t.Fatalf("exit %d, want %d: %s", code, tt.code, out.String())
			}
			if tt.code < 3 {
				var result Result
				if err := json.Unmarshal(out.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				if result.Model != "register" {
					t.Fatalf("unexpected model: %s", result.Model)
				}
				html, err := os.ReadFile(filepath.Join(dir, "report", "history.html"))
				if err != nil || !strings.Contains(string(html), "all peers") {
					t.Fatalf("fault annotation missing: %v", err)
				}
			}
		})
	}
}

func TestRegisterDescriptionsContainPayloads(t *testing.T) {
	var op Operation
	if err := json.Unmarshal([]byte(registerOperation(1, "cas", `{"key":"x","value":"B","version":1}`, `{"value":"A","version":2,"success":false}`)), &op); err != nil {
		t.Fatal(err)
	}
	adapter, err := registerAdapter(json.RawMessage(`{"value":"","version":0}`))
	if err != nil {
		t.Fatal(err)
	}
	input, err := adapter.DecodeInput(op.Function, op.Input)
	if err != nil {
		t.Fatal(err)
	}
	output, err := adapter.DecodeOutput(op.Output)
	if err != nil {
		t.Fatal(err)
	}
	description := adapter.Model.DescribeOperation(ModelInput{op.Function, input}, ModelOutput{op.Outcome, output})
	for _, text := range []string{`"B"`, `"A"`, `"version":2`, `"success":false`} {
		if !strings.Contains(description, text) {
			t.Fatalf("description hides %s: %s", text, description)
		}
	}
}
