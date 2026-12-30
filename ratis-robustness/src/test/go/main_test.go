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
)

func TestCommandReportsAndReplay(t *testing.T) {
	dir := t.TempDir()
	history := filepath.Join(dir, "input.json")
	input := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"increment","input":null,"call":1,"return":2,"outcome":"ok","output":1},{"id":2,"function":"query","input":null,"call":3,"return":4,"outcome":"ok","output":0}]}`
	if err := os.WriteFile(history, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "report")
	var stdout bytes.Buffer
	if code := run([]string{"-history", history, "-output", output}, &stdout); code != 1 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	for _, file := range []string{"history.json", "normalized.json", "result.json", "history.html"} {
		data, err := os.ReadFile(filepath.Join(output, file))
		if err != nil || len(data) == 0 {
			t.Fatalf("missing %s: %v", file, err)
		}
	}
	var result Result
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Result != "invalid" || result.Operations != 2 {
		t.Fatalf("%+v", result)
	}
	stdout.Reset()
	if code := run([]string{"-history", filepath.Join(output, "history.json"), "-output", filepath.Join(dir, "replay")}, &stdout); code != 1 {
		t.Fatalf("replay exit %d: %s", code, stdout.String())
	}
}

func TestCommandRejectsMalformedInput(t *testing.T) {
	for _, input := range []string{`{}`, `{} {}`, `{"version":1,"unexpected":true}`, `{"version":1.0}`} {
		dir := t.TempDir()
		path := filepath.Join(dir, "input.json")
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		var stdout bytes.Buffer
		output := filepath.Join(dir, "report")
		if code := run([]string{"-history", path, "-output", output}, &stdout); code != 3 {
			t.Fatalf("accepted %q: exit %d, %s", input, code, stdout.String())
		}
		saved, err := os.ReadFile(filepath.Join(output, "history.json"))
		if err != nil || string(saved) != input {
			t.Fatalf("original input was not retained: %q, %v", saved, err)
		}
	}
}

func TestCommandReportsArgumentErrors(t *testing.T) {
	for _, tt := range []struct {
		name, message string
		args          []string
	}{
		{"missing history", "usage:", nil},
		{"unknown flag", "flag provided but not defined", []string{"-unexpected"}},
		{"missing flag value", "flag needs an argument", []string{"-history"}},
		{"invalid timeout", "invalid value", []string{"-timeout", "invalid"}},
		{"zero timeout", "timeout must be positive", []string{"-history", "unused.json", "-timeout", "0s"}},
		{"negative timeout", "timeout must be positive", []string{"-history", "unused.json", "-timeout", "-1s"}},
		{"positional argument", "usage:", []string{"-history", "unused.json", "extra"}},
		{"help", "flag: help requested", []string{"-help"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			output := filepath.Join(t.TempDir(), "report")
			args := append([]string{"-output", output}, tt.args...)
			var stdout bytes.Buffer
			if code := run(args, &stdout); code != 3 {
				t.Fatalf("exit %d: %s", code, stdout.String())
			}
			var result Result
			if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if result.Result != "error" || !strings.Contains(result.Error, tt.message) {
				t.Fatalf("unexpected argument error: %+v", result)
			}
			data, err := os.ReadFile(filepath.Join(output, "result.json"))
			if err != nil {
				t.Fatal(err)
			}
			var saved Result
			if err := json.Unmarshal(data, &saved); err != nil {
				t.Fatal(err)
			}
			if saved != result {
				t.Fatalf("saved result differs from stdout: %+v, %+v", saved, result)
			}
			verdict, err := os.ReadFile(filepath.Join(output, "verdict.txt"))
			if err != nil || string(verdict) != "error\n" {
				t.Fatalf("unexpected saved verdict: %q, %v", verdict, err)
			}
		})
	}
}

func TestCheckerTimeoutIsInconclusive(t *testing.T) {
	h := History{Version: 1, Model: "counter", Initial: json.RawMessage("0")}
	for i := int64(1); i <= 2000; i++ {
		h.Operations = append(h.Operations, operation(i, "increment", i*2-1, i*2, "ok", value(i)))
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "input.json")
	data, _ := json.Marshal(h)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", path, "-output", filepath.Join(dir, "report"), "-timeout", "1ns"}, &stdout); code != 2 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	var result Result
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Result != "inconclusive" {
		t.Fatalf("%+v", result)
	}
}

const validHistory = `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`

func TestReportFailureCannotLeaveValidVerdict(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "history.json")
	if err := os.WriteFile(input, []byte(validHistory), 0600); err != nil {
		t.Fatal(err)
	}
	verdict := filepath.Join(dir, "verdict.txt")
	if err := os.WriteFile(verdict, []byte("valid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "result.json"), 0700); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", input, "-output", dir}, &stdout); code != 3 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	if data, err := os.ReadFile(verdict); err != nil || string(data) != "error\n" {
		t.Fatalf("expected error verdict, got %q: %v", data, err)
	}
}

func TestReplayReplacesStaleReports(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "history.json")
	args := []string{"-history", input, "-output", dir}
	for _, tc := range []struct {
		input string
		exit  int
	}{{validHistory, 0}, {"{}", 3}} {
		if err := os.WriteFile(input, []byte(tc.input), 0600); err != nil {
			t.Fatal(err)
		}
		var stdout bytes.Buffer
		if code := run(args, &stdout); code != tc.exit {
			t.Fatalf("exit %d, want %d: %s", code, tc.exit, stdout.String())
		}
	}
	for _, name := range []string{"normalized.json", "history.html"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("stale %s retained: %v", name, err)
		}
	}
	// Invalid flags must not replace a saved history with an unrelated input.
	other := filepath.Join(dir, "other.json")
	if err := os.WriteFile(other, []byte(validHistory), 0600); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", other, "-output", dir, "-timeout", "0s"}, &stdout); code != 3 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	if data, err := os.ReadFile(input); err != nil || string(data) != "{}" {
		t.Fatalf("saved input changed on argument error: %q, %v", data, err)
	}
}

func TestReplayPreservesInputBeforeReplacingReports(t *testing.T) {
	for _, name := range []string{"result.json", "history.json"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			report := filepath.Join(dir, "result.json")
			if err := os.WriteFile(report, []byte(validHistory), 0600); err != nil {
				t.Fatal(err)
			}
			saved := filepath.Join(dir, "history.json")
			input := filepath.Join(dir, name)
			if input == saved {
				if err := os.Symlink(report, saved); err != nil {
					t.Skip(err)
				}
			}
			var stdout bytes.Buffer
			if code := run([]string{"-history", input, "-output", dir}, &stdout); code != 0 {
				t.Fatalf("exit %d: %s", code, stdout.String())
			}
			if data, err := os.ReadFile(saved); err != nil || string(data) != validHistory {
				t.Fatalf("original input was not retained: %q, %v", data, err)
			}
		})
	}
}
