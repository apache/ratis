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

func TestReportFailureCannotLeaveValidResult(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.json")
	data := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`
	if err := os.WriteFile(input, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "report")
	if err := os.MkdirAll(filepath.Join(output, "verdict.txt"), 0700); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", input, "-output", output}, &stdout); code != 3 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	saved, err := os.ReadFile(filepath.Join(output, "result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result Result
	if err := json.Unmarshal(saved, &result); err != nil {
		t.Fatal(err)
	}
	if result.Result != "error" {
		t.Fatalf("saved a misleading verdict: %+v", result)
	}
}

func TestResultWriteFailureClearsValidVerdict(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.json")
	data := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`
	if err := os.WriteFile(input, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "report")
	if err := os.MkdirAll(filepath.Join(output, "result.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(output, "verdict.txt"), []byte("valid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", input, "-output", output}, &stdout); code != 3 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	var result Result
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Result != "error" || !strings.Contains(result.Error, "result.json") {
		t.Fatalf("unexpected report error: %+v", result)
	}
	verdict, err := os.ReadFile(filepath.Join(output, "verdict.txt"))
	if err != nil || string(verdict) != "error\n" {
		t.Fatalf("saved a misleading verdict: %q, %v", verdict, err)
	}
}

func TestCommandReplacesGeneratedReportsOnFailure(t *testing.T) {
	for _, failure := range []string{"malformed input", "invalid arguments"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			input := filepath.Join(dir, "input.json")
			output := filepath.Join(dir, "reports")
			valid := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`
			if err := os.WriteFile(input, []byte(valid), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-history", input, "-output", output}
			var stdout bytes.Buffer
			if code := run(args, &stdout); code != 0 {
				t.Fatalf("initial exit %d: %s", code, stdout.String())
			}
			// Replay from the saved input into its existing directory must remain supported.
			stdout.Reset()
			if code := run([]string{"-history", filepath.Join(output, "history.json"), "-output", output}, &stdout); code != 0 {
				t.Fatalf("same-directory replay exit %d: %s", code, stdout.String())
			}
			if failure == "malformed input" {
				if err := os.WriteFile(input, []byte(`{}`), 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				args = append(args, "-timeout", "invalid")
			}
			stdout.Reset()
			if code := run(args, &stdout); code != 3 {
				t.Fatalf("failure exit %d: %s", code, stdout.String())
			}
			for _, name := range []string{"normalized.json", "history.html"} {
				if _, err := os.Stat(filepath.Join(output, name)); !os.IsNotExist(err) {
					t.Fatalf("stale %s retained: %v", name, err)
				}
			}
			verdict, err := os.ReadFile(filepath.Join(output, "verdict.txt"))
			if err != nil || string(verdict) != "error\n" {
				t.Fatalf("unexpected verdict: %q, %v", verdict, err)
			}
		})
	}
}

func TestCommandPreservesInputNamedLikeGeneratedReport(t *testing.T) {
	for _, name := range []string{"normalized.json", "history.html", "verdict.txt", "result.json"} {
		for _, invalidArguments := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/invalidArguments=%v", name, invalidArguments), func(t *testing.T) {
				output := t.TempDir()
				input := filepath.Join(output, name)
				data := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`
				if err := os.WriteFile(input, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
				args := []string{"-history", input, "-output", output}
				expected := 0
				if invalidArguments {
					args = append(args, "-timeout", "0")
					expected = 3
				}
				var stdout bytes.Buffer
				if code := run(args, &stdout); code != expected {
					t.Fatalf("exit %d: %s", code, stdout.String())
				}
				saved, err := os.ReadFile(filepath.Join(output, "history.json"))
				if err != nil || string(saved) != data {
					t.Fatalf("input was not retained: %q, %v", saved, err)
				}
				if invalidArguments {
					for _, stale := range []string{"normalized.json", "history.html"} {
						if _, err := os.Stat(filepath.Join(output, stale)); !os.IsNotExist(err) {
							t.Fatalf("stale %s retained: %v", stale, err)
						}
					}
				}
			})
		}
	}
}

func TestCommandDoesNotOverwriteInputWhenRetentionFails(t *testing.T) {
	output := t.TempDir()
	input := filepath.Join(output, "result.json")
	data := `{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0}]}`
	if err := os.WriteFile(input, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(output, "history.json"), 0700); err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if code := run([]string{"-history", input, "-output", output, "-timeout", "0"}, &stdout); code != 3 {
		t.Fatalf("exit %d: %s", code, stdout.String())
	}
	saved, err := os.ReadFile(input)
	if err != nil || string(saved) != data {
		t.Fatalf("input overwritten after retention failure: %q, %v", saved, err)
	}
}
