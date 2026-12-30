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
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Save an input that aliases a report before clearing stale files. If the copy fails,
// report only on stdout so even an error verdict cannot overwrite the input.
func prepareReports(opts *options) error {
	if opts.output == "" {
		return nil
	}
	if err := os.MkdirAll(opts.output, 0755); err != nil {
		return err
	}
	names := []string{"verdict.txt", "result.json", "normalized.json", "history.html"}
	input, _ := os.Stat(opts.history)
	for _, name := range names {
		info, _ := os.Stat(filepath.Join(opts.output, name))
		if os.SameFile(input, info) {
			if _, err := saveHistory(opts.history, opts.output); err != nil {
				opts.output = ""
				return err
			}
			opts.history = filepath.Join(opts.output, "history.json")
			break
		}
	}
	for _, name := range names {
		path := filepath.Join(opts.output, name)
		if info, err := os.Lstat(path); err == nil && info.IsDir() {
			return fmt.Errorf("generated report path is a directory: %s", path)
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

type Result struct {
	Version       int    `json:"version"`
	Checker       string `json:"checker"`
	Model         string `json:"model"`
	Result        string `json:"result"`
	Operations    int    `json:"operations"`
	Unknown       int    `json:"unknown"`
	DurationNanos int64  `json:"durationNanos"`
	Error         string `json:"error,omitempty"`
}

func (r *Result) setError(err error) {
	if err != nil {
		r.Error = err.Error()
		r.Result = "error"
	}
}

// write saves the final reports, emits the JSON result on stdout, and returns the exit code.
// A report failure overrides the checker's verdict.
func (r *Result) write(output string, stdout io.Writer) int {
	if output != "" {
		// Write the verdict first so a failure is included in the saved JSON.
		verdict := filepath.Join(output, "verdict.txt")
		r.setError(os.WriteFile(verdict, []byte(r.Result+"\n"), 0644))
		data, _ := json.MarshalIndent(r, "", "  ")
		if err := os.WriteFile(filepath.Join(output, "result.json"), append(data, '\n'), 0644); err != nil {
			r.setError(err)
			_ = os.WriteFile(verdict, []byte("error\n"), 0644)
		}
	}
	if err := json.NewEncoder(stdout).Encode(r); err != nil {
		return 3
	}
	switch r.Result {
	case "valid":
		return 0
	case "invalid":
		return 1
	case "inconclusive":
		return 2
	default:
		return 3
	}
}
