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

// prepareReports preserves colliding input before replacing generated reports.
// If preserving input fails, only stdout may report the error; file publication could overwrite the input.
func prepareReports(opts options) (options, error) {
	if opts.output == "" {
		return opts, nil
	}
	if err := os.MkdirAll(opts.output, 0755); err != nil {
		return opts, err
	}
	names := []string{"normalized.json", "history.html", "verdict.txt", "result.json"}
	inputPath, err := filepath.Abs(opts.history)
	if err != nil {
		opts.output = ""
		return opts, err
	}
	inputInfo, _ := os.Stat(opts.history)
	for _, name := range names {
		path := filepath.Join(opts.output, name)
		absolute, err := filepath.Abs(path)
		if err != nil {
			opts.output = ""
			return opts, err
		}
		info, _ := os.Stat(path)
		if (opts.history != "" && absolute == inputPath) ||
			(inputInfo != nil && info != nil && os.SameFile(inputInfo, info)) {
			data, err := readHistoryFile(opts.history)
			if err == nil {
				err = writeHistory(opts.output, data)
			}
			if err != nil {
				opts.output = ""
				return opts, err
			}
			opts.history = filepath.Join(opts.output, "history.json")
			break
		}
	}
	for _, name := range names {
		path := filepath.Join(opts.output, name)
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return opts, err
		}
		if info.IsDir() {
			return opts, fmt.Errorf("generated report path is a directory: %s", path)
		}
		if err := os.Remove(path); err != nil {
			return opts, err
		}
	}
	return opts, nil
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
		if err := os.MkdirAll(output, 0755); err != nil {
			r.setError(err)
		} else {
			// Write the verdict first so a failure is included in the saved JSON.
			r.setError(os.WriteFile(filepath.Join(output, "verdict.txt"), []byte(r.Result+"\n"), 0644))
			data, _ := json.MarshalIndent(r, "", "  ")
			r.setError(os.WriteFile(filepath.Join(output, "result.json"), append(data, '\n'), 0644))
			if r.Result == "error" {
				// Best effort: report failure must not leave a valid verdict behind.
				_ = os.WriteFile(filepath.Join(output, "verdict.txt"), []byte("error\n"), 0644)
			}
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
