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
	"os"
	"path/filepath"
	"time"

	"github.com/anishathalye/porcupine"
)

// checkHistory prepares the operations for Porcupine and writes its annotated HTML report.
// The caller handles errors and publishes the final result.
func checkHistory(opts options, result *Result) error {
	data, err := saveHistory(opts.history, opts.output)
	if err != nil {
		return err
	}
	var history History
	if err := decodeJSON(data, &history); err != nil {
		return err
	}
	model, operations, err := history.normalize()
	if err != nil {
		return err
	}
	result.Operations = len(operations)
	for _, op := range history.Operations {
		if op.Outcome == "unknown" {
			result.Unknown++
		}
	}
	normalized, err := json.MarshalIndent(operations, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(opts.output, "normalized.json"), normalized, 0644); err != nil {
		return err
	}

	result.Model = history.Model
	start := time.Now()
	verdict, info := porcupine.CheckOperationsVerbose(model, operations, opts.timeout)
	result.DurationNanos = time.Since(start).Nanoseconds()
	for _, fault := range history.Faults {
		detail := fault.Detail
		if fault.ElapsedNanos != nil {
			detail += fmt.Sprintf(" (elapsed %s)", time.Duration(*fault.ElapsedNanos))
		}
		info.AddAnnotations([]porcupine.Annotation{{Tag: "Faults", Start: fault.Index, Description: fault.Action, Details: detail, BackgroundColor: "#B3E5FC"}})
	}
	switch verdict {
	case porcupine.Ok:
		result.Result = "valid"
	case porcupine.Illegal:
		result.Result = "invalid"
	default:
		result.Result = "inconclusive"
	}
	return porcupine.VisualizePath(model, info, filepath.Join(opts.output, "history.html"))
}
