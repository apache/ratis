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
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/anishathalye/porcupine"
)

// History uses globally ordered observation indices from a single recorder.
// Return zero denotes an invocation still pending at the observation boundary.
type History struct {
	Version    int               `json:"version"`
	Model      string            `json:"model"`
	Initial    json.RawMessage   `json:"initial"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	Operations []Operation       `json:"operations"`
	Faults     []Fault           `json:"faults,omitempty"`
}

type Operation struct {
	ID          int64           `json:"id"`
	Client      int             `json:"client"`
	ClientID    string          `json:"clientId,omitempty"`
	CallID      *int64          `json:"callId,omitempty"`
	Peer        string          `json:"peer,omitempty"`
	Server      string          `json:"server,omitempty"`
	Function    string          `json:"function"`
	Call        int64           `json:"call"`
	Return      int64           `json:"return"`
	Outcome     string          `json:"outcome"`
	Input       json.RawMessage `json:"input"`
	Output      json.RawMessage `json:"output,omitempty"`
	CallNanos   *int64          `json:"callNanos,omitempty"`
	ReturnNanos *int64          `json:"returnNanos,omitempty"`
	Error       string          `json:"error,omitempty"`
}

type Fault struct {
	Index        int64  `json:"index"`
	Action       string `json:"action"`
	Detail       string `json:"detail"`
	ElapsedNanos *int64 `json:"elapsedNanos,omitempty"`
}

// readHistoryFile bounds input size before any report files can replace it.
func readHistoryFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(file, 16*1024*1024+1))
	closeErr := file.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(data) > 16*1024*1024 {
		return nil, fmt.Errorf("history exceeds 16 MiB")
	}
	return data, nil
}

// writeHistory replaces the saved input atomically, including when it aliases an earlier generated report.
func writeHistory(output string, data []byte) error {
	file, err := os.CreateTemp(output, ".history-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeError := file.Write(data)
	closeError := file.Close()
	if writeError != nil {
		return writeError
	}
	if closeError != nil {
		return closeError
	}
	return os.Rename(file.Name(), filepath.Join(output, "history.json"))
}

// loadHistory saves the original input before decoding it so malformed histories remain available for replay.
func loadHistory(path, output string) (History, error) {
	data, err := readHistoryFile(path)
	if err != nil {
		return History{}, err
	}
	if err := os.MkdirAll(output, 0755); err != nil {
		return History{}, err
	}
	if err := writeHistory(output, data); err != nil {
		return History{}, err
	}
	var history History
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&history); err != nil {
		return History{}, err
	}
	if err := decoder.Decode(new(interface{})); err != io.EOF {
		return History{}, fmt.Errorf("expected exactly one history JSON object")
	}
	return history, nil
}

func (h History) normalize() (porcupine.Model, []porcupine.Operation, error) {
	if h.Version != 1 || len(h.Initial) == 0 {
		return porcupine.Model{}, nil, fmt.Errorf("expected version 1 history with an initial state")
	}
	factory, found := modelRegistry[h.Model]
	if !found {
		return porcupine.Model{}, nil, fmt.Errorf("unknown model %q", h.Model)
	}
	adapter, err := factory(h.Initial)
	if err != nil {
		return porcupine.Model{}, nil, fmt.Errorf("initial state: %w", err)
	}
	if len(h.Operations) == 0 || len(h.Operations) > 10000 {
		return porcupine.Model{}, nil, fmt.Errorf("expected between 1 and 10000 operations")
	}
	ids, indices := make(map[int64]bool), make(map[int64]bool)
	end := int64(0)
	addIndex := func(index int64) error {
		if index <= 0 || index == math.MaxInt64 || indices[index] {
			return fmt.Errorf("invalid or duplicate observation index %d", index)
		}
		indices[index] = true
		if index > end {
			end = index
		}
		return nil
	}
	clients := make(map[int]int)
	for _, op := range h.Operations {
		if op.ID <= 0 || ids[op.ID] || op.Client < 0 {
			return porcupine.Model{}, nil, fmt.Errorf("invalid/duplicate operation id or client: %+v", op)
		}
		ids[op.ID] = true
		if _, ok := clients[op.Client]; !ok {
			clients[op.Client] = len(clients)
		}
		if op.Function == "" || len(op.Input) == 0 || (op.Outcome != "ok" && op.Outcome != "fail" && op.Outcome != "unknown") {
			return porcupine.Model{}, nil, fmt.Errorf("operation %d: function, input and valid outcome are required", op.ID)
		}
		if (op.Outcome == "ok") != (len(op.Output) != 0) {
			return porcupine.Model{}, nil, fmt.Errorf("operation %d: only successful operations require output", op.ID)
		}

		if (op.CallNanos != nil && *op.CallNanos < 0) || (op.ReturnNanos != nil && (*op.ReturnNanos < 0 || (op.CallNanos != nil && *op.ReturnNanos < *op.CallNanos))) {
			return porcupine.Model{}, nil, fmt.Errorf("operation %d: invalid diagnostic elapsed time", op.ID)
		}
		if err := addIndex(op.Call); err != nil {
			return porcupine.Model{}, nil, err
		}
		if op.Return == 0 {
			if op.Outcome != "unknown" {
				return porcupine.Model{}, nil, fmt.Errorf("operation %d: pending operation must be unknown", op.ID)
			}
		} else {
			if op.Return <= op.Call {
				return porcupine.Model{}, nil, fmt.Errorf("operation %d: response precedes invocation", op.ID)
			}
			if err := addIndex(op.Return); err != nil {
				return porcupine.Model{}, nil, err
			}
		}
	}
	for _, fault := range h.Faults {
		if fault.Action == "" || (fault.ElapsedNanos != nil && *fault.ElapsedNanos < 0) {
			return porcupine.Model{}, nil, fmt.Errorf("fault action is required")
		}
		if err := addIndex(fault.Index); err != nil {
			return porcupine.Model{}, nil, err
		}
	}
	operations := make([]porcupine.Operation, 0, len(h.Operations))
	for _, op := range h.Operations {
		ret := op.Return
		if op.Outcome == "unknown" {
			// The caller's timeout does not establish when execution stopped.
			ret = end + 1
		}
		input, err := adapter.DecodeInput(op.Function, op.Input)
		if err != nil {
			return porcupine.Model{}, nil, fmt.Errorf("operation %d input: %w", op.ID, err)
		}
		var output interface{}
		if op.Outcome == "ok" {
			output, err = adapter.DecodeOutput(op.Output)
			if err != nil {
				return porcupine.Model{}, nil, fmt.Errorf("operation %d output: %w", op.ID, err)
			}
		}

		operations = append(operations, porcupine.Operation{
			ClientId: clients[op.Client], Input: ModelInput{op.Function, input}, Output: ModelOutput{op.Outcome, output},
			Call: op.Call, Return: ret, Metadata: op,
		})
	}
	return adapter.Model, operations, nil
}

func describeOperationMetadata(metadata interface{}) string {
	op := metadata.(Operation)
	data, _ := json.Marshal(op)
	callID := "unknown"
	if op.CallID != nil {
		callID = fmt.Sprint(*op.CallID)
	}
	return "callId=" + callID + " " + string(data)
}
