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

	"github.com/anishathalye/porcupine"
)

// modelAdapter supplies the rules and JSON readers for one application model.
// History.normalize uses it to build Porcupine operations without knowing application types.
type modelAdapter struct {
	Model        porcupine.Model
	DecodeInput  func(string, json.RawMessage) (interface{}, error)
	DecodeOutput func(json.RawMessage) (interface{}, error)
}

// modelRegistry selects an adapter by the history's model name.
// Each factory validates the recorded initial state before operations are checked.
var modelRegistry = map[string]func(json.RawMessage) (modelAdapter, error){
	"counter":  counterAdapter,
	"register": registerAdapter,
}

// ModelInput is passed to Porcupine after History.normalize decodes an operation.
type ModelInput struct {
	Function string      // Original function name for reports.
	Value    interface{} // Decoded application input used by the model.
}

// ModelOutput separates the observed outcome from the application's reply.
// Models use it to handle failed or uncertain operations that have no reply.
type ModelOutput struct {
	Outcome string      // "ok", "fail", or "unknown".
	Value   interface{} // Decoded reply for "ok"; nil for "fail" and "unknown".
}

// decodeJSON is shared by adapters to read one JSON value and reject unknown struct fields or trailing data.
// Each adapter separately checks required fields and application rules.
func decodeJSON(data json.RawMessage, target interface{}) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(interface{})); err != io.EOF {
		return fmt.Errorf("expected exactly one JSON value")
	}
	return nil
}

// describeOperation labels operations in Porcupine's HTML report using decoded values.
// It is shared by the models and does not affect the linearizability result.
func describeOperation(input, output interface{}) string {
	in, out := input.(ModelInput), output.(ModelOutput)
	request, _ := json.Marshal(in.Value)
	response, _ := json.Marshal(out.Value)
	return fmt.Sprintf("%s(%s) → %s %s", in.Function, request, out.Outcome, response)
}
