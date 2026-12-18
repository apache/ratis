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
	"strings"
	"testing"
)

func TestInvalidHistories(t *testing.T) {
	tests := []string{
		`{}`,
		`{"version":1,"model":"counter","initial":0,"operations":[]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok"}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":2,"return":1,"outcome":"ok","output":0}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"outcome":"ok","output":0}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"typo","call":1,"return":2,"outcome":"ok","output":0}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"typo"}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"unknown","output":0}]}`,
		`{"version":1,"model":"counter","initial":0,"operations":[{"id":1,"function":"query","input":null,"call":1,"return":2,"outcome":"ok","output":0},{"id":1,"function":"query","input":null,"call":3,"return":4,"outcome":"ok","output":0}]}`,
	}
	for _, input := range tests {
		t.Run(input, func(t *testing.T) {
			var h History
			if err := json.Unmarshal([]byte(input), &h); err != nil {
				t.Fatal(err)
			}
			if _, _, err := h.normalize(); err == nil {
				t.Fatal("accepted malformed history")
			}
		})
	}
}

func TestOperationMetadataShowsCallIDValue(t *testing.T) {
	id := int64(42)
	description := describeOperationMetadata(Operation{CallID: &id})
	if !strings.Contains(description, "callId=42") {
		t.Fatalf("%s", description)
	}
}
