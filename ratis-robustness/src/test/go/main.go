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
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"time"
)

// Exit codes: 0 valid, 1 invalid, 2 inconclusive, 3 input/tool/report error.
func main() { os.Exit(run(os.Args[1:], os.Stdout)) }

type options struct {
	history string
	output  string
	timeout time.Duration
}

// parseOptions preserves options parsed before an error so run can save a report when -output is available.
func parseOptions(args []string) (options, error) {
	var opts options
	flags := flag.NewFlagSet("linearizability-checker", flag.ContinueOnError)
	var usage bytes.Buffer
	flags.SetOutput(&usage)
	flags.StringVar(&opts.history, "history", "", "path to the history JSON file (required)")
	flags.StringVar(&opts.output, "output", "", "report directory (required)")
	flags.DurationVar(&opts.timeout, "timeout", 10*time.Second, "positive checker time budget")
	if err := flags.Parse(args); err != nil {
		return opts, fmt.Errorf("%v: %s", err, usage.String())
	}
	if opts.history == "" || opts.output == "" || opts.timeout <= 0 || flags.NArg() != 0 {
		return opts, fmt.Errorf("usage: -history FILE -output DIRECTORY [-timeout 10s]; timeout must be positive")
	}
	return opts, nil
}

// Report the version linked into this binary, including a module replacement when present.
func porcupineVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, dep := range info.Deps {
		if dep.Path != "github.com/anishathalye/porcupine" {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		if dep.Version != "" && dep.Version != "(devel)" {
			return dep.Version
		}
	}
	return "unknown"
}

func run(args []string, stdout io.Writer) int {
	opts, err := parseOptions(args)
	result := Result{Version: 1, Checker: "porcupine/" + porcupineVersion(), Result: "error"}
	if prepareErr := prepareReports(&opts); prepareErr != nil {
		err = prepareErr
	} else if err == nil {
		err = checkHistory(opts, &result)
	}
	result.setError(err)
	return result.write(opts.output, stdout)
}
