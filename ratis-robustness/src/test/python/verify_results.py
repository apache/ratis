#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Verify that the robustness tests selected in Maven actually executed successfully."""

import argparse
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET


MAVEN_NAMESPACE = {"m": "http://maven.apache.org/POM/4.0.0"}
PROFILES = {"bounded": "robustness-tests", "stress": "robustness-stress"}
# Explicit class names and optional method filters match the Maven selections used by this suite.
TEST_SELECTOR = re.compile(
    r"(?P<classname>(?:[A-Za-z_$][\w$]*\.)+[A-Za-z_$][\w$]*)"
    r"(?:#(?P<methods>[A-Za-z_$][\w$]*(?:\+[A-Za-z_$][\w$]*)*))?"
)


def read_required_tests(pom, mode):
    """Read the same class and method selection that Surefire uses for this mode."""
    project = ET.parse(pom).getroot()
    profile_id = PROFILES[mode]
    profile = project.find(f"m:profiles/m:profile[m:id='{profile_id}']", MAVEN_NAMESPACE)
    if profile is None:
        raise ValueError(f"Required Maven profile is missing: {profile_id}")
    selection = profile.findtext("m:properties/m:test", default="", namespaces=MAVEN_NAMESPACE).strip()
    if not selection:
        raise ValueError(f"Maven test selection is empty: {profile_id}")
    required = {}
    for selector in selection.split(","):
        match = TEST_SELECTOR.fullmatch(selector.strip())
        if match is None:
            raise ValueError(f"Expected a fully qualified class with an optional #method+method filter: {selector}")
        classname = match.group("classname")
        if classname in required:
            raise ValueError(f"Duplicate class in Maven test selection: {classname}")
        methods = match.group("methods")
        required[classname] = tuple(methods.split("+")) if methods else ()
    return required


def verify(directory, required):
    """Require a nonempty report for each selected class and successful execution of its cases."""
    if not required:
        raise ValueError("No required tests were selected")
    for classname, methods in required.items():
        path = directory / f"TEST-{classname}.xml"
        if not path.is_file():
            raise ValueError(f"Required robustness test report is missing: {path}")
        suite = ET.parse(path).getroot()
        cases = [case for case in suite.iter("testcase") if case.get("classname") == classname]
        if not cases:
            raise ValueError(f"Required robustness test report has no cases for: {classname}")
        for case in cases:
            for status in ("skipped", "failure", "error"):
                if case.find(status) is not None:
                    test_name = f"{classname}#{case.get('name', '')}"
                    raise ValueError(f"Required robustness test did not pass ({status}): {test_name}")
        # Surefire adds signatures and invocation indices to parameterized test names.
        executed_methods = {case.get("name", "").split("(", 1)[0].split("[", 1)[0] for case in cases}
        for method in methods:
            if method not in executed_methods:
                raise ValueError(f"Required robustness test did not execute: {classname}#{method}")
        print(f"Verified {len(cases)} executed cases: {classname}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", type=Path, default=Path("target/robustness/surefire-reports"),
                        help="directory containing Maven JUnit XML reports")
    parser.add_argument("--mode", choices=PROFILES, default="bounded", help="Maven robustness selection to verify")
    args = parser.parse_args()
    try:
        pom = Path(__file__).resolve().parents[4] / "pom.xml"
        required = read_required_tests(pom, args.mode)
        verify(args.reports, required)
    except (ValueError, OSError, ET.ParseError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
