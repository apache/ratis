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

import contextlib
import io
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

import verify_results


class VerifyResultsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.classname = "example.TestWorkload"
        self.required = {self.classname: ("testRead", "testWrite")}

    def write_report(self, cases, classname=None):
        classname = classname or self.classname
        suite = ET.Element("testsuite")
        for method, status in cases:
            case = ET.SubElement(suite, "testcase", {"classname": classname, "name": method})
            if status:
                ET.SubElement(case, status)
        path = self.directory / f"TEST-{classname}.xml"
        ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)
        return path

    def write_pom(self, selections):
        project = ET.Element("project", {"xmlns": "http://maven.apache.org/POM/4.0.0"})
        profiles = ET.SubElement(project, "profiles")
        for profile_id, selection in selections.items():
            profile = ET.SubElement(profiles, "profile")
            ET.SubElement(profile, "id").text = profile_id
            properties = ET.SubElement(profile, "properties")
            ET.SubElement(properties, "test").text = selection
        path = self.directory / "pom.xml"
        ET.ElementTree(project).write(path, encoding="utf-8", xml_declaration=True)
        return path

    def test_missing_report_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "missing"):
            verify_results.verify(self.directory, self.required)

    def test_empty_suite_is_rejected(self):
        self.write_report([])
        with self.assertRaises(ValueError):
            verify_results.verify(self.directory, self.required)

    def test_required_methods_must_all_execute(self):
        for method in ("testRead", "testWrite"):
            with self.subTest(method=method):
                self.write_report([(method, None)])
                with self.assertRaises(ValueError):
                    verify_results.verify(self.directory, self.required)

    def test_parameterized_and_plain_methods_are_accepted(self):
        self.write_report([("testRead", None), ("testWrite(int)[1]", None), ("testWrite(int)[2]", None)])
        with contextlib.redirect_stdout(io.StringIO()):
            verify_results.verify(self.directory, self.required)

    def test_similarly_named_method_cannot_replace_a_required_method(self):
        self.write_report([("testRead", None), ("testWriteSomethingElse", None)])
        with self.assertRaises(ValueError):
            verify_results.verify(self.directory, self.required)

    def test_unsuccessful_cases_are_rejected(self):
        for status in ("skipped", "failure", "error"):
            with self.subTest(status=status):
                self.write_report([("testRead", None), ("testWrite(int)[1]", None), ("testWrite(int)[2]", status)])
                with self.assertRaisesRegex(ValueError, status):
                    verify_results.verify(self.directory, self.required)

    def test_unsuccessful_additional_method_is_rejected(self):
        self.write_report([("testRead", None), ("testWrite", None), ("testAdditional", "skipped")])
        with self.assertRaisesRegex(ValueError, "skipped"):
            verify_results.verify(self.directory, self.required)

    def test_report_with_a_different_classname_is_rejected(self):
        path = self.write_report([("testRead", None), ("testWrite", None)])
        tree = ET.parse(path)
        for case in tree.getroot():
            case.set("classname", "example.TestOtherWorkload")
        tree.write(path)
        with self.assertRaises(ValueError):
            verify_results.verify(self.directory, self.required)

    def test_malformed_xml_is_rejected(self):
        path = self.write_report([])
        path.write_text("<testsuite>", encoding="utf-8")
        with self.assertRaises(ET.ParseError):
            verify_results.verify(self.directory, self.required)

    def test_class_selection_accepts_all_its_methods(self):
        self.write_report([("testAnyMethod", None)])
        with contextlib.redirect_stdout(io.StringIO()):
            verify_results.verify(self.directory, {self.classname: ()})

    def test_new_selected_class_requires_its_report(self):
        self.write_report([("testRead", None), ("testWrite", None)])
        self.required["example.TestNewWorkload"] = ()
        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(ValueError):
                verify_results.verify(self.directory, self.required)
            self.write_report([("testNewOperation", None)], classname="example.TestNewWorkload")
            verify_results.verify(self.directory, self.required)

    def test_empty_selection_is_rejected(self):
        with self.assertRaises(ValueError):
            verify_results.verify(self.directory, {})

    def test_maven_profiles_define_bounded_and_stress_selection(self):
        pom = self.write_pom({
            "robustness-tests": "example.TestFirst,\n example.TestSecond#testRead+testWrite",
            "robustness-stress": "example.TestSecond#testWrite",
        })
        self.assertEqual({"example.TestFirst": (), "example.TestSecond": ("testRead", "testWrite")},
                         verify_results.read_required_tests(pom, "bounded"))
        self.assertEqual({"example.TestSecond": ("testWrite",)},
                         verify_results.read_required_tests(pom, "stress"))

    def test_new_maven_selection_is_used_without_python_changes(self):
        pom = self.write_pom({"robustness-tests": "example.TestNewWorkload"})
        required = verify_results.read_required_tests(pom, "bounded")
        with self.assertRaises(ValueError):
            verify_results.verify(self.directory, required)
        self.write_report([("testNewOperation", None)], classname="example.TestNewWorkload")
        with contextlib.redirect_stdout(io.StringIO()):
            verify_results.verify(self.directory, required)

    def test_missing_maven_profile_is_rejected(self):
        pom = self.write_pom({"robustness-tests": "example.TestWorkload"})
        with self.assertRaises(ValueError):
            verify_results.read_required_tests(pom, "stress")

    def test_invalid_maven_selection_is_rejected(self):
        for selection in ("", "example.TestWorkload#", "example.TestWorkload#testRead+", "**/Test*.java",
                          "example.TestWorkload,example.TestWorkload"):
            with self.subTest(selection=selection):
                pom = self.write_pom({"robustness-tests": selection})
                with self.assertRaises(ValueError):
                    verify_results.read_required_tests(pom, "bounded")


if __name__ == "__main__":
    unittest.main()
