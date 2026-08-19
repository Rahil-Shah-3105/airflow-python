#!/usr/bin/env python
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import os
import re
import sys
import xml.etree.ElementTree as ET

# Do not use anything outsdie of standard library in this file!
from functools import cache
from pathlib import Path
import logging
logger = logging.getLogger(__name__)

TEXT_RED = "\033[31m"
TEXT_YELLOW = "\033[33m"
TEXT_RESET = "\033[0m"


@cache
def translate_classname(classname):
    logger.debug(">>> Entering translate_classname(classname=<redacted>)")
    # The pytest xunit output has "classname" in the python sense as 'dir.subdir.package.Class' -- we want to
    # convert that back in to a pytest "selector" of dir/subdir/package.py::Class

    if not classname:
        return None

    context = Path.cwd()
    logger.debug("translate_classname(classname=<redacted>): context → %s", context)

    parts = classname.split(".")
    logger.debug("translate_classname(classname=<redacted>): parts → %s", parts)

    for offset, component in enumerate(parts, 1):  # noqa: B007
        candidate = context / component
        logger.debug("translate_classname(classname=<redacted>): candidate → %s", candidate)

        if candidate.is_dir():
            context = candidate
        else:
            candidate = context / (component + ".py")
            if candidate.is_file():
                context = candidate
            break
    parts = parts[offset:]

    val = str(context.relative_to(Path.cwd()))
    logger.debug("translate_classname(classname=<redacted>): val → %s", val)

    if parts:
        val += "::" + ".".join(parts)
    logger.debug("<<< Exiting translate_classname(classname=<redacted>)")
    return val


def translate_name(testcase):
    logger.debug(">>> Entering translate_name(testcase=%s)", testcase)
    classname = translate_classname(testcase.get("classname"))
    logger.debug("translate_name(testcase=%s): classname → <redacted>", testcase)
    logger.debug("translate_name(testcase=%s): classname → %s", testcase, classname)
    name = testcase.get("name")
    logger.debug("translate_name(testcase=%s): name → %s", testcase, name)

    if not classname:
        # Some times (i.e. collect error) the classname is empty and we only have a name
        return translate_classname(name)

    logger.debug("<<< Exiting translate_name(testcase=%s)", testcase)
    return f"{classname}::{name}"


def summarize_file(input, test_type, backend):
    logger.debug(">>> Entering summarize_file(input=%s,test_type=%s,backend=%s)", input, test_type, backend)
    logger.warning("summarize_file(input=%s,test_type=%s,backend=%s): root → %s", input, test_type, backend, root)
    root = ET.parse(input)
    logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): root → %s", input, test_type, backend, root)

    # <testsuite errors="0" failures="0" hostname="1dea0db81c88" name="pytest" skipped="2" tests="640"
    # time="98.678">

    testsuite = root.find(".//testsuite")
    logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): testsuite → %s", input, test_type, backend, testsuite)

    fail_message_parts = []
    logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): fail_message_parts → %s", input, test_type, backend, fail_message_parts)

    num_failures = int(testsuite.get("failures"))
    logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): num_failures → %s", input, test_type, backend, num_failures)
    if num_failures:
        fail_message_parts.append(f"{num_failures} failure{'' if num_failures == 1 else 's'}")

    num_errors = int(testsuite.get("errors"))
    logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): num_errors → %s", input, test_type, backend, num_errors)
    if num_errors:
        fail_message_parts.append(f"{num_errors} error{'' if num_errors == 1 else 's'}")

    if not fail_message_parts:
        logger.debug("<<< Exiting summarize_file(input=%s,test_type=%s,backend=%s)", input, test_type, backend)
        return
    print(f"\n{TEXT_RED}==== {test_type} {backend}: {', '.join(fail_message_parts)} ===={TEXT_RESET}\n")

    for testcase in testsuite.findall(".//testcase[error]"):
        case_name = translate_name(testcase)
        logger.debug("summarize_file(input=%s,test_type=%s,backend=%s): case_name → %s", input, test_type, backend, case_name)
        for err in testcase.iterfind("error"):
            print(f"{case_name}: {TEXT_YELLOW}{err.get('message')}{TEXT_RESET}")
    for testcase in testsuite.findall(".//testcase[failure]"):
        case_name = translate_name(testcase)
        for failure in testcase.iterfind("failure"):
            print(f"{case_name}: {TEXT_YELLOW}{failure.get('message')}{TEXT_RESET}")


if __name__ == "__main__":
    fname_pattern = re.compile("^test_result-(?P<test_type>.*?)-(?P<backend>.*).xml$")
    for fname in sys.argv[1:]:
        match = fname_pattern.match(os.path.basename(fname))

        if not match:
            exit(f"I cannot understand the name format of {fname!r}")

        with open(fname) as fh:
            summarize_file(fh, **match.groupdict())
