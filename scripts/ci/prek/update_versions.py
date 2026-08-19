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
# /// script
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import re
from pathlib import Path

from common_prek_utils import AIRFLOW_ROOT_PATH, read_airflow_version
import logging
logger = logging.getLogger(__name__)


def update_version(pattern: re.Pattern, v: str, file_path: Path):
    logger.debug(">>> Entering update_version(pattern=%s,v=%s,file_path=%s)", pattern, v, file_path)
    print(f"Checking {pattern} in {file_path}")
    with file_path.open("r+") as f:
        file_content = f.read()
        logger.debug("update_version(pattern=%s,v=%s,file_path=%s): file_content → %s", pattern, v, file_path, file_content)
        if not pattern.search(file_content):
            raise RuntimeError(f"Pattern {pattern!r} doesn't found in {file_path!r} file")
        new_content = pattern.sub(rf"\g<1>{v}\g<2>", file_content)
        logger.debug("update_version(pattern=%s,v=%s,file_path=%s): new_content → %s", pattern, v, file_path, new_content)
        if file_content == new_content:
            logger.debug("<<< Exiting update_version(pattern=%s,v=%s,file_path=%s)", pattern, v, file_path)
            return
        print("    Updated.")
        f.seek(0)
        f.truncate()
        f.write(new_content)


REPLACEMENTS: dict[str, list[str]] = {
    r"^(FROM apache\/airflow:).*($)": ["docker-stack-docs/docker-examples/extending/*/Dockerfile"],
    r"(apache\/airflow:)[^-]*(\-)": ["docker-stack-docs/entrypoint.rst"],
    r"(`apache/airflow:(?:slim-)?)[0-9].*?((?:-pythonX.Y)?`)": ["docker-stack-docs/README.md"],
    r"(\(Assuming Airflow version `).*(`\))": ["docker-stack-docs/README.md"],
    r"(^version = \").*(\"$)": ["pyproject.toml", "airflow-core/pyproject.toml"],
    r"(^.*\"apache-airflow-core==).*(\",$)": ["pyproject.toml"],
}


if __name__ == "__main__":
    version = read_airflow_version()
    print(f"Current version: {version}")
    for regexp, globs in REPLACEMENTS.items():
        for glob in globs:
            text_pattern = re.compile(regexp, flags=re.MULTILINE)
            files = list(AIRFLOW_ROOT_PATH.glob(glob))
            if not files:
                print(f"ERROR! No files matched on {glob}")
            for file in files:
                update_version(text_pattern, version, file)
