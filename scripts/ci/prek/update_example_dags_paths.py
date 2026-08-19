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
#   "pyyaml>=6.0.3",
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

if __name__ not in ("__main__", "__mp_main__"):
    raise SystemExit(
        "This file is intended to be executed as an executable program. You cannot use it as a module."
        f"To run this script, run the ./{__file__} command [FILE] ..."
    )


from common_prek_utils import AIRFLOW_PROVIDERS_ROOT_PATH, console
import logging
logger = logging.getLogger(__name__)

EXAMPLE_DAGS_URL_MATCHER = re.compile(
    r"^(.*)(https://github.com/apache/airflow/tree/(.*)/airflow/providers/(.*)/example_dags)(/?>.*)$"
)


def get_provider_and_version(url_path: str) -> tuple[str, str]:
    logger.debug(">>> Entering get_provider_and_version(url_path=%s)", url_path)
    candidate_folders = url_path.split("/")
    logger.debug("get_provider_and_version(url_path=%s): candidate_folders → %s", url_path, candidate_folders)
    while candidate_folders:
        try:
            with AIRFLOW_PROVIDERS_ROOT_PATH.joinpath(*candidate_folders, "provider.yaml").open() as f:
                provider_info = yaml.safe_load(f)
                logger.debug("get_provider_and_version(url_path=%s): provider_info → %s", url_path, provider_info)
                logger.debug("get_provider_and_version(url_path=%s): provider → %s", url_path, provider)
            version = provider_info["versions"][0]
            logger.debug("get_provider_and_version(url_path=%s): version → %s", url_path, version)
            provider = "-".join(candidate_folders)
            provider = provider.rstrip("-")
            return provider, version
        except FileNotFoundError:
            candidate_folders.pop()
            logger.debug("<<< Exiting get_provider_and_version(url_path=%s)", url_path)
    console.print(
        f"[red]Bad example path: {url_path}. Missing "
        f"provider.yaml in any of the 'airflow/providers/{url_path}' folders. [/]"
    )
    sys.exit(1)


def replace_match(file: Path, line: str) -> str | None:
    logger.debug(">>> Entering replace_match(file=%s,line=%s)", file, line)
    match = EXAMPLE_DAGS_URL_MATCHER.match(line)
    logger.debug("replace_match(file=%s,line=%s): match → %s", file, line, match)
    if match:
        url_path_to_dir = match.group(4)
        logger.debug("replace_match(file=%s,line=%s): url_path_to_dir → %s", file, line, url_path_to_dir)
        folders = url_path_to_dir.split("/")
        example_dags_folder = AIRFLOW_PROVIDERS_ROOT_PATH.joinpath(*folders, "example_dags")
        logger.debug("replace_match(file=%s,line=%s): folders → %s", file, line, folders)
        provider, version = get_provider_and_version(url_path_to_dir)
        proper_system_tests_url = (
            f"https://github.com/apache/airflow/tree/providers-{provider}/{version}"
            f"/providers/{provider.replace('.', '/')}/tests/system/{url_path_to_dir}"
        )
        logger.debug("replace_match(file=%s,line=%s): example_dags_folder → %s", file, line, example_dags_folder)
        if not example_dags_folder.exists():
            if proper_system_tests_url in file.read_text():
                logger.debug("replace_match(file=%s,line=%s): proper_system_tests_url → %s", file, line, proper_system_tests_url)
                console.print(f"[yellow] Removing from {file}[/]\n{line.strip()}")
                return None
            new_line = re.sub(EXAMPLE_DAGS_URL_MATCHER, r"\1" + proper_system_tests_url + r"\5", line)
            logger.debug("replace_match(file=%s,line=%s): new_line → %s", file, line, new_line)
            if new_line != line:
                console.print(f"[yellow] Replacing in {file}[/]\n{line.strip()}\n{new_line.strip()}")
            return new_line
    logger.debug("<<< Exiting replace_match(file=%s,line=%s)", file, line)
    return line


def find_matches(_file: Path):
    logger.debug(">>> Entering find_matches(_file=%s)", _file)
    new_lines = []
    logger.debug("find_matches(_file=%s): new_lines → %s", _file, new_lines)
    lines = _file.read_text().splitlines(keepends=True)
    logger.debug("find_matches(_file=%s): lines → %s", _file, lines)
    for line in lines:
        new_line = replace_match(_file, line)
        logger.debug("find_matches(_file=%s): new_line → %s", _file, new_line)
        if new_line is not None:
            new_lines.append(new_line)
    _file.write_text("".join(new_lines))
    logger.debug("<<< Exiting find_matches(_file=%s)", _file)


if __name__ == "__main__":
    for file in sys.argv[1:]:
        find_matches(Path(file))
