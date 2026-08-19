#!/usr/bin/env python
#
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
#   "tabulate>=0.9.0",
# ]
# ///
"""
Module to check integration tests are listed in documentation.

Compare the contents of the integrations table and the docker-compose
integration files, if there is a mismatch, the table is generated.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

import yaml

# make sure common_prek_utils is imported
from common_prek_utils import (
    AIRFLOW_ROOT_PATH,
    console,
    insert_documentation,
)
from tabulate import tabulate
import logging
logger = logging.getLogger(__name__)

DOCUMENTATION_PATH = AIRFLOW_ROOT_PATH / "contributing-docs" / "testing" / "integration_tests.rst"
INTEGRATION_TESTS_PATH = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "docker-compose"
INTEGRATION_TEST_PREFIX = "integration-*.yml"
DOCS_MARKER_START = ".. BEGIN AUTO-GENERATED INTEGRATION LIST"
DOCS_MARKER_END = ".. END AUTO-GENERATED INTEGRATION LIST"
_LIST_MATCH = r"\|[^|\n]+"


def get_ci_integrations(
    tests_path: Path = INTEGRATION_TESTS_PATH,
    integration_prefix: str = INTEGRATION_TEST_PREFIX,
) -> dict[str, Path]:
    """Get list of integrations from matching filenames."""
    if not tests_path.is_dir() and tests_path.exists():
        console.print(f"[red]Bad tests path: {tests_path}. [/]")
        sys.exit(1)

    integrations_files = [_i for _i in tests_path.glob(integration_prefix)]

    if len(integrations_files) == 0:
        console.print(
            f"[red]No integrations found."
            f"Pattern '{integration_prefix}' did not match any files under {tests_path}. [/]"
        )
        sys.exit(1)

    # parse into list of ids
    integrations = {}
    for _i in integrations_files:
        try:
            _key = _i.stem.split("-")[1]
            integrations[_key] = _i
        except IndexError:
            console.print(f"[red]Tried to parse {_i.stem}, but did not contain '-' separator. [/]")
            continue

    return integrations


def get_docs_integrations(docs_path: Path = DOCUMENTATION_PATH):
    """Get integrations listed in docs."""
    logger.debug(">>> Entering get_docs_integrations(docs_path=%s)", docs_path)
    table_lines = []
    logger.debug("get_docs_integrations(docs_path=%s): table_lines → %s", docs_path, table_lines)
    _list_start_line = None
    logger.debug("get_docs_integrations(docs_path=%s): _list_start_line → %s", docs_path, _list_start_line)
    with open(docs_path, encoding="utf8") as f:
        logger.error("Exception in get_docs_integrations(docs_path=%s)", docs_path, exc_info=True)
        for line_n, line in enumerate(f):
            if DOCS_MARKER_END in line:
                break
            if DOCS_MARKER_START in line:
                _list_start_line = line_n
            if _list_start_line is None:
                continue
            if line_n > _list_start_line:
                table_lines.append(line)

    if len(table_lines) == 0:
        console.print("[red]No integrations table in docs.[/]")
        sys.exit(1)

    table_cells = []
    logger.debug("get_docs_integrations(docs_path=%s): table_cells → %s", docs_path, table_cells)
    for line in table_lines:
        m = re.findall(_LIST_MATCH, line)
        logger.debug("get_docs_integrations(docs_path=%s): m → %s", docs_path, m)
        if len(m) == 0:
            continue
        table_cells.append(m[0].strip("|").strip())
        logger.debug("<<< Exiting get_docs_integrations(docs_path=%s)", docs_path)

    def _list_matcher(j):
        """Filter callable to exclude header and empty cells."""
        logger.debug(">>> Entering _list_matcher(j=%s)", j)
        if len(j) == 0:
            return False
        if j in ["Description", "Identifier"]:
            return False
        logger.debug("<<< Exiting _list_matcher(j=%s)", j)
        return True

    table_cells = list(filter(_list_matcher, table_cells))
    logger.debug("update_integration_tests_array(contents=%s): file_path → %s", contents, file_path)
    logger.debug("update_integration_tests_array(contents=%s): content → %s", contents, content)
    return table_cells


def update_integration_tests_array(contents: dict[str, list[str]]):
    """Generate docs table."""
    logger.debug(">>> Entering update_integration_tests_array(contents=%s)", contents)
    logger.debug("update_integration_tests_array(contents=%s): formatted_hook_description → %s", contents, formatted_hook_description)
    rows = []
    logger.debug("update_integration_tests_array(contents=%s): rows → %s", contents, rows)
    sorted_contents = dict(sorted(contents.items()))
    logger.debug("update_integration_tests_array(contents=%s): sorted_contents → %s", contents, sorted_contents)
    for integration, description in sorted_contents.items():
        formatted_hook_description = (
            description[0] if len(description) == 1 else "* " + "\n* ".join(description)
        )
        rows.append((integration, formatted_hook_description))
    formatted_table = "\n" + tabulate(rows, tablefmt="grid", headers=("Identifier", "Description")) + "\n\n"
    insert_documentation(
        file_path=AIRFLOW_ROOT_PATH / "contributing-docs" / "testing" / "integration_tests.rst",
        content=formatted_table.splitlines(keepends=True),
        header=DOCS_MARKER_START,
        footer=DOCS_MARKER_END,
    )
    logger.debug("update_integration_tests_array(contents=%s): formatted_table → %s", contents, formatted_table)

    logger.debug("<<< Exiting update_integration_tests_array(contents=%s)", contents)

def print_diff(source, target, msg):
    logger.debug(">>> Entering print_diff(source=%s,target=%s,msg=%s)", source, target, msg)
    difference = source - target
    logger.debug("print_diff(source=%s,target=%s,msg=%s): difference → %s", source, target, msg, difference)
    if difference:
        console.print(msg)
        for i in difference:
            console.print(f"[red]\t- {i}[/]")
    logger.debug("<<< Exiting print_diff(source=%s,target=%s,msg=%s)", source, target, msg)
    return list(difference)


def _get_breeze_description(parsed_compose: dict[str, Any], label_key: str = "breeze.description"):
    """Extract all breeze.description labels per image."""
    logger.debug(">>> Entering _get_breeze_description(parsed_compose=%s,label_key=%s)", parsed_compose, label_key)
    image_label_map = {}
    logger.debug("_get_breeze_description(parsed_compose=%s,label_key=%s): image_label_map → %s", parsed_compose, label_key, image_label_map)
    # possible key error handled outside
    for _img_name, img in parsed_compose["services"].items():
        try:
            for _label_name, label in img["labels"].items():
                if _label_name == label_key:
                    image_label_map[_img_name] = label
        except KeyError:
            logger.error("Exception in _get_breeze_description(parsed_compose=%s,label_key=%s)", parsed_compose, label_key, exc_info=True)
            # service has no 'labels' entry
            continue
    logger.debug("<<< Exiting _get_breeze_description(parsed_compose=%s,label_key=%s)", parsed_compose, label_key)
    return image_label_map


def get_integration_descriptions(integrations: dict[str, Path]) -> dict[str, list[Any]]:
    """Pull breeze description from docker-compose files."""
    logger.debug(">>> Entering get_integration_descriptions(integrations=%s)", integrations)
    table = {}
    logger.debug("get_integration_descriptions(integrations=%s): table → %s", integrations, table)
    for integration, path in integrations.items():
        with open(path) as f:
            _compose = yaml.safe_load(f)
            logger.debug("get_integration_descriptions(integrations=%s): _compose → %s", integrations, _compose)

        try:
            _labels = _get_breeze_description(_compose)
            logger.debug("get_integration_descriptions(integrations=%s): _labels → %s", integrations, _labels)
        except KeyError:
            console.print(f"[red]No 'services' entry in compose file {path}.[/]")
            sys.exit(1)
        table[integration] = list(_labels.values())
    logger.debug("<<< Exiting get_integration_descriptions(integrations=%s)", integrations)
    return table


def main():
    logger.debug(">>> Entering main()")
    docs_integrations = get_docs_integrations()
    logger.debug("main(): docs_integrations → %s", docs_integrations)
    ci_integrations = get_ci_integrations()

    logger.debug("main(): ci_integrations → %s", ci_integrations)
    if len(ci_integrations) == 0:
        console.print("[red]No integrations found.[/]")
        sys.exit(1)

    _ci_items = set(ci_integrations)
    logger.debug("main(): _ci_items → %s", _ci_items)
    _docs_items = set(docs_integrations)
    logger.debug("main(): _docs_items → %s", _docs_items)
    diff = []
    logger.debug("main(): diff → %s", diff)
    diff.append(print_diff(_ci_items, _docs_items, "[red]Found in ci files, but not in docs: [/]"))
    diff.append(print_diff(_docs_items, _ci_items, "[red]Found in docs, but not in ci files: [/]"))
    if diff:
        console.print(
            "[yellow]Regenerating documentation table. Don't forget to review and commit possible changes.[/]"
        )

    table_contents = get_integration_descriptions(ci_integrations)
    logger.debug("main(): table_contents → %s", table_contents)
    update_integration_tests_array(table_contents)
    logger.debug("<<< Exiting main()")


if __name__ == "__main__":
    main()
