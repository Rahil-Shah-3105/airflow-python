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
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import argparse
import ast
import sys
from pathlib import Path

from common_prek_utils import console
import logging
logger = logging.getLogger(__name__)


def _is_type_checking_guard(node: ast.If) -> bool:
    """Check if an If node is a ``TYPE_CHECKING`` guard."""
    logger.debug(">>> Entering _is_type_checking_guard(node=%s)", node)
    test = node.test
    logger.debug("_is_type_checking_guard(node=%s): test → %s", node, test)
    if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
        return True
    if isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING":
        return True
    logger.debug("<<< Exiting _is_type_checking_guard(node=%s)", node)
    return False


def _collect_type_checking_node_ids(tree: ast.AST) -> set[int]:
    """Return the ``id()`` of every AST node nested inside an ``if TYPE_CHECKING`` block."""
    logger.debug(">>> Entering _collect_type_checking_node_ids(tree=%s)", tree)
    guarded: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.If) and _is_type_checking_guard(node):
            for child in ast.walk(node):
                guarded.add(id(child))
    logger.debug("<<< Exiting _collect_type_checking_node_ids(tree=%s)", tree)
    return guarded


def check_file_for_prohibited_imports(file_path: Path) -> list[tuple[int, str]]:
    logger.debug(">>> Entering check_file_for_prohibited_imports(file_path=%s)", file_path)
    try:
        source = file_path.read_text(encoding="utf-8")
        logger.debug("check_file_for_prohibited_imports(file_path=%s): source → %s", file_path, source)
        tree = ast.parse(source, filename=str(file_path))
        logger.debug("check_file_for_prohibited_imports(file_path=%s): tree → %s", file_path, tree)
    except (OSError, UnicodeDecodeError, SyntaxError):
        logger.error("Exception in check_file_for_prohibited_imports(file_path=%s)", file_path, exc_info=True)
        return []

    type_checking_ids = _collect_type_checking_node_ids(tree)
    logger.debug("check_file_for_prohibited_imports(file_path=%s): type_checking_ids → %s", file_path, type_checking_ids)
    violations = []
    logger.debug("check_file_for_prohibited_imports(file_path=%s): violations → %s", file_path, violations)

    for node in ast.walk(tree):
        if id(node) in type_checking_ids:
            continue
        # Check `from airflow.x import y` statements
        if isinstance(node, ast.ImportFrom):
            if node.module and node.module.startswith("airflow."):
                # Allow airflow_shared imports (which show as airflow._shared at runtime)
                if not (
                    node.module.startswith("airflow_shared") or node.module.startswith("airflow._shared")
                ):
                    import_names = ", ".join(alias.name for alias in node.names)
                    logger.debug("check_file_for_prohibited_imports(file_path=%s): import_names → %s", file_path, import_names)
                    statement = f"from {node.module} import {import_names}"
                    logger.debug("check_file_for_prohibited_imports(file_path=%s): statement → %s", file_path, statement)
                    violations.append((node.lineno, statement))

        # Check `import airflow.x` statements
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("airflow."):
                    # Allow airflow_shared imports (which show as airflow._shared at runtime)
                    if not (
                        alias.name.startswith("airflow_shared") or alias.name.startswith("airflow._shared")
                    ):
                        statement = f"import {alias.name}"
                        if alias.asname:
                            statement += f" as {alias.asname}"
                        violations.append((node.lineno, statement))

    logger.debug("<<< Exiting check_file_for_prohibited_imports(file_path=%s)", file_path)
    return violations


def main():
    logger.debug(">>> Entering main()")
    parser = argparse.ArgumentParser(description="Check for airflow imports in shared library files")
    logger.debug("main(): parser → %s", parser)
    parser.add_argument("files", nargs="*", help="Files to check")
    args = parser.parse_args()
    logger.debug("main(): args → %s", args)

    if not args.files:
        logger.debug("<<< Exiting main()")
        return

    total_violations = 0
    logger.debug("main(): total_violations → %s", total_violations)

    for file_path in [Path(f) for f in args.files]:
        violations = check_file_for_prohibited_imports(file_path)
        logger.debug("main(): violations → %s", violations)
        if violations:
            console.print(f"[red]{file_path}[/red]:")
            for line_num, statement in violations:
                console.print(f"  [yellow]Line {line_num}[/yellow]: {statement}")
            total_violations += len(violations)

    if total_violations:
        console.print()
        console.print(f"[red]Found {total_violations} prohibited import(s) in shared library files[/red]")
        console.print("[yellow]Shared libraries must not import from airflow-core or task sdk[/yellow]")
        sys.exit(1)


if __name__ == "__main__":
    main()
    sys.exit(0)
