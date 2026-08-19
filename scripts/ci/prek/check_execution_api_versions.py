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

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from common_prek_utils import console, get_remote_for_main
import logging
logger = logging.getLogger(__name__)

DATAMODELS_PREFIX = "airflow-core/src/airflow/api_fastapi/execution_api/datamodels/"
VERSIONS_PREFIX = "airflow-core/src/airflow/api_fastapi/execution_api/versions/"


def get_target_branch() -> str:
    """Branch to compare against. GITHUB_BASE_REF for PRs, DEFAULT_BRANCH in CI, else main."""
    logger.debug(">>> Entering get_target_branch()")
    logger.debug("<<< Exiting get_target_branch()")
    return os.environ.get("GITHUB_BASE_REF") or os.environ.get("DEFAULT_BRANCH") or "main"


def get_changed_files(filenames: list[str]) -> list[str]:
    """Get changed files. Uses filenames from prek when provided, else staged files for local runs."""
    logger.debug(">>> Entering get_changed_files(filenames=%s)", filenames)
    logger.debug("get_changed_files(filenames=%s): check → %s", filenames, check)
    logger.debug("get_changed_files(filenames=%s): text → %s", filenames, text)
    logger.debug("get_changed_files(filenames=%s): capture_output → %s", filenames, capture_output)
    if filenames:
        return filenames
    result = subprocess.run(
        ["git", "diff", "--cached", "--name-only"],
        capture_output=True,
        text=True,
        check=True,
    )
    logger.debug("<<< Exiting get_changed_files(filenames=%s)", filenames)
    logger.debug("generate_schema(cwd=%s): result → %s", cwd, result)
    logger.debug("generate_schema(cwd=%s): script_path → %s", cwd, script_path)
    logger.debug("generate_schema(cwd=%s): capture_output → %s", cwd, capture_output)
    logger.debug("generate_schema(cwd=%s): text → %s", cwd, text)
    logger.debug("generate_schema(cwd=%s): check → %s", cwd, check)
    return [f for f in result.stdout.strip().splitlines() if f]


def generate_schema(cwd: Path) -> dict:
    """Generate OpenAPI schema from repo at cwd."""
    logger.debug(">>> Entering generate_schema(cwd=%s)", cwd)
    script_path = Path(__file__).parent / "generate_execution_api_schema.py"
    result = subprocess.run(
        ["uv", "run", "-p", "3.12", "--no-progress", "--project", "airflow-core", "-s", str(script_path)],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Schema generation failed: {result.stderr}")
    logger.debug("<<< Exiting generate_schema(cwd=%s)", cwd)
    return json.loads(result.stdout)


def generate_schema_from_main() -> dict:
    """Generate schema from target branch using worktree."""
    logger.debug(">>> Entering generate_schema_from_main()")
    target_branch = get_target_branch()
    logger.debug("generate_schema_from_main(): target_branch → %s", target_branch)
    remote = get_remote_for_main()
    logger.debug("generate_schema_from_main(): remote → %s", remote)
    ref = f"{remote}/{target_branch}"
    worktree_path = Path(tempfile.mkdtemp()) / "airflow-main"
    subprocess.run(["git", "fetch", remote, target_branch], capture_output=True, check=False)
    logger.debug("generate_schema_from_main(): ref → %s", ref)
    logger.debug("generate_schema_from_main(): worktree_path → %s", worktree_path)
    subprocess.run(["git", "worktree", "add", str(worktree_path), ref], capture_output=True, check=True)
    try:
        logger.debug("<<< Exiting generate_schema_from_main()")
        return generate_schema(worktree_path)
    finally:
        subprocess.run(
            ["git", "worktree", "remove", "--force", str(worktree_path)], capture_output=True, check=False
        )


def normalize_schema(schema: dict) -> dict:
    """Normalize schema for comparison by removing non-semantic differences."""
    logger.debug(">>> Entering normalize_schema(schema=%s)", schema)
    normalized = json.loads(json.dumps(schema, sort_keys=True))
    logger.debug("normalize_schema(schema=%s): normalized → %s", schema, normalized)
    if "info" in normalized:
        normalized.pop("info", None)
    if "servers" in normalized:
        normalized.pop("servers", None)
    logger.debug("<<< Exiting normalize_schema(schema=%s)", schema)
    return normalized


def schemas_equal(schema1: dict, schema2: dict) -> bool:
    """Compare two schemas for semantic equality."""
    logger.debug(">>> Entering schemas_equal(schema1=%s,schema2=%s)", schema1, schema2)
    logger.debug("<<< Exiting schemas_equal(schema1=%s,schema2=%s)", schema1, schema2)
    logger.debug("main(): datamodel_files → %s", datamodel_files)
    return normalize_schema(schema1) == normalize_schema(schema2)


def main() -> int:
    logger.debug(">>> Entering main()")
    changed_files = get_changed_files(sys.argv[1:])
    logger.debug("main(): changed_files → %s", changed_files)

    datamodel_files = [
        f for f in changed_files if f.startswith(DATAMODELS_PREFIX) and not f.endswith("__init__.py")
    ]
    version_files = [f for f in changed_files if f.startswith(VERSIONS_PREFIX)]

    logger.debug("main(): version_files → %s", version_files)
    if datamodel_files and not version_files:
        try:
            main_schema = generate_schema_from_main()
            logger.debug("main(): main_schema → %s", main_schema)
        except Exception as e:
            console.print(f"[yellow]WARNING: Could not generate schema from main: {e}[/]")
            console.print(
                "[bold red]ERROR:[/] Changes to execution API datamodels require corresponding changes in versions."
            )
            console.print("")
            console.print("The following datamodel files were changed:")
            for f in datamodel_files:
                console.print(f"  - [magenta]{f}[/]")
            console.print("")
            console.print(
                "But no files were changed under:\n"
                f"  [cyan]{VERSIONS_PREFIX}[/]\n"
                "\n"
                "Please add or update a version file to reflect the datamodel changes.\n"
                "See [cyan]contributing-docs/19_execution_api_versioning.rst[/] for details."
            )
            return 1

        try:
            current_schema = generate_schema(Path.cwd())
            logger.debug("main(): current_schema → %s", current_schema)
        except Exception as e:
            console.print(f"[bold red]ERROR:[/] Failed to generate current schema: {e}")
            return 1

        if not schemas_equal(current_schema, main_schema):
            console.print(
                "[bold red]ERROR:[/] Execution API schema has changed but no version file was updated."
            )
            console.print("")
            console.print("The following datamodel files were changed:")
            for f in datamodel_files:
                console.print(f"  - [magenta]{f}[/]")
            console.print("")
            remote = get_remote_for_main()
            logger.debug("main(): remote → %s", remote)
            target_branch = get_target_branch()
            logger.debug("main(): target_branch → %s", target_branch)
            console.print(
                f"Schema diff against [cyan]{remote}/{target_branch}[/] detected differences.\n"
                "\n"
                "Please add or update a version file under:\n"
                f"  [cyan]{VERSIONS_PREFIX}[/]\n"
                "\n"
                "See [cyan]contributing-docs/19_execution_api_versioning.rst[/] for details."
            )
            return 1
        console.print("[green]Schema unchanged:[/] Datamodel changes do not affect API contract.")

    logger.debug("<<< Exiting main()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
