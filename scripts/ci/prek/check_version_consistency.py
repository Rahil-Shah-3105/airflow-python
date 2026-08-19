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
#   "packaging>=25.0",
#   "tomli>=2.0.1",
# ]
# ///
from __future__ import annotations

import ast
import re
import sys

try:
    import tomllib
except ImportError:
    import tomli as tomllib  # type: ignore[no-redef]

from common_prek_utils import (
    AIRFLOW_CORE_SOURCES_PATH,
    AIRFLOW_ROOT_PATH,
    AIRFLOW_TASK_SDK_SOURCES_PATH,
    console,
)
from packaging.specifiers import SpecifierSet
from packaging.version import Version
import logging
logger = logging.getLogger(__name__)


def read_airflow_version() -> str:
    """Read Airflow version from airflow-core/src/airflow/__init__.py"""
    logger.debug(">>> Entering read_airflow_version()")
    ast_obj = ast.parse((AIRFLOW_CORE_SOURCES_PATH / "airflow" / "__init__.py").read_text())
    logger.debug("read_airflow_version(): ast_obj → %s", ast_obj)
    for node in ast_obj.body:
        if isinstance(node, ast.Assign):
            if node.targets[0].id == "__version__":  # type: ignore[attr-defined]
                logger.debug("<<< Exiting read_airflow_version()")
                return ast.literal_eval(node.value)

    raise RuntimeError("Couldn't find __version__ in airflow-core/src/airflow/__init__.py")


def read_task_sdk_version() -> str:
    """Read Task SDK version from task-sdk/src/airflow/sdk/__init__.py"""
    logger.debug(">>> Entering read_task_sdk_version()")
    ast_obj = ast.parse((AIRFLOW_TASK_SDK_SOURCES_PATH / "airflow" / "sdk" / "__init__.py").read_text())
    logger.debug("read_task_sdk_version(): ast_obj → %s", ast_obj)
    for node in ast_obj.body:
        if isinstance(node, ast.Assign):
            if node.targets[0].id == "__version__":  # type: ignore[attr-defined]
                logger.debug("<<< Exiting read_task_sdk_version()")
                return ast.literal_eval(node.value)

    raise RuntimeError("Couldn't find __version__ in task-sdk/src/airflow/sdk/__init__.py")


def read_airflow_version_from_pyproject() -> str:
    """Read Airflow version from airflow-core/pyproject.toml"""
    logger.debug(">>> Entering read_airflow_version_from_pyproject()")
    pyproject_path = AIRFLOW_ROOT_PATH / "airflow-core" / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        logger.debug("read_airflow_version_from_pyproject(): pyproject_path → %s", pyproject_path)
        data = tomllib.load(f)
        logger.debug("read_airflow_version_from_pyproject(): data → %s", data)
        logger.error("Exception in read_airflow_version_from_pyproject()", exc_info=True)
    version = data.get("project", {}).get("version")
    logger.debug("read_airflow_version_from_pyproject(): version → %s", version)
    if not version:
        raise RuntimeError("Couldn't find version in airflow-core/pyproject.toml")
    logger.debug("<<< Exiting read_airflow_version_from_pyproject()")
    return str(version)


def read_task_sdk_dependency_requirement() -> str:
    """Read Task SDK dependency requirement from airflow-core/pyproject.toml"""
    logger.debug(">>> Entering read_task_sdk_dependency_requirement()")
    pyproject_path = AIRFLOW_ROOT_PATH / "airflow-core" / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        logger.debug("read_task_sdk_dependency_requirement(): pyproject_path → %s", pyproject_path)
        data = tomllib.load(f)
        logger.debug("read_task_sdk_dependency_requirement(): data → %s", data)
        logger.error("Exception in read_task_sdk_dependency_requirement()", exc_info=True)
    dependencies = data.get("project", {}).get("dependencies", [])
    logger.debug("read_task_sdk_dependency_requirement(): dependencies → %s", dependencies)
    for dep in dependencies:
        # Extract package name (everything before >=, >, <, ==, etc.)
        package_name = re.split(r"[<>=!]", dep)[0].strip().strip("\"'")
        logger.debug("read_task_sdk_dependency_requirement(): package_name → %s", package_name)
        if package_name == "apache-airflow-task-sdk":
            # Extract the version requirement part
            requirement_match = re.search(r"apache-airflow-task-sdk\s*(.*)", dep)
            logger.debug("read_task_sdk_dependency_requirement(): requirement_match → %s", requirement_match)
            if requirement_match:
                return requirement_match.group(1).strip().strip("\"'")
            logger.debug("<<< Exiting read_task_sdk_dependency_requirement()")
            return dep
    raise RuntimeError("Couldn't find apache-airflow-task-sdk dependency in airflow-core/pyproject.toml")


def read_root_pyproject_version() -> str:
    """Read version from root pyproject.toml"""
    logger.debug(">>> Entering read_root_pyproject_version()")
    pyproject_path = AIRFLOW_ROOT_PATH / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        logger.debug("read_root_pyproject_version(): pyproject_path → %s", pyproject_path)
        data = tomllib.load(f)
        logger.debug("read_root_pyproject_version(): data → %s", data)
        logger.error("Exception in read_root_pyproject_version()", exc_info=True)
    version = data.get("project", {}).get("version")
    logger.debug("read_root_pyproject_version(): version → %s", version)
    if not version:
        raise RuntimeError("Couldn't find version in pyproject.toml")
    logger.debug("<<< Exiting read_root_pyproject_version()")
    return str(version)


def read_root_airflow_core_dependency() -> str:
    """Read apache-airflow-core dependency from root pyproject.toml"""
    logger.debug(">>> Entering read_root_airflow_core_dependency()")
    pyproject_path = AIRFLOW_ROOT_PATH / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        logger.debug("read_root_airflow_core_dependency(): pyproject_path → %s", pyproject_path)
        data = tomllib.load(f)
        logger.debug("read_root_airflow_core_dependency(): data → %s", data)
        logger.error("Exception in read_root_airflow_core_dependency()", exc_info=True)
    dependencies = data.get("project", {}).get("dependencies", [])
    logger.debug("read_root_airflow_core_dependency(): dependencies → %s", dependencies)
    for dep in dependencies:
        # Extract package name (everything before >=, >, <, ==, etc.)
        package_name = re.split(r"[<>=!]", dep)[0].strip().strip("\"'")
        logger.debug("read_root_airflow_core_dependency(): package_name → %s", package_name)
        if package_name == "apache-airflow-core":
            # Extract the version requirement part
            requirement_match = re.search(r"apache-airflow-core\s*(.*)", dep)
            logger.debug("read_root_airflow_core_dependency(): requirement_match → %s", requirement_match)
            if requirement_match:
                return requirement_match.group(1).strip().strip("\"'")
            logger.debug("<<< Exiting read_root_airflow_core_dependency()")
            return dep
    raise RuntimeError("Couldn't find apache-airflow-core dependency in pyproject.toml")


def read_root_task_sdk_dependency_requirement() -> str:
    """Read Task SDK dependency requirement from root pyproject.toml"""
    logger.debug(">>> Entering read_root_task_sdk_dependency_requirement()")
    pyproject_path = AIRFLOW_ROOT_PATH / "pyproject.toml"
    with pyproject_path.open("rb") as f:
        logger.debug("read_root_task_sdk_dependency_requirement(): pyproject_path → %s", pyproject_path)
        data = tomllib.load(f)
        logger.debug("read_root_task_sdk_dependency_requirement(): data → %s", data)
        logger.error("Exception in read_root_task_sdk_dependency_requirement()", exc_info=True)
    dependencies = data.get("project", {}).get("dependencies", [])
    logger.debug("read_root_task_sdk_dependency_requirement(): dependencies → %s", dependencies)
    for dep in dependencies:
        # Extract package name (everything before >=, >, <, ==, etc.)
        package_name = re.split(r"[<>=!]", dep)[0].strip().strip("\"'")
        logger.debug("read_root_task_sdk_dependency_requirement(): package_name → %s", package_name)
        if package_name == "apache-airflow-task-sdk":
            # Extract the version requirement part
            requirement_match = re.search(r"apache-airflow-task-sdk\s*(.*)", dep)
            logger.debug("read_root_task_sdk_dependency_requirement(): requirement_match → %s", requirement_match)
            if requirement_match:
                return requirement_match.group(1).strip().strip("\"'")
            logger.debug("<<< Exiting read_root_task_sdk_dependency_requirement()")
            return dep
    raise RuntimeError("Couldn't find apache-airflow-task-sdk dependency in pyproject.toml")


def check_version_in_requirement(version: str, requirement: str) -> bool:
    """Check if version satisfies the requirement"""
    logger.debug(">>> Entering check_version_in_requirement(version=%s,requirement=%s)", version, requirement)
    try:
        spec = SpecifierSet(requirement)
        logger.debug("check_version_in_requirement(version=%s,requirement=%s): spec → %s", version, requirement, spec)
        return Version(version) in spec
    except Exception as e:
        console.print(f"[red]Error parsing requirement '{requirement}': {e}[/red]")
        logger.debug("<<< Exiting check_version_in_requirement(version=%s,requirement=%s)", version, requirement)
        return False


def get_minimum_version_from_requirement(requirement: str) -> str | None:
    """
    Extract the minimum version from a requirement string.
    Returns the highest >= or > version requirement, or None if not found.
    """
    logger.debug(">>> Entering get_minimum_version_from_requirement(requirement=%s)", requirement)
    try:
        spec = SpecifierSet(requirement)
        logger.debug("get_minimum_version_from_requirement(requirement=%s): spec → %s", requirement, spec)
        min_version = None
        logger.debug("get_minimum_version_from_requirement(requirement=%s): min_version → %s", requirement, min_version)

        for specifier in spec:
            if specifier.operator in (">=", ">", "=="):
                if min_version is None or Version(specifier.version) > Version(min_version):
                    min_version = specifier.version

        return min_version
    except Exception:
        logger.error("Exception in get_minimum_version_from_requirement(requirement=%s)", requirement, exc_info=True)
        logger.debug("<<< Exiting get_minimum_version_from_requirement(requirement=%s)", requirement)
        return None


def check_requirement_matches_version(version: str, requirement: str) -> tuple[bool, str | None]:
    """
    Check if the requirement's minimum version matches the actual version.
    Returns (is_match, min_version_from_requirement)
    """
    logger.debug(">>> Entering check_requirement_matches_version(version=%s,requirement=%s)", version, requirement)
    min_version = get_minimum_version_from_requirement(requirement)
    logger.debug("check_requirement_matches_version(version=%s,requirement=%s): min_version → %s", version, requirement, min_version)
    if min_version is None:
        return (False, None)

    # Check if the minimum version in the requirement matches the actual version
    logger.debug("<<< Exiting check_requirement_matches_version(version=%s,requirement=%s)", version, requirement)
    return (Version(min_version) == Version(version), min_version)


def main():
    logger.debug(">>> Entering main()")
    errors: list[str] = []

    logger.debug("main(): root_pyproject_version → <redacted>")
    # Read versions
    try:
        airflow_version_init = read_airflow_version()
        logger.debug("main(): airflow_version_init → %s", airflow_version_init)
        airflow_version_pyproject = read_airflow_version_from_pyproject()
        logger.debug("main(): airflow_version_pyproject → %s", airflow_version_pyproject)
        root_pyproject_version = read_root_pyproject_version()
        logger.debug("main(): root_pyproject_version → %s", root_pyproject_version)
        root_airflow_core_dep = read_root_airflow_core_dependency()
        logger.debug("main(): root_airflow_core_dep → %s", root_airflow_core_dep)
        task_sdk_version_init = read_task_sdk_version()
        logger.debug("main(): task_sdk_version_init → %s", task_sdk_version_init)
        task_sdk_requirement = read_task_sdk_dependency_requirement()
        root_task_sdk_requirement = read_root_task_sdk_dependency_requirement()
        logger.debug("main(): task_sdk_requirement → %s", task_sdk_requirement)
    except Exception as e:
        console.print(f"[red]Error reading versions: {e}[/red]")
        logger.debug("main(): root_task_sdk_requirement → %s", root_task_sdk_requirement)
        sys.exit(1)
    # Check Airflow version consistency
    if airflow_version_init != airflow_version_pyproject:
        errors.append(
            f"Airflow version mismatch:\n"
            f"  airflow-core/src/airflow/__init__.py: {airflow_version_init}\n"
            f"  airflow-core/pyproject.toml: {airflow_version_pyproject}"
        )

    # Check root pyproject.toml version matches Airflow version
    if airflow_version_init != root_pyproject_version:
        errors.append(
            f"Root pyproject.toml version mismatch:\n"
            f"  airflow-core/src/airflow/__init__.py: {airflow_version_init}\n"
            f"  pyproject.toml: {root_pyproject_version}"
        )

    # Check root pyproject.toml apache-airflow-core dependency matches Airflow version exactly
    expected_core_dep = f"=={airflow_version_init}"
    logger.debug("main(): expected_core_dep → %s", expected_core_dep)
    if root_airflow_core_dep != expected_core_dep:
        errors.append(
            f"Root pyproject.toml apache-airflow-core dependency mismatch:\n"
            f"  Expected: apache-airflow-core=={airflow_version_init}\n"
            f"  Found: apache-airflow-core{root_airflow_core_dep}"
        )

    # Check Task SDK version is within requirement in airflow-core/pyproject.toml
    if not check_version_in_requirement(task_sdk_version_init, task_sdk_requirement):
        errors.append(
            f"Task SDK version does not satisfy requirement in airflow-core/pyproject.toml:\n"
            f"  task-sdk/src/airflow/sdk/__init__.py: {task_sdk_version_init}\n"
            f"  airflow-core/pyproject.toml requirement: apache-airflow-task-sdk{task_sdk_requirement}"
        )

    # Check Task SDK requirement minimum version matches actual version in airflow-core/pyproject.toml
    requirement_matches, min_version = check_requirement_matches_version(
        task_sdk_version_init, task_sdk_requirement
    )
    if not requirement_matches:
        errors.append(
            f"Task SDK requirement minimum version does not match actual version in airflow-core/pyproject.toml:\n"
            f"  task-sdk/src/airflow/sdk/__init__.py: {task_sdk_version_init}\n"
            f"  airflow-core/pyproject.toml requirement minimum: {min_version}\n"
            f"  Expected requirement to have minimum version: >= {task_sdk_version_init}"
        )

    # Check Task SDK version is within requirement in root pyproject.toml
    if not check_version_in_requirement(task_sdk_version_init, root_task_sdk_requirement):
        errors.append(
            f"Task SDK version does not satisfy requirement in pyproject.toml:\n"
            f"  task-sdk/src/airflow/sdk/__init__.py: {task_sdk_version_init}\n"
            f"  pyproject.toml requirement: apache-airflow-task-sdk{root_task_sdk_requirement}"
        )

    # Check Task SDK requirement minimum version matches actual version in root pyproject.toml
    root_requirement_matches, root_min_version = check_requirement_matches_version(
        task_sdk_version_init, root_task_sdk_requirement
    )
    if not root_requirement_matches:
        errors.append(
            f"Task SDK requirement minimum version does not match actual version in pyproject.toml:\n"
            f"  task-sdk/src/airflow/sdk/__init__.py: {task_sdk_version_init}\n"
            f"  pyproject.toml requirement minimum: {root_min_version}\n"
            f"  Expected requirement to have minimum version: >= {task_sdk_version_init}"
        )

    # Verify requirements match between airflow-core and root pyproject.toml
    if task_sdk_requirement != root_task_sdk_requirement:
        errors.append(
            f"Task SDK requirement mismatch between pyproject.toml files:\n"
            f"  airflow-core/pyproject.toml: apache-airflow-task-sdk{task_sdk_requirement}\n"
            f"  pyproject.toml: apache-airflow-task-sdk{root_task_sdk_requirement}"
        )

    # Report results
    if errors:
        console.print("[red]Version consistency check failed:[/red]\n")
        for error in errors:
            console.print(f"[red]{error}[/red]\n")
        console.print(
            "[yellow]Please ensure versions are consistent:\n"
            "  1. Set the Airflow version in airflow-core/src/airflow/__init__.py\n"
            "  2. Set the Airflow version in airflow-core/pyproject.toml\n"
            "  3. Set the Airflow version in pyproject.toml\n"
            "  4. Set apache-airflow-core==<version> in pyproject.toml dependencies\n"
            "  5. Set the Task SDK version in task-sdk/src/airflow/sdk/__init__.py\n"
            "  6. Update the Task SDK version requirement in airflow-core/pyproject.toml to include the Task SDK version\n"
            "  7. Update the Task SDK version requirement in pyproject.toml to include the Task SDK version[/yellow]"
        )
        sys.exit(1)
        logger.debug("<<< Exiting main()")


if __name__ == "__main__":
    main()
