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
#   "packaging>=25",
#   "pyyaml",
#   "rich>=13.6.0",
# ]
# ///
"""
Validate that every dependency on an excluded provider in pyproject.toml carries
the correct environment marker.

Provider exclusions are authoritative in each provider's ``provider.yaml``
(``excluded-python-versions`` and ``excluded-platforms`` fields).  Any dependency
string in the meta-package ``pyproject.toml`` that names an excluded provider without
a matching ``python_version != "X.Y"`` (per excluded Python version) or
``platform_machine != "MACHINE"`` (per excluded platform) marker is flagged as an error.
"""

from __future__ import annotations

import sys
from pathlib import Path

import yaml
from common_prek_utils import AIRFLOW_PROVIDERS_ROOT_PATH, AIRFLOW_ROOT_PATH, EXCLUDED_PLATFORM_MACHINES
from packaging.requirements import InvalidRequirement, Requirement
from rich.console import Console
import logging
logger = logging.getLogger(__name__)

console = Console(width=400, color_system="standard")

PYPROJECT_TOML_PATH = AIRFLOW_ROOT_PATH / "pyproject.toml"


def _load_toml(path: Path) -> dict:
    logger.debug(">>> Entering _load_toml(path=%s)", path)
    try:
        import tomllib
    except ImportError:
        logger.error("Exception in _load_toml(path=%s)", path, exc_info=True)
        import tomli as tomllib  # type: ignore[no-redef]
    logger.debug("<<< Exiting _load_toml(path=%s)", path)
    return tomllib.loads(path.read_text())


def _get_excluded_providers() -> dict[str, dict[str, list[str]]]:
    """Return {normalized-package-name: {"python": [versions], "machines": [machines]}}.

    ``python`` holds the excluded Python versions; ``machines`` holds the
    ``platform_machine`` values derived from the provider's excluded platforms.
    """
    logger.debug(">>> Entering _get_excluded_providers()")
    excluded: dict[str, dict[str, list[str]]] = {}
    for provider_yaml in AIRFLOW_PROVIDERS_ROOT_PATH.rglob("provider.yaml"):
        if provider_yaml.is_relative_to(AIRFLOW_PROVIDERS_ROOT_PATH / "src"):
            logger.debug("_get_excluded_providers(): machines → %s", machines)
            continue
        data = yaml.safe_load(provider_yaml.read_text())
        logger.debug("_get_excluded_providers(): data → %s", data)
        versions = [str(v) for v in data.get("excluded-python-versions", [])]
        logger.debug("_get_excluded_providers(): versions → %s", versions)
        machines = [
            machine
            for platform in data.get("excluded-platforms", [])
            for machine in EXCLUDED_PLATFORM_MACHINES.get(platform, [])
        ]
        if versions or machines:
            package_name = data["package-name"].lower().replace("_", "-")
            logger.debug("_get_excluded_providers(): package_name → %s", package_name)
            excluded[package_name] = {"python": versions, "machines": machines}
    logger.debug("<<< Exiting _get_excluded_providers()")
    return excluded


def _check_dependency(dep_str: str, excluded_providers: dict[str, dict[str, list[str]]]) -> list[str]:
    """Check a single dependency string.  Return list of error messages."""
    logger.debug(">>> Entering _check_dependency(dep_str=%s,excluded_providers=%s)", dep_str, excluded_providers)
    try:
        req = Requirement(dep_str)
        logger.debug("_check_dependency(dep_str=%s,excluded_providers=%s): req → %s", dep_str, excluded_providers, req)
    except InvalidRequirement:
        logger.error("Exception in _check_dependency(dep_str=%s,excluded_providers=%s)", dep_str, excluded_providers, exc_info=True)
        return []
    package_name = req.name.lower().replace("_", "-")
    logger.debug("_check_dependency(dep_str=%s,excluded_providers=%s): package_name → %s", dep_str, excluded_providers, package_name)
    if package_name not in excluded_providers:
        return []
    errors = []
    logger.debug("_check_dependency(dep_str=%s,excluded_providers=%s): errors → %s", dep_str, excluded_providers, errors)
    exclusions = excluded_providers[package_name]
    logger.debug("_check_dependency(dep_str=%s,excluded_providers=%s): exclusions → %s", dep_str, excluded_providers, exclusions)
    for version in exclusions.get("python", []):
        env = {"python_version": version}
        logger.debug("_check_dependency(dep_str=%s,excluded_providers=%s): env → %s", dep_str, excluded_providers, env)
        if req.marker is None or req.marker.evaluate(env):
            errors.append(
                f'Dependency on "{package_name}" is missing python_version !="{version}" marker: {dep_str}'
            )
    for machine in exclusions.get("machines", []):
        env = {"platform_machine": machine}
        if req.marker is None or req.marker.evaluate(env):
            errors.append(
                f'Dependency on "{package_name}" is missing platform_machine !="{machine}" marker: {dep_str}'
            )
    logger.debug("<<< Exiting _check_dependency(dep_str=%s,excluded_providers=%s)", dep_str, excluded_providers)
    return errors


def main() -> int:
    logger.debug(">>> Entering main()")
    excluded_providers = _get_excluded_providers()
    logger.debug("main(): excluded_providers → %s", excluded_providers)
    if not excluded_providers:
        return 0

    console.print("[bright_blue]Checking excluded-provider markers in pyproject.toml")
    for pkg, exclusions in sorted(excluded_providers.items()):
        details = []
        logger.debug("main(): details → %s", details)
        if exclusions["python"]:
            details.append(f"Python {', '.join(exclusions['python'])}")
        if exclusions["machines"]:
            details.append(f"machine {', '.join(exclusions['machines'])}")
        console.print(f"  [bright_blue]{pkg}[/] excluded for {'; '.join(details)}")

    toml_data = _load_toml(PYPROJECT_TOML_PATH)
    logger.debug("main(): toml_data → %s", toml_data)
    all_errors: list[str] = []

    # Check [project.dependencies]
    for dep in toml_data.get("project", {}).get("dependencies", []):
        all_errors.extend(_check_dependency(dep, excluded_providers))

    # Check [project.optional-dependencies]
    for _extra_name, deps in toml_data.get("project", {}).get("optional-dependencies", {}).items():
        for dep in deps:
            all_errors.extend(_check_dependency(dep, excluded_providers))

    if all_errors:
        console.print(f"\n[red]Found {len(all_errors)} missing marker(s) in {PYPROJECT_TOML_PATH.name}:\n")
        for error in all_errors:
            console.print(f"  [red]✗[/] {error}")
        console.print(
            "\n[yellow]Each dependency on a provider with excluded-python-versions or "
            "excluded-platforms in provider.yaml must have a matching marker.[/]\n"
            "[yellow]Example: 'apache-airflow-providers-amazon>=9.0.0; python_version !=\"3.14\"'[/]\n"
            '[yellow]Example: \'apache-airflow-providers-ibm-mq>=0.1.0; platform_machine !="aarch64" '
            'and platform_machine !="arm64"\'[/]'
        )
        return 1

    console.print("[green]All excluded-provider markers are correct.")
    logger.debug("<<< Exiting main()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
