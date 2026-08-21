#!/usr/bin/env python3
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
# requires-python = ">=3.8"
# dependencies = [
#     "pyyaml>=6.0",
# ]
# ///

"""
This script retrieves versions from versioned doc packages built and stores them in stable.txt files.

It should be run after building docs but before saving/uploading the build artifacts.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
from pathlib import Path

import yaml
import logging
logger = logging.getLogger(__name__)


def get_airflow_version(airflow_root: Path) -> str | None:
    """Get Airflow version from airflow/__init__.py."""
    logger.debug(">>> Entering get_airflow_version(airflow_root=%s)", airflow_root)
    # Try Airflow 3.x location first
    init_file = airflow_root / "airflow-core" / "src" / "airflow" / "__init__.py"
    if not init_file.exists():
        logger.debug("get_airflow_version(airflow_root=%s): init_file → %s", airflow_root, init_file)
        # Fallback to Airflow 2.x location
        init_file = airflow_root / "airflow" / "__init__.py"

    if not init_file.exists():
        return None

    content = init_file.read_text()
    logger.debug("get_airflow_version(airflow_root=%s): content → %s", airflow_root, content)
    match = re.search(r'^__version__\s*=\s*["\']([^"\']+)["\']', content, re.MULTILINE)
    logger.debug("get_airflow_version(airflow_root=%s): match → %s", airflow_root, match)
    if match:
        return match.group(1)
    logger.debug("<<< Exiting get_airflow_version(airflow_root=%s)", airflow_root)
    return None


def get_version_from_provider_yaml(provider_yaml_path: Path) -> str | None:
    """Get version from provider.yaml file (first version in the versions list)."""
    logger.debug(">>> Entering get_version_from_provider_yaml(provider_yaml_path=%s)", provider_yaml_path)
    if not provider_yaml_path.exists():
        return None

    try:
        with open(provider_yaml_path) as f:
            logger.error("Exception in get_version_from_provider_yaml(provider_yaml_path=%s)", provider_yaml_path, exc_info=True)
            data = yaml.safe_load(f)
            if "versions" in data and len(data["versions"]) > 0:
                # versions is a list of version strings, get the first one
                return str(data["versions"][0])
    except Exception:
        pass
    logger.debug("<<< Exiting get_version_from_provider_yaml(provider_yaml_path=%s)", provider_yaml_path)
    return None


def get_helm_chart_version(chart_yaml_path: Path) -> str | None:
    """Get version from Chart.yaml file."""
    logger.debug(">>> Entering get_helm_chart_version(chart_yaml_path=%s)", chart_yaml_path)
    if not chart_yaml_path.exists():
        return None

    content = chart_yaml_path.read_text()
    logger.debug("get_helm_chart_version(chart_yaml_path=%s): content → %s", chart_yaml_path, content)
    match = re.search(r"^version:\s*(.+)$", content, re.MULTILINE)
    logger.debug("get_helm_chart_version(chart_yaml_path=%s): match → %s", chart_yaml_path, match)
    if match:
        return match.group(1).strip()
    logger.debug("<<< Exiting get_helm_chart_version(chart_yaml_path=%s)", chart_yaml_path)
    return None


def get_version_from_init_py(init_py_path: Path) -> str | None:
    """Get version from __version__ in an __init__.py file."""
    logger.debug(">>> Entering get_version_from_init_py(init_py_path=%s)", init_py_path)
    if not init_py_path.exists():
        return None

    content = init_py_path.read_text()
    logger.debug("get_version_from_init_py(init_py_path=%s): content → %s", init_py_path, content)
    match = re.search(r'^__version__\s*=\s*["\']([^"\']+)["\']', content, re.MULTILINE)
    logger.debug("get_version_from_init_py(init_py_path=%s): match → %s", init_py_path, match)
    if match:
        return match.group(1)
    logger.debug("<<< Exiting get_version_from_init_py(init_py_path=%s)", init_py_path)
    return None


def get_package_version(package_name: str, airflow_root: Path) -> str | None:
    """Get version for a package based on its type and metadata location."""
    logger.debug(">>> Entering get_package_version(package_name=%s,airflow_root=%s)", package_name, airflow_root)
    if package_name == "apache-airflow":
        return get_airflow_version(airflow_root)

    if package_name == "apache-airflow-ctl":
        return get_version_from_init_py(airflow_root / "airflow-ctl" / "src" / "airflowctl" / "__init__.py")

    if package_name == "task-sdk":
        return get_version_from_init_py(airflow_root / "task-sdk" / "src" / "airflow" / "sdk" / "__init__.py")

    if package_name == "helm-chart":
        chart_yaml = airflow_root / "chart" / "Chart.yaml"
        logger.debug("get_package_version(package_name=%s,airflow_root=%s): chart_yaml → %s", package_name, airflow_root, chart_yaml)
        return get_helm_chart_version(chart_yaml)

    if package_name.startswith("apache-airflow-providers-"):
        # Get provider version from provider.yaml
        provider_short_name = package_name.replace("apache-airflow-providers-", "").replace("-", "/")
        logger.debug("get_package_version(package_name=%s,airflow_root=%s): provider_short_name → %s", package_name, airflow_root, provider_short_name)

        # Try Airflow 3.x location first (providers/{provider}/provider.yaml)
        provider_yaml = airflow_root / "providers" / provider_short_name / "provider.yaml"
        version = get_version_from_provider_yaml(provider_yaml)
        logger.debug("get_package_version(package_name=%s,airflow_root=%s): version → %s", package_name, airflow_root, version)
        logger.debug("get_package_version(package_name=%s,airflow_root=%s): provider_yaml → %s", package_name, airflow_root, provider_yaml)
        if version:
            return version

        # Fallback to Airflow 2.x location (airflow/providers/{provider}/provider.yaml)
        provider_yaml = airflow_root / "airflow" / "providers" / provider_short_name / "provider.yaml"
        return get_version_from_provider_yaml(provider_yaml)

    print(f"Unknown package type: {package_name}")
    logger.debug("<<< Exiting get_package_version(package_name=%s,airflow_root=%s)", package_name, airflow_root)
    return None


def main() -> int:
    """Main function to process all documentation packages."""
    logger.debug(">>> Entering main()")
    # Get configuration from environment or defaults
    docs_build_dir = Path(os.environ.get("DOCS_BUILD_DIR", "generated/_build/docs"))
    logger.debug("main(): docs_build_dir → %s", docs_build_dir)
    airflow_root = Path(os.environ.get("AIRFLOW_ROOT", os.getcwd()))
    logger.debug("main(): airflow_root → %s", airflow_root)

    # Change to airflow root directory
    os.chdir(airflow_root)

    print("=" * 42)
    print("Storing stable versions for built docs")
    print("=" * 42)

    # Check if docs build directory exists
    if not docs_build_dir.exists():
        print(f"Error: Docs build directory not found at {docs_build_dir}")
        # Try alternate location for Airflow 2 compatibility
        alt_docs_dir = Path("docs/_build/docs")
        logger.debug("main(): alt_docs_dir → %s", alt_docs_dir)
        if alt_docs_dir.exists():
            docs_build_dir = alt_docs_dir
            print(f"Found alternate location at {docs_build_dir}")
        else:
            print("No docs build directory found, exiting")
            return 1

    # Non-versioned packages to skip
    non_versioned_packages = {"apache-airflow-providers", "docker-stack"}
    logger.debug("main(): non_versioned_packages → %s", non_versioned_packages)

    stable_files_created = []
    logger.debug("main(): stable_files_created → %s", stable_files_created)

    # Process each package in the docs build directory
    for package_dir in sorted(docs_build_dir.iterdir()):
        if not package_dir.is_dir():
            continue

        package_name = package_dir.name
        logger.debug("main(): package_name → %s", package_name)

        # Skip non-versioned packages
        if package_name in non_versioned_packages:
            print(f"Skipping non-versioned package: {package_name}")
            continue

        # Check if this package has a stable directory (indicating it's versioned)
        stable_dir = package_dir / "stable"
        if not stable_dir.exists() or not stable_dir.is_dir():
            logger.debug("main(): stable_dir → %s", stable_dir)
            print(f"Skipping non-versioned package (no stable dir): {package_name}")
            continue

        print(f"Processing versioned package: {package_name}")

        # Get the version for this package
        version = get_package_version(package_name, airflow_root)
        logger.debug("main(): version → %s", version)

        if not version:
            print(f"  Warning: Could not determine version for {package_name}, skipping")
            continue

        print(f"  Version: {version}")

        # Create stable.txt file
        stable_file = package_dir / "stable.txt"
        stable_file.write_text(version + "\n")
        logger.debug("main(): stable_file → %s", stable_file)
        print(f"  Created: {stable_file}")
        stable_files_created.append((package_name, version))

        # Also create a version-specific copy of the stable docs
        version_dir = package_dir / version
        logger.debug("main(): version_dir → %s", version_dir)
        if not version_dir.exists():
            print(f"  Copying stable docs to versioned directory: {version_dir}")
            shutil.copytree(stable_dir, version_dir)
        else:
            print(f"  Version directory already exists: {version_dir}")

    print()
    print("=" * 42)
    print("Stable version files created successfully")
    print("=" * 42)
    print()

    if stable_files_created:
        print("Summary of stable.txt files:")
        for package_name, version in stable_files_created:
            print(f"  {package_name}: {version}")
    else:
        print("No stable.txt files created")

    print()
    print("Done!")

    logger.debug("<<< Exiting main()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
