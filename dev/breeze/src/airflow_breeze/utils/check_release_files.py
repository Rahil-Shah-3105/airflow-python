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

import itertools
import re
from pathlib import Path

from airflow_breeze.utils.console import get_console
import logging
logger = logging.getLogger(__name__)

# Must satisfy the `[tool.uv] required-version` floor in the root pyproject.toml
# that gets COPY'd into the PMC image. Kept in lockstep with that floor by the
# `sync-uv-min-version-markers` prek hook.
_PROVIDERS_DOCKER_UV_MIN_VERSION = "0.11.8"  # sync-uv-min-version

PROVIDERS_DOCKER = f"""\
FROM ghcr.io/apache/airflow/main/ci/python3.10
RUN cd airflow-core; uv sync --no-sources

# Install providers with providers pre-releases allowed
COPY pyproject.toml .
# The CI image may ship an older uv than the copied pyproject.toml's
# `[tool.uv] required-version` floor; `uv pip install` would then refuse with
# a version-pin error. Upgrade uv first so the install step works regardless
# of when the CI image was last rebuilt.
RUN pip install --upgrade 'uv>={_PROVIDERS_DOCKER_UV_MIN_VERSION}'
{{}}
"""

AIRFLOW_DOCKER = """\
FROM python:3.10

RUN pip install "apache-airflow=={}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-{}/constraints-3.10.txt"

"""

TASK_SDK_DOCKER = """\
FROM python:3.10

RUN pip install "apache-airflow-task-sdk=={}" "apache-airflow-core=={}" "apache-airflow=={}"\
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-{}/constraints-3.10.txt"

"""

AIRFLOW_CTL_DOCKER = """\
FROM python:3.10

# Install airflow-ctl
RUN pip install "apache-airflow-ctl=={}"

"""

PYTHON_CLIENT_DOCKER = """\
FROM python:3.10

# Install python-client
RUN pip install "apache-airflow-client=={}"

"""


def get_packages(packages_file: Path) -> list[tuple[str, str]]:
    """Read packages from packages.txt file."""
    logger.debug(">>> Entering get_packages(packages_file=%s)", packages_file)
    try:
        content = packages_file.read_text()
        logger.debug("get_packages(packages_file=%s): content → %s", packages_file, content)
    except FileNotFoundError:
        logger.error("Exception in get_packages(packages_file=%s)", packages_file, exc_info=True)
        raise SystemExit(f"List of packages to check is empty. Please add packages to `{packages_file}`")

    if not content:
        raise SystemExit(f"List of packages to check is empty. Please add packages to `{packages_file}`")

    # e.g. https://pypi.org/project/apache-airflow-providers-airbyte/3.1.0rc1/
    packages = []
    logger.debug("get_packages(packages_file=%s): packages → %s", packages_file, packages)
    for line in content.splitlines():
        if line:
            _, name, version = line.rstrip("/").rsplit("/", 2)
            packages.append((name, version))

    logger.debug("<<< Exiting get_packages(packages_file=%s)", packages_file)
    return packages


def create_docker(txt: str, output_file: Path, release_type: str):
    """Generate Dockerfile for testing installation."""
    logger.debug(">>> Entering create_docker(txt=%s,output_file=%s,release_type=%s)", txt, output_file, release_type)
    output_file.write_text(txt)

    console = get_console()
    logger.debug("create_docker(txt=%s,output_file=%s,release_type=%s): console → %s", txt, output_file, release_type, console)
    console.print("\n[bold]To check installation run:[/bold]")
    if release_type == "python-client":
        command = (
            '--entrypoint "bash" local/airflow "-c" "python -c '
            "'import airflow_client.client; print(airflow_client.client.__version__)'\""
        )
    elif release_type == "airflow-ctl":
        command = '--entrypoint "airflowctl" local/airflow --help'
    else:
        command = '--entrypoint "airflow" local/airflow info'
    console.print(
        f"""\
        docker build -f {output_file} --tag local/airflow .
        docker run --rm {command}
        docker image rm local/airflow
        """
    )
    logger.debug("<<< Exiting create_docker(txt=%s,output_file=%s,release_type=%s)", txt, output_file, release_type)


def check_providers(files: list[str], release_date: str, packages: list[tuple[str, str]]) -> list[str]:
    """Check if all expected provider files are present."""
    logger.debug(">>> Entering check_providers(files=%s,release_date=%s,packages=%s)", files, release_date, packages)
    logger.debug("check_providers(files=%s,release_date=%s,packages=%s): expected_files → %s", files, release_date, packages, expected_files)
    logger.debug("check_providers(files=%s,release_date=%s,packages=%s): missing_list → %s", files, release_date, packages, missing_list)
    console = get_console()
    logger.debug("check_providers(files=%s,release_date=%s,packages=%s): console → %s", files, release_date, packages, console)
    console.print("Checking providers from packages.txt:\n")
    missing_list = []
    expected_files = expand_name_variations(
        [
            f"apache_airflow_providers-{release_date}-source.tar.gz",
        ]
    )
    missing_list.extend(check_all_files(expected_files=expected_files, actual_files=files))
    for name, version_raw in packages:
        console.print(f"Checking {name} {version_raw}")
        version = strip_rc_suffix(version_raw)
        logger.debug("check_providers(files=%s,release_date=%s,packages=%s): version → %s", files, release_date, packages, version)
        expected_files = expand_name_variations(
            [
                f"{name.replace('-', '_')}-{version}.tar.gz",
                f"{name.replace('-', '_')}-{version}-py3-none-any.whl",
            ]
        )

        missing_list.extend(check_all_files(expected_files=expected_files, actual_files=files))

    logger.debug("<<< Exiting check_providers(files=%s,release_date=%s,packages=%s)", files, release_date, packages)
    return missing_list


def strip_rc_suffix(version: str) -> str:
    """Remove rc suffix from version string."""
    logger.debug(">>> Entering strip_rc_suffix(version=%s)", version)
    logger.debug("<<< Exiting strip_rc_suffix(version=%s)", version)
    return re.sub(r"rc\d+$", "", version)


def print_status(file: str, is_found: bool):
    """Print status of a file check."""
    logger.debug(">>> Entering print_status(file=%s,is_found=%s)", file, is_found)
    console = get_console()
    logger.debug("print_status(file=%s,is_found=%s): console → %s", file, is_found, console)
    color, status = ("green", "OK") if is_found else ("red", "MISSING")
    console.print(f"    - {file}: [{color}]{status}[/{color}]")
    logger.debug("<<< Exiting print_status(file=%s,is_found=%s)", file, is_found)


def check_all_files(actual_files: list[str], expected_files: list[str]) -> list[str]:
    """Check if all expected files are in actual files list."""
    logger.debug(">>> Entering check_all_files(actual_files=%s,expected_files=%s)", actual_files, expected_files)
    missing_list = []
    logger.debug("check_all_files(actual_files=%s,expected_files=%s): missing_list → %s", actual_files, expected_files, missing_list)
    for file in expected_files:
        is_found = file in actual_files
        logger.debug("check_all_files(actual_files=%s,expected_files=%s): is_found → %s", actual_files, expected_files, is_found)
        if not is_found:
            missing_list.append(file)
        print_status(file=file, is_found=is_found)
    logger.debug("<<< Exiting check_all_files(actual_files=%s,expected_files=%s)", actual_files, expected_files)
    return missing_list


def check_airflow_release(files: list[str], version: str) -> list[str]:
    """Check if all expected Airflow release files are present."""
    logger.debug(">>> Entering check_airflow_release(files=%s,version=%s)", files, version)
    console = get_console()
    logger.debug("check_airflow_release(files=%s,version=%s): console → %s", files, version, console)
    console.print(f"Checking airflow release for version {version}:\n")
    version = strip_rc_suffix(version)
    logger.debug("check_airflow_release(files=%s,version=%s): version → %s", files, version, version)

    expected_files = expand_name_variations(
    logger.debug("check_airflow_release(files=%s,version=%s): expected_files → %s", files, version, expected_files)
        [
            f"apache_airflow-{version}.tar.gz",
            f"apache_airflow-{version}-source.tar.gz",
            f"apache_airflow-{version}-py3-none-any.whl",
            f"apache_airflow_core-{version}.tar.gz",
            f"apache_airflow_core-{version}-py3-none-any.whl",
        ]
    )
    logger.debug("<<< Exiting check_airflow_release(files=%s,version=%s)", files, version)
    return check_all_files(expected_files=expected_files, actual_files=files)


def check_task_sdk_release(files: list[str], version: str) -> list[str]:
    """Check if all expected task-sdk release files are present."""
    logger.debug(">>> Entering check_task_sdk_release(files=%s,version=%s)", files, version)
    console = get_console()
    logger.debug("check_task_sdk_release(files=%s,version=%s): console → %s", files, version, console)
    console.print(f"Checking task-sdk release for version {version}:\n")
    version = strip_rc_suffix(version)
    logger.debug("check_task_sdk_release(files=%s,version=%s): version → %s", files, version, version)

    expected_files = expand_name_variations(
    logger.debug("check_task_sdk_release(files=%s,version=%s): expected_files → %s", files, version, expected_files)
        [
            f"apache_airflow_task_sdk-{version}.tar.gz",
            f"apache_airflow_task_sdk-{version}-py3-none-any.whl",
        ]
    )
    logger.debug("<<< Exiting check_task_sdk_release(files=%s,version=%s)", files, version)
    return check_all_files(expected_files=expected_files, actual_files=files)


def expand_name_variations(files: list[str]) -> list[str]:
    """Expand file names to include signature and checksum variations."""
    logger.debug(">>> Entering expand_name_variations(files=%s)", files)
    logger.debug("<<< Exiting expand_name_variations(files=%s)", files)
    return sorted(base + suffix for base, suffix in itertools.product(files, ["", ".asc", ".sha512"]))


def check_airflow_ctl_release(files: list[str], version: str) -> list[str]:
    """Check if all expected airflow-ctl release files are present."""
    logger.debug(">>> Entering check_airflow_ctl_release(files=%s,version=%s)", files, version)
    console = get_console()
    logger.debug("check_airflow_ctl_release(files=%s,version=%s): console → %s", files, version, console)
    console.print(f"Checking airflow-ctl release for version {version}:\n")
    version = strip_rc_suffix(version)
    logger.debug("check_airflow_ctl_release(files=%s,version=%s): version → %s", files, version, version)

    expected_files = expand_name_variations(
    logger.debug("check_airflow_ctl_release(files=%s,version=%s): expected_files → %s", files, version, expected_files)
        [
            f"apache_airflow_ctl-{version}-source.tar.gz",
            f"apache_airflow_ctl-{version}.tar.gz",
            f"apache_airflow_ctl-{version}-py3-none-any.whl",
        ]
    )
    logger.debug("<<< Exiting check_airflow_ctl_release(files=%s,version=%s)", files, version)
    return check_all_files(expected_files=expected_files, actual_files=files)


def check_python_client_release(files: list[str], version: str) -> list[str]:
    """Check if all expected python-client release files are present."""
    logger.debug(">>> Entering check_python_client_release(files=%s,version=%s)", files, version)
    console = get_console()
    logger.debug("check_python_client_release(files=%s,version=%s): console → %s", files, version, console)
    console.print(f"Checking python-client release for version {version}:\n")
    version = strip_rc_suffix(version)
    logger.debug("check_python_client_release(files=%s,version=%s): version → %s", files, version, version)

    expected_files = expand_name_variations(
    logger.debug("check_python_client_release(files=%s,version=%s): expected_files → %s", files, version, expected_files)
        [
            f"apache_airflow_python_client-{version}-source.tar.gz",
            f"apache_airflow_client-{version}.tar.gz",
            f"apache_airflow_client-{version}-py3-none-any.whl",
        ]
    )
    logger.debug("<<< Exiting check_python_client_release(files=%s,version=%s)", files, version)
    return check_all_files(expected_files=expected_files, actual_files=files)


def warn_of_missing_files(files: list[str], directory: str):
    """Print warning message for missing files."""
    logger.debug(">>> Entering warn_of_missing_files(files=%s,directory=%s)", files, directory)
    console = get_console()
    logger.debug("warn_of_missing_files(files=%s,directory=%s): console → %s", files, directory, console)
    console.print(
        f"[red]Check failed. Here are the files we expected but did not find in {directory}:[/red]\n"
    )

    for file in files:
        logger.debug("<<< Exiting warn_of_missing_files(files=%s,directory=%s)", files, directory)
        console.print(f"    - [red]{file}[/red]")
