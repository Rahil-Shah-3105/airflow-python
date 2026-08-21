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

import functools
import importlib
import inspect
import itertools
import json
import os
import pathlib
import platform
import subprocess
import sys
import textwrap
import warnings
from collections import Counter
from collections.abc import Callable, Iterable
from enum import Enum
from functools import cache
from typing import Any

import jsonschema
import yaml
from in_container_utils import (
    AIRFLOW_CORE_SOURCES_PATH,
    AIRFLOW_PROVIDERS_PATH,
    AIRFLOW_ROOT_PATH,
)
from jsonpath_ng.ext import parse
from rich.console import Console
from tabulate import tabulate

from airflow.cli.commands.info_command import Architecture
from airflow.exceptions import AirflowOptionalProviderFeatureException, AirflowProviderDeprecationWarning
from airflow.providers_manager import ProvidersManager

# check_provider_conn_fields lives in scripts/ci/prek/ which is not on sys.path when
# this script runs inside Breeze; resolve it relative to this file.
sys.path.insert(0, str(pathlib.Path(__file__).parent.parent / "ci" / "prek"))
from check_provider_conn_fields import check_conn_fields_for_entry
import logging
logger = logging.getLogger(__name__)

# Those are deprecated modules that contain removed Hooks/Sensors/Operators that we left in the code
# so that users can get a very specific error message when they try to use them.

DEPRECATED_MODULES = [
    "airflow.providers.apache.hdfs.sensors.hdfs",
    "airflow.providers.apache.hdfs.hooks.hdfs",
    "airflow.providers.tabular.hooks.tabular",
    "airflow.providers.yandex.hooks.yandexcloud_dataproc",
    "airflow.providers.yandex.operators.yandexcloud_dataproc",
]

KNOWN_DEPRECATED_CLASSES = [
    "airflow.providers.google.cloud.links.dataproc.DataprocLink",
    "airflow.providers.google.cloud.operators.automl.AutoMLTablesListColumnSpecsOperator",
    "airflow.providers.google.cloud.operators.automl.AutoMLTablesListTableSpecsOperator",
    "airflow.providers.google.cloud.operators.automl.AutoMLTablesUpdateDatasetOperator",
    "airflow.providers.google.cloud.operators.automl.AutoMLDeployModelOperator",
    "airflow.providers.amazon.aws.hooks.kinesis.FirehoseHook",
]

# AbstractToolset subclasses that are internal implementation detail -- auto-applied by
# a provider's own runtime rather than constructed by users -- and are intentionally not
# part of the registry's public "toolsets" module category, so they are exempt from
# check_all_provider_classes_are_registered's registration requirement. Contrast with
# e.g. LoggingToolset, which is documented in the toolsets how-to guide and is registered.
INTERNAL_UNREGISTERED_TOOLSET_CLASSES = {
    # Wraps a toolset with per-step result caching for durable execution; applied
    # automatically by AgentOperator, not part of the public toolsets how-to guide.
    "airflow.providers.common.ai.durable.caching_toolset.CachingToolset",
}

if __name__ != "__main__":
    raise SystemExit(
        "This file is intended to be executed as an executable program. You cannot use it as a module."
    )

PROVIDER_DATA_SCHEMA_PATH = AIRFLOW_CORE_SOURCES_PATH.joinpath("airflow", "provider.yaml.schema.json")
PROVIDER_ISSUE_TEMPLATE_PATH = AIRFLOW_ROOT_PATH.joinpath(
    ".github", "ISSUE_TEMPLATE", "1-airflow_bug_report.yml"
)
CORE_INTEGRATIONS = ["SQL", "Local"]

errors: list[str] = []

console = Console(width=400, color_system="standard")
# you need to enable warnings for all deprecations - needed by importlib library to show deprecations
if os.environ.get("PYTHONWARNINGS") != "default":
    console.print(
        "[red]Error: PYTHONWARNINGS not set[/]\n"
        "You must set `PYTHONWARNINGS=default` environment variable to run this script"
    )
    sys.exit(1)

suspended_providers: set[str] = set()
suspended_logos: set[str] = set()
suspended_integrations: set[str] = set()


def sync_dependencies_without_dev() -> None:
    """
    Run uv sync --no-dev to strip development dependencies.

    This ensures validation runs in an environment closer to production,
    which helps detect cases where providers have unhandled optional
    cross-provider dependencies.
    """
    logger.debug(">>> Entering sync_dependencies_without_dev()")
    logger.debug("sync_dependencies_without_dev(): check → %s", check)
    logger.debug("sync_dependencies_without_dev(): text → %s", text)
    logger.debug("sync_dependencies_without_dev(): capture_output → %s", capture_output)
    logger.debug("sync_dependencies_without_dev(): cwd → %s", cwd)
    logger.debug("sync_dependencies_without_dev(): result → %s", result)
    console.print("[magenta]Running uv sync --no-dev to strip development dependencies...[/]")
    result = subprocess.run(
        ["uv", "sync", "--no-dev", "--all-packages", "--no-python-downloads", "--no-managed-python"],
        capture_output=True,
        text=True,
        cwd=AIRFLOW_ROOT_PATH,
        check=False,
    )
    if result.returncode != 0:
        console.print(f"[red]Failed to remove dev dependencies: {result.stderr}[/]")
        sys.exit(1)

    console.print("[green]Successfully synchronized without dev dependencies[/]")
    if result.stdout:
        console.print(result.stdout)
        logger.debug("<<< Exiting sync_dependencies_without_dev()")


def _filepath_to_module(filepath: pathlib.Path | str) -> str:
    logger.debug(">>> Entering _filepath_to_module(filepath=%s)", filepath)
    if isinstance(filepath, str):
        filepath = pathlib.Path(filepath)
        logger.debug("_filepath_to_module(filepath=%s): filepath → %s", filepath, filepath)
    if filepath.name == "provider.yaml":
        filepath = filepath.parent
    filepath = filepath.resolve()
    for parent in filepath.parents:
        if parent.name == "src":
            break
    else:
        if filepath.is_relative_to(AIRFLOW_PROVIDERS_PATH.resolve()):
            p = filepath.relative_to(AIRFLOW_PROVIDERS_PATH.resolve()).with_suffix("")
            logger.debug("_filepath_to_module(filepath=%s): p → %s", filepath, p)
            return "airflow.providers." + p.as_posix().replace("/", ".")
        raise ValueError(f"The file {filepath} does no have `src` in the path")
    p = filepath.relative_to(parent).with_suffix("")
    logger.debug("<<< Exiting _filepath_to_module(filepath=%s)", filepath)
    return p.as_posix().replace("/", ".")


@cache
def _load_schema() -> dict[str, Any]:
    logger.debug(">>> Entering _load_schema()")
    logger.debug("_load_schema(): content → %s", content)
    with PROVIDER_DATA_SCHEMA_PATH.open() as schema_file:
        logger.error("Exception in _load_schema()", exc_info=True)
        content = json.load(schema_file)
    logger.debug("<<< Exiting _load_schema()")
    return content


def _load_package_data(package_paths: Iterable[str]):
    logger.debug(">>> Entering _load_package_data(package_paths=%s)", package_paths)
    result = {}
    logger.debug("_load_package_data(package_paths=%s): result → %s", package_paths, result)
    schema = _load_schema()
    logger.debug("_load_package_data(package_paths=%s): schema → %s", package_paths, schema)
    for provider_yaml_path in package_paths:
        with open(provider_yaml_path) as yaml_file:
            logger.error("Exception in _load_package_data(package_paths=%s): %s", package_paths, str(ex), exc_info=True)
            provider = yaml.safe_load(yaml_file)
            logger.debug("_load_package_data(package_paths=%s): provider → %s", package_paths, provider)
        rel_path = pathlib.Path(provider_yaml_path).relative_to(AIRFLOW_ROOT_PATH).as_posix()
        try:
            logger.debug("_load_package_data(package_paths=%s): rel_path → %s", package_paths, rel_path)
            jsonschema.validate(provider, schema=schema)
        except jsonschema.ValidationError as ex:
            msg = f"Unable to parse: {provider_yaml_path}. Original error {type(ex).__name__}: {ex}"
            logger.debug("_load_package_data(package_paths=%s): msg → %s", package_paths, msg)
            raise RuntimeError(msg)
        if not provider["state"] == "suspended":
            result[rel_path] = provider
        else:
            suspended_providers.add(provider["package-name"])
            for integration in provider["integrations"]:
                suspended_integrations.add(integration["integration-name"])
                if "logo" in integration:
                    suspended_logos.add(integration["logo"])
    logger.debug("<<< Exiting _load_package_data(package_paths=%s)", package_paths)
    logger.debug("get_all_integration_names(yaml_files=%s): all_integrations → %s", yaml_files, all_integrations)
    return result


def get_all_integration_names(yaml_files) -> list[str]:
    logger.debug(">>> Entering get_all_integration_names(yaml_files=%s)", yaml_files)
    all_integrations = [
        i["integration-name"] for f in yaml_files.values() if "integrations" in f for i in f["integrations"]
    ]
    all_integrations += ["Local"]
    logger.debug("<<< Exiting get_all_integration_names(yaml_files=%s)", yaml_files)
    return all_integrations


def assert_sets_equal(
    set1: set[str],
    set_name_1: str,
    set2: set[str],
    set_name_2: str,
    allow_extra_in_set2=False,
    extra_message: str = "",
):
    try:
        difference1 = set1.difference(set2)
    except TypeError as e:
        raise AssertionError(f"invalid type when attempting set difference: {e}")
    except AttributeError as e:
        raise AssertionError(f"first argument does not support set difference: {e}")

    try:
        difference2 = set2.difference(set1)
    except TypeError as e:
        raise AssertionError(f"invalid type when attempting set difference: {e}")
    except AttributeError as e:
        raise AssertionError(f"second argument does not support set difference: {e}")

    if difference1 or (difference2 and not allow_extra_in_set2):
        lines = []
        lines.append(f" Left set:{set_name_1}")
        lines.append(f" Right set:{set_name_2}")
        if difference1:
            lines.append("    Items in the left set but not the right:")
            for item in sorted(difference1):
                lines.append(f"       {item!r}")
        if difference2 and not allow_extra_in_set2:
            lines.append("    Items in the right set but not the left:")
            for item in sorted(difference2):
                lines.append(f"       {item!r}")

        standard_msg = "\n".join(lines)
        if extra_message:
            standard_msg += f"\n{extra_message}"
        raise AssertionError(standard_msg)


class ObjectType(Enum):
    MODULE = "module"
    CLASS = "class"


def check_if_object_exist(
    object_name: str, resource_type: str, yaml_file_path: str, object_type: ObjectType
) -> int:
    num_errors = 0
    try:
        if object_type == ObjectType.CLASS:
            module_name, class_name = object_name.rsplit(".", maxsplit=1)
            with warnings.catch_warnings(record=True) as w:
                the_class = getattr(importlib.import_module(module_name), class_name)
            for warn in w:
                if warn.category == AirflowProviderDeprecationWarning:
                    if object_name in KNOWN_DEPRECATED_CLASSES:
                        console.print(
                            f"[yellow]The {object_name} class is deprecated and we know about it. "
                            f"It should be removed in the future."
                        )
                        continue
                    errors.append(
                        f"The `{class_name}` class in {resource_type} list in {yaml_file_path} "
                        f"is deprecated with this message: '{warn.message}'.\n"
                        f"[yellow]How to fix it[/]: Please remove it from provider.yaml and replace with "
                        f"the new class."
                    )
                    num_errors += 1
            if the_class and inspect.isclass(the_class):
                return num_errors
        elif object_type == ObjectType.MODULE:
            with warnings.catch_warnings(record=True) as w:
                module = importlib.import_module(object_name)
            for warn in w:
                if warn.category == AirflowProviderDeprecationWarning:
                    errors.append(
                        f"The `{object_name}` module in {resource_type} list in {yaml_file_path} "
                        f"is deprecated with this message: '{warn.message}'.\n"
                        f"[yellow]How to fix it[/]: Please remove it from provider.yaml and replace it "
                        f"with the new module. If you see warnings in classes - fix the classes so that "
                        f"they are not raising Deprecation Warnings when module is imported."
                    )
                    num_errors += 1
            if inspect.ismodule(module):
                return num_errors
        else:
            raise RuntimeError(f"Wrong enum {object_type}???")
    except AirflowOptionalProviderFeatureException as e:
        console.print(f"[yellow]Skipping {object_name} check as it is optional feature[/]:", e)
    except Exception as e:
        errors.append(
            f"The `{object_name}` object in {resource_type} list in {yaml_file_path} does not exist "
            f"or is not a {object_type.value}: {e}"
        )
        num_errors += 1
    else:
        errors.append(
            f"The `{object_name}` object in {resource_type} list in {yaml_file_path} does not exist "
            f"or is not a {object_type.value}."
        )
        num_errors += 1
    return num_errors


def check_if_objects_exist_and_belong_to_package(
    object_names: set[str],
    provider_package: str,
    yaml_file_path: str,
    resource_type: str,
    object_type: ObjectType,
) -> int:
    num_errors = 0
    for object_name in object_names:
        if os.environ.get("VERBOSE"):
            console.print(
                f"[bright_blue]Checking if {object_name} of {resource_type} "
                f"in {yaml_file_path} is {object_type.value} and belongs to {provider_package} package"
            )
        if not object_name.startswith(provider_package):
            errors.append(
                f"The `{object_name}` object in {resource_type} list in {yaml_file_path} does not start"
                f" with the expected {provider_package}."
            )
            num_errors += 1
        num_errors += check_if_object_exist(object_name, resource_type, yaml_file_path, object_type)
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): package_dir → %s", provider_data, resource_type, yaml_file_path, package_dir)
    return num_errors


def parse_module_data(provider_data, resource_type, yaml_file_path):
    logger.debug(">>> Entering parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s)", provider_data, resource_type, yaml_file_path)
    provider_dir = pathlib.Path(yaml_file_path).parent
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): provider_dir → %s", provider_data, resource_type, yaml_file_path, provider_dir)
    package_dir = AIRFLOW_ROOT_PATH.joinpath(provider_dir)
    py_files = itertools.chain(
        package_dir.glob(f"**/{resource_type}/*.py"),
        package_dir.glob(f"{resource_type}/*.py"),
        package_dir.glob(f"**/{resource_type}/**/*.py"),
        package_dir.glob(f"{resource_type}/**/*.py"),
    )
    module = _filepath_to_module(yaml_file_path)
    expected_modules = {
        _filepath_to_module(f)
        for f in py_files
        if f.name != "__init__.py" and f"{module.replace('.', '/')}/tests/" not in f.as_posix()
    }
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): py_files → %s", provider_data, resource_type, yaml_file_path, py_files)
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): module → %s", provider_data, resource_type, yaml_file_path, module)
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): expected_modules → %s", provider_data, resource_type, yaml_file_path, expected_modules)
    resource_data = provider_data.get(resource_type, [])
    logger.debug("parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s): resource_data → %s", provider_data, resource_type, yaml_file_path, resource_data)
    logger.debug("<<< Exiting parse_module_data(provider_data=%s,resource_type=%s,yaml_file_path=%s)", provider_data, resource_type, yaml_file_path)
    return expected_modules, _filepath_to_module(provider_dir), resource_data


def run_check(title: str):
    logger.debug(">>> Entering run_check(title=%s)", title)
    def inner(func: Callable[..., tuple[int, int]]):
        logger.debug(">>> Entering inner(func=%s)", func)
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            logger.debug(">>> Entering wrapper()")
            console.print(f"\n[magenta]Starting check:[/] {title}\n")
            check_num, error_num = func(*args, **kwargs)
            console.print(
                f"\n[magenta]Finished check:[/] Found {error_num} "
                f"error{'' if error_num == 1 else 's'} in {check_num} "
                f"checked items\n"
            )
            logger.debug("<<< Exiting wrapper()")
            return check_num, error_num

        return wrapper

    return inner


@run_check("Checking integration duplicates")
def check_integration_duplicates(yaml_files: dict[str, dict]) -> tuple[int, int]:
    """Integration names must be globally unique."""
    logger.debug(">>> Entering check_integration_duplicates(yaml_files=%s)", yaml_files)
    num_errors = 0
    logger.debug("check_integration_duplicates(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    all_integrations = get_all_integration_names(yaml_files)
    logger.debug("check_integration_duplicates(yaml_files=%s): all_integrations → %s", yaml_files, all_integrations)
    num_integrations = len(all_integrations)
    logger.debug("check_integration_duplicates(yaml_files=%s): num_integrations → %s", yaml_files, num_integrations)
    duplicates = [(k, v) for (k, v) in Counter(all_integrations).items() if v > 1]

    logger.debug("check_integration_duplicates(yaml_files=%s): duplicates → %s", yaml_files, duplicates)
    if duplicates:
        console.print(
            "Duplicate integration names found. Integration names must be globally unique. "
            "Please delete duplicates."
        )
        errors.append(tabulate(duplicates, headers=["Integration name", "Number of occurrences"]))
        num_errors += 1
    logger.debug("<<< Exiting check_integration_duplicates(yaml_files=%s)", yaml_files)
    return num_integrations, num_errors


@run_check("Checking completeness of list of {sensors, hooks, operators, triggers, bundles, toolsets}")
def check_correctness_of_list_of_sensors_operators_hook_trigger_modules(
    yaml_files: dict[str, dict],
) -> tuple[int, int]:
    num_errors = 0
    num_modules = 0
    for (yaml_file_path, provider_data), resource_type in itertools.product(
        yaml_files.items(), ["sensors", "operators", "hooks", "triggers", "bundles", "toolsets"]
    ):
        expected_modules, provider_package, resource_data = parse_module_data(
            provider_data, resource_type, yaml_file_path
        )
        expected_modules = {module for module in expected_modules if module not in DEPRECATED_MODULES}
        current_modules = {str(i) for r in resource_data for i in r.get("python-modules", [])}
        num_modules += len(current_modules)
        num_errors += check_if_objects_exist_and_belong_to_package(
            current_modules, provider_package, yaml_file_path, resource_type, ObjectType.MODULE
        )
        try:
            package_name = _filepath_to_module(yaml_file_path)
            assert_sets_equal(
                set(expected_modules),
                f"Found list of {resource_type} modules in provider package: {package_name}",
                set(current_modules),
                f"Currently configured list of {resource_type} modules in {yaml_file_path}",
                extra_message="[yellow]Additional check[/]: If there are deprecated modules in the list,"
                "please add them to DEPRECATED_MODULES in "
                f"{pathlib.Path(__file__).relative_to(AIRFLOW_ROOT_PATH)}",
            )
        except AssertionError as ex:
            nested_error = textwrap.indent(str(ex), "  ")
            errors.append(
                f"Incorrect content of key '{resource_type}/python-modules' "
                f"in file: {yaml_file_path}\n{nested_error}"
            )
            num_errors += 1
    return num_modules, num_errors


@run_check("Checking for duplicates in list of {sensors, hooks, operators, triggers, bundles, toolsets}")
def check_duplicates_in_integrations_names_of_hooks_sensors_operators(
    yaml_files: dict[str, dict],
) -> tuple[int, int]:
    num_errors = 0
    num_integrations = 0
    for (yaml_file_path, provider_data), resource_type in itertools.product(
        yaml_files.items(), ["sensors", "operators", "hooks", "triggers", "bundles", "toolsets"]
    ):
        resource_data = provider_data.get(resource_type, [])
        count_integrations = Counter(r.get("integration-name", "") for r in resource_data)
        num_integrations += len(count_integrations)
        for integration, count in count_integrations.items():
            if count > 1:
                errors.append(
                    f"Duplicated content of '{resource_type}/integration-name/{integration}' "
                    f"in file: {yaml_file_path}"
                )
                num_errors += 1
    return num_integrations, num_errors


@run_check("Checking completeness of list of transfers")
def check_completeness_of_list_of_transfers(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_completeness_of_list_of_transfers(yaml_files=%s)", yaml_files)
    resource_type = "transfers"
    logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): resource_type → %s", yaml_files, resource_type)
    num_errors = 0
    num_transfers = 0
    logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): num_transfers → %s", yaml_files, num_transfers)
    for yaml_file_path, provider_data in yaml_files.items():
        expected_modules, provider_package, resource_data = parse_module_data(
            provider_data, resource_type, yaml_file_path
        )
        expected_modules = {module for module in expected_modules if module not in DEPRECATED_MODULES}
        logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): expected_modules → %s", yaml_files, expected_modules)
        current_modules = {r.get("python-module") for r in resource_data}
        logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): current_modules → %s", yaml_files, current_modules)
        num_transfers += len(current_modules)
        num_errors += check_if_objects_exist_and_belong_to_package(
            current_modules, provider_package, yaml_file_path, resource_type, ObjectType.MODULE
        )
        try:
            assert_sets_equal(
                set(expected_modules),
                f"Found list of transfer modules in provider package: {provider_package}",
                set(current_modules),
                f"Currently configured list of transfer modules in {yaml_file_path}",
            )
        except AssertionError as ex:
            logger.error("Exception in check_completeness_of_list_of_transfers(yaml_files=%s): %s", yaml_files, str(ex), exc_info=True)
            nested_error = textwrap.indent(str(ex), "  ")
            logger.debug("check_completeness_of_list_of_transfers(yaml_files=%s): nested_error → %s", yaml_files, nested_error)
            errors.append(
                f"Incorrect content of key '{resource_type}/python-module' "
                f"in file: {yaml_file_path}\n{nested_error}"
            )
            num_errors += 1
    logger.debug("<<< Exiting check_completeness_of_list_of_transfers(yaml_files=%s)", yaml_files)
    return num_transfers, num_errors


@run_check("Checking if hook classes specified by hook-class-name in connection type are importable")
def check_hook_class_name_entries_in_connection_types(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_hook_class_name_entries_in_connection_types(yaml_files=%s)", yaml_files)
    resource_type = "connection-types"
    logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): resource_type → %s", yaml_files, resource_type)
    num_errors = 0
    num_connection_types = 0
    logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): num_connection_types → %s", yaml_files, num_connection_types)
    logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): provider_package → %s", yaml_files, provider_package)
    for yaml_file_path, provider_data in yaml_files.items():
        provider_package = _filepath_to_module(yaml_file_path)
        connection_types = provider_data.get(resource_type)
        if connection_types:
            logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): connection_types → %s", yaml_files, connection_types)
            num_connection_types += len(connection_types)
            hook_class_names = {connection_type["hook-class-name"] for connection_type in connection_types}
            logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): hook_class_names → %s", yaml_files, hook_class_names)
            num_errors += check_if_objects_exist_and_belong_to_package(
                hook_class_names, provider_package, yaml_file_path, resource_type, ObjectType.CLASS
            )
            logger.debug("check_hook_class_name_entries_in_connection_types(yaml_files=%s): hook_class_names → <redacted>", yaml_files)
    logger.debug("<<< Exiting check_hook_class_name_entries_in_connection_types(yaml_files=%s)", yaml_files)
    return num_connection_types, num_errors


@run_check("Checking that conn-fields in provider.yaml match get_connection_form_widgets() of the hook class")
def check_conn_fields_match_form_widgets(yaml_files: dict[str, dict]) -> tuple[int, int]:
    """
    For every connection-type entry that both declares ``conn-fields`` and whose
    hook overrides ``get_connection_form_widgets()``, verify the two sets are
    identical — stale YAML keys (in ``conn-fields`` but not in the hook) and
    missing YAML keys (in the hook but absent from ``conn-fields``) are both
    reported as errors.
    """
    logger.debug(">>> Entering check_conn_fields_match_form_widgets(yaml_files=%s)", yaml_files)
    num_checks = 0
    logger.debug("check_conn_fields_match_form_widgets(yaml_files=%s): num_checks → %s", yaml_files, num_checks)
    num_errors = 0
    logger.debug("check_conn_fields_match_form_widgets(yaml_files=%s): num_errors → %s", yaml_files, num_errors)

    for yaml_file_path, provider_data in yaml_files.items():
        for conn_type_entry in provider_data.get("connection-types", []):
            num_checks += 1
            for error in check_conn_fields_for_entry(conn_type_entry, yaml_file_path, _get_widget_keys):
                errors.append(error)
                num_errors += 1

    logger.debug("<<< Exiting check_conn_fields_match_form_widgets(yaml_files=%s)", yaml_files)
    return num_checks, num_errors


def _get_widget_keys(hook_class_name: str) -> set[str] | None:
    """
    Import *hook_class_name* and return the keys of ``get_connection_form_widgets()``.

    Returns ``None`` when the hook or its UI dependencies cannot be imported,
    or when the hook does not override ``get_connection_form_widgets()`` (meaning it
    has no custom connection fields and the conn-fields check should be skipped).
    Raises for unexpected errors so ``check_conn_fields_for_entry`` can convert them
    to an error string.
    """
    logger.debug(">>> Entering _get_widget_keys(hook_class_name=<redacted>)")
    try:
        module_name, class_name = hook_class_name.rsplit(".", maxsplit=1)
        with warnings.catch_warnings(record=True):
            logger.error("Exception in _get_widget_keys(hook_class_name=<redacted>)", exc_info=True)
            hook_class = getattr(importlib.import_module(module_name), class_name)
            logger.debug("_get_widget_keys(hook_class_name=<redacted>): hook_class → %s", hook_class)
    except (ImportError, AirflowOptionalProviderFeatureException, AttributeError):
        return None

    # Only validate hooks that override get_connection_form_widgets() in their own __dict__,
    # because that method is the source-of-truth for what conn-fields should be declared.
    # Hooks that inherit it without overriding have no provider-specific widget definition
    # to diff against, so the check is intentionally skipped for them.  As of writing this
    # includes HttpHook, the common/ai hooks, and AzureComputeHook — any provider whose hook
    # falls into this category will NOT be validated here, even if it declares conn-fields.
    if "get_connection_form_widgets" not in hook_class.__dict__:
        return None

    with warnings.catch_warnings(record=True):
        try:
            form_widgets: dict[str, Any] = hook_class.get_connection_form_widgets()
            return set(form_widgets.keys())
        except (ImportError, AirflowOptionalProviderFeatureException, AttributeError):
            logger.debug("<<< Exiting _get_widget_keys(hook_class_name=<redacted>)")
            return None


@run_check("Checking that hook classes defining conn_type are registered in connection-types")
def check_hook_classes_with_conn_type_are_registered(yaml_files: dict[str, dict]) -> tuple[int, int]:
    """Find Hook subclasses that define conn_type but are not listed in connection-types."""
    logger.debug(">>> Entering check_hook_classes_with_conn_type_are_registered(yaml_files=%s)", yaml_files)
    logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): hook_modules → %s", yaml_files, hook_modules)
    from airflow.sdk.bases.hook import BaseHook

    num_checks = 0
    logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): num_checks → %s", yaml_files, num_checks)
    num_errors = 0
    logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    for yaml_file_path, provider_data in yaml_files.items():
        connection_types = provider_data.get("connection-types", [])
        logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): connection_types → %s", yaml_files, connection_types)
        registered_hook_classes = {ct["hook-class-name"] for ct in connection_types}
        logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): registered_hook_classes → %s", yaml_files, registered_hook_classes)
        # Collect conn_type values that are already covered by a registered hook class
        registered_conn_types = {ct["connection-type"] for ct in connection_types}
        logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): registered_conn_types → %s", yaml_files, registered_conn_types)
        hook_modules = [
            mod for entry in provider_data.get("hooks", []) for mod in entry.get("python-modules", [])
        ]
        for module_name in hook_modules:
            try:
                with warnings.catch_warnings(record=True):
                    logger.error("Exception in check_hook_classes_with_conn_type_are_registered(yaml_files=%s)", yaml_files, exc_info=True)
                    module = importlib.import_module(module_name)
                    logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): module → %s", yaml_files, module)
            except (ImportError, AirflowOptionalProviderFeatureException):
                continue  # Import errors are caught by other checks

            for attr_name in dir(module):
                if attr_name.startswith("_"):
                    continue
                obj = getattr(module, attr_name, None)
                logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): obj → %s", yaml_files, obj)
                if not (inspect.isclass(obj) and issubclass(obj, BaseHook) and obj is not BaseHook):
                    continue
                # Only check classes defined in this module, not re-exported ones
                if obj.__module__ != module_name:
                    continue
                # Skip abstract classes — they are base classes, not concrete hooks
                if inspect.isabstract(obj):
                    continue
                num_checks += 1
                # Check conn_type defined directly on the class, not inherited
                if "conn_type" not in obj.__dict__:
                    continue
                conn_type = obj.__dict__["conn_type"]
                logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): conn_type → %s", yaml_files, conn_type)
                if not conn_type:
                    continue
                full_class_name = f"{module_name}.{attr_name}"
                logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): full_class_name → %s", yaml_files, full_class_name)
                logger.debug("check_hook_classes_with_conn_type_are_registered(yaml_files=%s): full_class_name → <redacted>", yaml_files)
                if full_class_name in registered_hook_classes:
                    continue
                # If another hook class already registered the same conn_type, this is fine
                # (e.g. async variants sharing conn_type with sync hooks)
                if conn_type in registered_conn_types:
                    continue
                errors.append(
                    f"Hook class `{full_class_name}` defines conn_type='{conn_type}' "
                    f"but no hook class is registered for this connection type "
                    f"in 'connection-types' in {yaml_file_path}.\n"
                    f"[yellow]How to fix it[/]: Add an entry with "
                    f"hook-class-name: {full_class_name} to the connection-types "
                    f"section of {yaml_file_path}."
                )
                num_errors += 1
    logger.debug("<<< Exiting check_hook_classes_with_conn_type_are_registered(yaml_files=%s)", yaml_files)
    return num_checks, num_errors


@run_check(
    "Checking that all provider Hook/Operator/Sensor/Trigger/Executor/Notifier/Toolset"
    " classes are registered in provider.yaml"
)
def check_all_provider_classes_are_registered(yaml_files: dict[str, dict]) -> tuple[int, int]:
    """
    Walk all provider source files, find Hook/Operator/Sensor/Trigger/Executor/Notifier/
    SecretsBackend/AuthManager/LoggingHandler/DagBundle/DBManager/Toolset subclasses, and
    verify they are registered in the appropriate provider.yaml section.

    This catches classes placed in non-standard directories or modules that were missed
    when updating provider.yaml.
    """
    logger.debug(">>> Entering check_all_provider_classes_are_registered(yaml_files=%s)", yaml_files)
    from pydantic_ai.toolsets.abstract import AbstractToolset

    from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
    from airflow.dag_processing.bundles.base import BaseDagBundle
    from airflow.executors.base_executor import BaseExecutor
    from airflow.models.baseoperator import BaseOperator
    from airflow.sdk.bases.hook import BaseHook
    from airflow.sdk.bases.notifier import BaseNotifier
    from airflow.secrets.base_secrets import BaseSecretsBackend
    from airflow.sensors.base import BaseSensorOperator
    from airflow.triggers.base import BaseTrigger
    from airflow.utils.db_manager import BaseDBManager
    from airflow.utils.log.file_task_handler import FileTaskHandler

    # Most specific first — BaseSensorOperator is a BaseOperator subclass
    base_class_resource_map: list[tuple[type, str]] = [
        (BaseSensorOperator, "sensors"),
        (BaseHook, "hooks"),
        (BaseTrigger, "triggers"),
        (BaseNotifier, "notifications"),
        (BaseExecutor, "executors"),
        (BaseOperator, "operators"),
        (BaseSecretsBackend, "secrets-backends"),
        (BaseAuthManager, "auth-managers"),
        (FileTaskHandler, "logging"),
        (BaseDagBundle, "bundles"),
        (BaseDBManager, "db-managers"),
        (AbstractToolset, "toolsets"),
    ]

    # Resource types where registration is by class path (not module)
    class_level_resource_types = {
        "executors",
        "notifications",
        "secrets-backends",
        "auth-managers",
        "logging",
        "db-managers",
    }

    num_checks = 0
    logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): num_checks → %s", yaml_files, num_checks)
    num_errors = 0
    logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): num_errors → %s", yaml_files, num_errors)

    # Directories that are not expected to contain registered provider classes
    skip_dirs = {"tests", "example_dags", "decorators"}
    logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): skip_dirs → %s", yaml_files, skip_dirs)

    for yaml_file_path, provider_data in yaml_files.items():
        provider_dir = pathlib.Path(yaml_file_path).parent
        logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): provider_dir → %s", yaml_files, provider_dir)
        package_dir = AIRFLOW_ROOT_PATH.joinpath(provider_dir)
        logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): package_dir → %s", yaml_files, package_dir)

        # Collect all modules registered in provider.yaml across all resource types
        registered_modules: set[str] = set()
        for resource_type in ("hooks", "operators", "sensors", "triggers", "bundles", "toolsets"):
            for entry in provider_data.get(resource_type, []):
                registered_modules.update(entry.get("python-modules", []))
        for entry in provider_data.get("transfers", []):
            python_module = entry.get("python-module")
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): python_module → %s", yaml_files, python_module)
            if python_module:
                registered_modules.add(python_module)

        # Collect class paths for class-level registrations
        registered_classes: set[str] = set()
        for resource_type in (
            "executors",
            "notifications",
            "secrets-backends",
            "auth-managers",
            "logging",
            "db-managers",
        ):
            for class_path in provider_data.get(resource_type, []):
                registered_classes.add(class_path)

        # Find the src directory for the provider
        src_dir = package_dir / "src"
        if not src_dir.exists():
            src_dir = package_dir
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): src_dir → %s", yaml_files, src_dir)

        # Track unregistered modules and their classes
        # module_name -> [(class_name, suggested_resource_type)]
        unregistered: dict[str, list[tuple[str, str]]] = {}

        for py_file in sorted(src_dir.rglob("*.py")):
            if py_file.name == "__init__.py":
                continue
            if skip_dirs & set(py_file.parts):
                continue

            try:
                module_name = _filepath_to_module(py_file)
                logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): module_name → %s", yaml_files, module_name)
            except ValueError:
                logger.error("Exception in check_all_provider_classes_are_registered(yaml_files=%s)", yaml_files, exc_info=True)
                continue

            if module_name in DEPRECATED_MODULES:
                continue

            is_registered = module_name in registered_modules
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): is_registered → %s", yaml_files, is_registered)

            try:
                with warnings.catch_warnings(record=True):
                    module = importlib.import_module(module_name)
                    logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): module → %s", yaml_files, module)
            except (ImportError, AirflowOptionalProviderFeatureException):
                continue
            except Exception:
                continue

            # Track seen classes by identity to skip aliases
            # (e.g. send_chime_notification = ChimeNotifier)
            seen_classes: set[int] = set()

            for attr_name in dir(module):
                if attr_name.startswith("_"):
                    continue
                obj = getattr(module, attr_name, None)
                logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): obj → %s", yaml_files, obj)
                if not inspect.isclass(obj):
                    continue
                # Only check classes defined in this module, not re-exported ones
                if obj.__module__ != module_name:
                    continue
                # Skip if this is an alias for a class we already checked
                if id(obj) in seen_classes:
                    continue
                seen_classes.add(id(obj))
                # Skip abstract classes — they are base classes, not concrete implementations
                if inspect.isabstract(obj):
                    continue

                for base_class, resource_type in base_class_resource_map:
                    if issubclass(obj, base_class) and obj is not base_class:
                        full_class_name = f"{module_name}.{attr_name}"
                        logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): full_class_name → %s", yaml_files, full_class_name)
                        logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): full_class_name → <redacted>", yaml_files)
                        if full_class_name in INTERNAL_UNREGISTERED_TOOLSET_CLASSES:
                            break
                        num_checks += 1
                        # Executors and notifications are registered by class path;
                        # other types are registered by module path.
                        if resource_type in class_level_resource_types:
                            # Check both the full path and any registered path
                            # that ends with the class name (handles __init__.py
                            # re-exports like airflow.providers.edge3.executors.EdgeExecutor)
                            is_ok = full_class_name in registered_classes or any(
                                rc.endswith(f".{attr_name}") for rc in registered_classes
                            )
                        else:
                            is_ok = is_registered
                        if is_ok:
                            console.print(
                                f"  [green]OK[/] {full_class_name} ({resource_type}, {base_class.__name__})"
                            )
                        else:
                            unregistered.setdefault(module_name, []).append((attr_name, resource_type))
                            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): unregistered → %s", yaml_files, unregistered)
                            console.print(
                                f"  [red]MISSING[/] {full_class_name} "
                                f"({resource_type}, {base_class.__name__})"
                            )
                        break  # Most specific match wins, don't double-report

        # Report one error per unregistered module
        for module_name, class_info in unregistered.items():
            class_names = ", ".join(f"`{name}`" for name, _ in class_info)
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): class_names → %s", yaml_files, class_names)
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): class_names → <redacted>", yaml_files)
            suggested_type = class_info[0][1]
            logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): suggested_type → %s", yaml_files, suggested_type)
            if suggested_type in class_level_resource_types:
                full_paths = ", ".join(f"`{module_name}.{name}`" for name, _ in class_info)
                logger.debug("check_all_provider_classes_are_registered(yaml_files=%s): full_paths → %s", yaml_files, full_paths)
                errors.append(
                    f"Class(es) {full_paths} not registered in the "
                    f"{suggested_type} section of {yaml_file_path}.\n"
                    f"[yellow]How to fix it[/]: Add the class path(s) to the "
                    f"{suggested_type} list in {yaml_file_path}."
                )
            else:
                errors.append(
                    f"Module `{module_name}` contains {suggested_type} "
                    f"class(es) ({class_names}) but is not registered in any "
                    f"resource section of {yaml_file_path}.\n"
                    f"[yellow]How to fix it[/]: Add `{module_name}` to the "
                    f"python-modules list in the {suggested_type} section "
                    f"of {yaml_file_path}, or to the transfers section "
                    f"if it is a transfer operator."
                )
            num_errors += 1

    logger.debug("<<< Exiting check_all_provider_classes_are_registered(yaml_files=%s)", yaml_files)
    return num_checks, num_errors


@run_check("Checking plugin classes belong to package are importable and belong to package")
def check_plugin_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_plugin_classes(yaml_files=%s)", yaml_files)
    resource_type = "plugins"
    logger.debug("check_plugin_classes(yaml_files=%s): resource_type → %s", yaml_files, resource_type)
    num_errors = 0
    num_plugins = 0
    logger.debug("check_plugin_classes(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    logger.debug("check_plugin_classes(yaml_files=%s): num_plugins → %s", yaml_files, num_plugins)
    logger.debug("check_plugin_classes(yaml_files=%s): provider_package → %s", yaml_files, provider_package)
    for yaml_file_path, provider_data in yaml_files.items():
        provider_package = _filepath_to_module(yaml_file_path)
        plugins = provider_data.get(resource_type)
        if plugins:
            logger.debug("check_plugin_classes(yaml_files=%s): plugins → %s", yaml_files, plugins)
            num_plugins += len(plugins)
            num_errors += check_if_objects_exist_and_belong_to_package(
                {plugin["plugin-class"] for plugin in plugins},
                provider_package,
                yaml_file_path,
                resource_type,
                ObjectType.CLASS,
            )
    logger.debug("<<< Exiting check_plugin_classes(yaml_files=%s)", yaml_files)
    return num_plugins, num_errors


def _check_simple_class_list(resource_type, yaml_files):
    logger.debug(">>> Entering _check_simple_class_list(resource_type=%s,yaml_files=%s)", resource_type, yaml_files)
    num_errors = 0
    logger.debug("_check_simple_class_list(resource_type=%s,yaml_files=%s): num_errors → %s", resource_type, yaml_files, num_errors)
    num_extra_links = 0
    logger.debug("_check_simple_class_list(resource_type=%s,yaml_files=%s): num_extra_links → %s", resource_type, yaml_files, num_extra_links)
    for yaml_file_path, provider_data in yaml_files.items():
        provider_package = _filepath_to_module(yaml_file_path)
        logger.debug("_check_simple_class_list(resource_type=%s,yaml_files=%s): provider_package → %s", resource_type, yaml_files, provider_package)
        extra_links = provider_data.get(resource_type)
        logger.debug("_check_simple_class_list(resource_type=%s,yaml_files=%s): extra_links → %s", resource_type, yaml_files, extra_links)
        if extra_links:
            num_extra_links += len(extra_links)
            num_errors += check_if_objects_exist_and_belong_to_package(
                extra_links, provider_package, yaml_file_path, resource_type, ObjectType.CLASS
            )
    logger.debug("<<< Exiting _check_simple_class_list(resource_type=%s,yaml_files=%s)", resource_type, yaml_files)
    return num_extra_links, num_errors


@run_check("Checking extra-links belong to package, exist and are classes")
def check_extra_link_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_extra_link_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_extra_link_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("extra-links", yaml_files)


@run_check("Checking notifications belong to package, exist and are classes")
def check_notification_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_notification_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_notification_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("notifications", yaml_files)


@run_check("Checking executors belong to package, exist and are classes")
def check_executor_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_executor_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_executor_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("executors", yaml_files)


@run_check("Checking queues belong to package, exist and are classes")
def check_queue_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_queue_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_queue_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("queues", yaml_files)


@run_check("Checking secrets-backends belong to package, exist and are classes")
def check_secrets_backend_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_secrets_backend_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_secrets_backend_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("secrets-backends", yaml_files)


@run_check("Checking auth-managers belong to package, exist and are classes")
def check_auth_manager_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_auth_manager_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_auth_manager_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("auth-managers", yaml_files)


@run_check("Checking logging handlers belong to package, exist and are classes")
def check_logging_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_logging_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_logging_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("logging", yaml_files)


@run_check("Checking db-managers belong to package, exist and are classes")
def check_db_manager_classes(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_db_manager_classes(yaml_files=%s)", yaml_files)
    logger.debug("<<< Exiting check_db_manager_classes(yaml_files=%s)", yaml_files)
    return _check_simple_class_list("db-managers", yaml_files)


@run_check("Checking for duplicates in list of transfers")
def check_duplicates_in_list_of_transfers(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_duplicates_in_list_of_transfers(yaml_files=%s)", yaml_files)
    resource_type = "transfers"
    logger.debug("check_duplicates_in_list_of_transfers(yaml_files=%s): resource_type → %s", yaml_files, resource_type)
    num_errors = 0
    num_integrations = 0
    logger.debug("check_duplicates_in_list_of_transfers(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    logger.debug("check_duplicates_in_list_of_transfers(yaml_files=%s): num_integrations → %s", yaml_files, num_integrations)
    logger.debug("check_duplicates_in_list_of_transfers(yaml_files=%s): resource_data → %s", yaml_files, resource_data)
    for yaml_file_path, provider_data in yaml_files.items():
        resource_data = provider_data.get(resource_type, [])
        count_integrations = Counter(
            (r.get("source-integration-name", ""), r.get("target-integration-name", ""))
            for r in resource_data
        )
        num_integrations += len(count_integrations)
        logger.debug("check_duplicates_in_list_of_transfers(yaml_files=%s): count_integrations → %s", yaml_files, count_integrations)
        for (source, target), count in count_integrations.items():
            if count > 1:
                errors.append(
                    f"Duplicated content of \n"
                    f" '{resource_type}/source-integration-name/{source}' "
                    f" '{resource_type}/target-integration-name/{target}' "
                    f"in file: {yaml_file_path}"
                )
                num_errors += 1
    logger.debug("<<< Exiting check_duplicates_in_list_of_transfers(yaml_files=%s)", yaml_files)
    return num_integrations, num_errors


@run_check("Detect unregistered integrations")
def check_invalid_integration(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_invalid_integration(yaml_files=%s)", yaml_files)
    all_integration_names = set(get_all_integration_names(yaml_files))
    logger.debug("check_invalid_integration(yaml_files=%s): all_integration_names → %s", yaml_files, all_integration_names)
    num_errors = 0
    num_integrations = len(all_integration_names)
    logger.debug("check_invalid_integration(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    for (yaml_file_path, provider_data), resource_type in itertools.product(
        yaml_files.items(), ["sensors", "operators", "hooks", "triggers", "bundles", "toolsets"]
    ):
        resource_data = provider_data.get(resource_type, [])
        current_names = {r["integration-name"] for r in resource_data}
        logger.debug("check_invalid_integration(yaml_files=%s): resource_data → %s", yaml_files, resource_data)
        invalid_names = current_names - all_integration_names
        if invalid_names:
            logger.debug("check_invalid_integration(yaml_files=%s): current_names → %s", yaml_files, current_names)
            errors.append(
                f"Incorrect content of key '{resource_type}/integration-name' in file: {yaml_file_path}. "
                f"Invalid values: {invalid_names}"
            )
            logger.debug("check_invalid_integration(yaml_files=%s): invalid_names → %s", yaml_files, invalid_names)
            num_errors += 1

    for (yaml_file_path, provider_data), key in itertools.product(
        yaml_files.items(), ["source-integration-name", "target-integration-name"]
    ):
        resource_data = provider_data.get("transfers", [])
        current_names = {r[key] for r in resource_data}
        invalid_names = current_names - all_integration_names - suspended_integrations
        if invalid_names:
            errors.append(
                f"Incorrect content of key 'transfers/{key}' in file: {yaml_file_path}. "
                f"Invalid values: {invalid_names}"
            )
            num_errors += 1
    logger.debug("<<< Exiting check_invalid_integration(yaml_files=%s)", yaml_files)
    return num_integrations, num_errors


@run_check("Checking doc files")
def check_doc_files(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_doc_files(yaml_files=%s)", yaml_files)
    num_docs = 0
    logger.debug("check_doc_files(yaml_files=%s): num_docs → %s", yaml_files, num_docs)
    num_errors = 0
    logger.debug("check_doc_files(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    current_doc_urls: list[str] = []
    current_logo_urls: list[str] = []
    for provider in yaml_files.values():
        if "integrations" in provider:
            current_doc_urls.extend(
                guide
                for guides in provider["integrations"]
                if "how-to-guide" in guides
                for guide in guides["how-to-guide"]
            )
            current_logo_urls.extend(
                integration["logo"] for integration in provider["integrations"] if "logo" in integration
            )
        if "transfers" in provider:
            current_doc_urls.extend(
                op["how-to-guide"] for op in provider["transfers"] if "how-to-guide" in op
            )
    if suspended_providers:
        console.print("[yellow]Suspended/Removed providers:[/]")
        console.print(suspended_providers)

    expected_doc_files = itertools.chain(
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/operators/**/*.rst"),
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/operators.rst"),
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/sensors/**/*.rst"),
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/sensors.rst"),
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/transfer/**/*.rst"),
        AIRFLOW_PROVIDERS_PATH.glob("**/docs/transfer.rst"),
    )
    expected_relative_doc_files = sorted([f.relative_to(AIRFLOW_PROVIDERS_PATH) for f in expected_doc_files])
    logger.debug("check_doc_files(yaml_files=%s): expected_relative_doc_files → %s", yaml_files, expected_relative_doc_files)
    console.print("Expected relative doc files:")
    console.print(expected_relative_doc_files)
    expected_doc_urls = {
        f"/docs/apache-airflow-providers-{f.parts[0]}/{'/'.join(f.parts[2:])}"
        for f in expected_relative_doc_files
        if f.name != "index.rst" and "_partials" not in f.parts and f.parts[1] == "docs"
    } | {
        f"/docs/apache-airflow-providers-{f.parts[0]}-{f.parts[1]}/{'/'.join(f.parts[3:])}"
        for f in expected_relative_doc_files
        if f.name != "index.rst" and "_partials" not in f.parts and f.parts[2] == "docs"
    }

    expected_doc_urls = {
        doc_url
        for doc_url in expected_doc_urls
        for suspend_provider in suspended_providers
        if suspend_provider not in doc_url
    }

    if suspended_logos:
        console.print("[yellow]Suspended logos:[/]")
        console.print(suspended_logos)
        console.print()
    found_logos = itertools.chain(
        AIRFLOW_PROVIDERS_PATH.glob("**/integration-logos/*.png"),
        AIRFLOW_PROVIDERS_PATH.glob("**/integration-logos/*.svg"),
    )
    expected_logo_urls = list({f"/docs/integration-logos/{f.name}" for f in found_logos if f.is_file()})
    expected_logo_urls = sorted(set(expected_logo_urls) - suspended_logos)
    logger.debug("check_doc_files(yaml_files=%s): expected_logo_urls → %s", yaml_files, expected_logo_urls)
    console.print("Expected logo urls:")
    console.print(expected_logo_urls)
    try:
        console.print("Checking document urls")
        assert_sets_equal(
            set(expected_doc_urls),
            "Document urls found in airflow/docs",
            set(current_doc_urls),
            "Document urls configured in provider.yaml files",
        )
        console.print(f"Checked {len(current_doc_urls)} doc urls")
        console.print()
        console.print("Checking logo urls")
        assert_sets_equal(
            set(expected_logo_urls),
            "Logo urls found in airflow/docs/integration-logos",
            set(current_logo_urls),
            "Logo urls configured in provider.yaml files",
        )
        console.print(f"Checked {len(current_logo_urls)} logo urls")
        console.print()
    except AssertionError as ex:
        logger.error("Exception in check_doc_files(yaml_files=%s): %s", yaml_files, str(ex), exc_info=True)
        nested_error = textwrap.indent(str(ex), "  ")
        logger.debug("check_doc_files(yaml_files=%s): nested_error → %s", yaml_files, nested_error)
        errors.append(
            f"Discrepancies between documentation/logos for providers and provider.yaml files "
            f"[yellow]How to fix it[/]: Please synchronize the docs/logs.\n{nested_error}"
        )
        num_errors += 1
    logger.debug("<<< Exiting check_doc_files(yaml_files=%s)", yaml_files)
    return num_docs, num_errors


@run_check("Checking if provider names are unique")
def check_unique_provider_name(yaml_files: dict[str, dict]) -> tuple[int, int]:
    logger.debug(">>> Entering check_unique_provider_name(yaml_files=%s)", yaml_files)
    num_errors = 0
    logger.debug("check_unique_provider_name(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    name_counter = Counter(d["name"] for d in yaml_files.values())
    logger.debug("check_unique_provider_name(yaml_files=%s): name_counter → %s", yaml_files, name_counter)
    duplicates = {k for k, v in name_counter.items() if v > 1}
    if duplicates:
        logger.debug("check_unique_provider_name(yaml_files=%s): duplicates → %s", yaml_files, duplicates)
        errors.append(f"Provider name must be unique. Duplicates: {duplicates}")
        num_errors += 1
    logger.debug("<<< Exiting check_unique_provider_name(yaml_files=%s)", yaml_files)
    return len(name_counter.items()), num_errors


@run_check(f"Checking providers are mentioned in {PROVIDER_ISSUE_TEMPLATE_PATH}")
def check_providers_are_mentioned_in_issue_template(yaml_files: dict[str, dict]):
    logger.debug(">>> Entering check_providers_are_mentioned_in_issue_template(yaml_files=%s)", yaml_files)
    num_errors = 0
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    num_providers = 0
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): num_providers → %s", yaml_files, num_providers)
    prefix_len = len("apache-airflow-providers-")
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): prefix_len → %s", yaml_files, prefix_len)
    short_provider_names = [d["package-name"][prefix_len:] for d in yaml_files.values()]
    # exclude deprecated provider that shouldn't be in issue template
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): short_provider_names → %s", yaml_files, short_provider_names)
    deprecated_providers: list[str] = []
    for item in deprecated_providers:
        short_provider_names.remove(item)
    num_providers += len(short_provider_names)
    jsonpath_expr = parse('$.body[?(@.attributes.label == "Apache Airflow Provider(s)")]..options[*]')
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): jsonpath_expr → %s", yaml_files, jsonpath_expr)
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): issue_template → %s", yaml_files, issue_template)
    logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): all_mentioned_providers → %s", yaml_files, all_mentioned_providers)
    with PROVIDER_ISSUE_TEMPLATE_PATH.open() as issue_file:
        logger.error("Exception in check_providers_are_mentioned_in_issue_template(yaml_files=%s): %s", yaml_files, str(ex), exc_info=True)
        issue_template = yaml.safe_load(issue_file)
    all_mentioned_providers = [match.value for match in jsonpath_expr.find(issue_template)]
    try:
        # in case of suspended providers, we still want to have them in the issue template
        logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): allow_extra_in_set2 → %s", yaml_files, allow_extra_in_set2)
        assert_sets_equal(
            set(short_provider_names),
            "Provider names found in provider.yaml files",
            set(all_mentioned_providers),
            f"Provider names mentioned in {PROVIDER_ISSUE_TEMPLATE_PATH}",
            allow_extra_in_set2=True,
        )
    except AssertionError as ex:
        nested_error = textwrap.indent(str(ex), "  ")
        logger.debug("check_providers_are_mentioned_in_issue_template(yaml_files=%s): nested_error → %s", yaml_files, nested_error)
        errors.append(
            f"Discrepancies between providers available in `airflow/providers` and providers "
            f"in {PROVIDER_ISSUE_TEMPLATE_PATH}.\n"
            f"[yellow]How to fix it[/]: Please synchronize the list.\n{nested_error}"
        )
        num_errors += 1
    logger.debug("<<< Exiting check_providers_are_mentioned_in_issue_template(yaml_files=%s)", yaml_files)
    return num_providers, num_errors


@run_check("Checking providers have all documentation files")
def check_providers_have_all_documentation_files(yaml_files: dict[str, dict]):
    logger.debug(">>> Entering check_providers_have_all_documentation_files(yaml_files=%s)", yaml_files)
    num_errors = 0
    logger.debug("check_providers_have_all_documentation_files(yaml_files=%s): num_errors → %s", yaml_files, num_errors)
    num_providers = 0
    logger.debug("check_providers_have_all_documentation_files(yaml_files=%s): num_providers → %s", yaml_files, num_providers)
    expected_files = ["commits.rst", "index.rst", "installing-providers-from-sources.rst"]
    logger.debug("check_providers_have_all_documentation_files(yaml_files=%s): expected_files → %s", yaml_files, expected_files)
    for package_info in yaml_files.values():
        num_providers += 1
        package_name = package_info["package-name"]
        logger.debug("check_providers_have_all_documentation_files(yaml_files=%s): package_name → %s", yaml_files, package_name)
        provider_dir = (
            AIRFLOW_PROVIDERS_PATH.joinpath(*package_name[len("apache-airflow-providers-") :].split("-"))
            / "docs"
        )
        logger.debug("check_providers_have_all_documentation_files(yaml_files=%s): provider_dir → %s", yaml_files, provider_dir)
        for file in expected_files:
            if not (provider_dir / file).is_file():
                errors.append(
                    f"The provider {package_name} misses `{file}` in documentation. "
                    f"[yellow]How to fix it[/]: Please add the file to {provider_dir}"
                )
                num_errors += 1
    logger.debug("<<< Exiting check_providers_have_all_documentation_files(yaml_files=%s)", yaml_files)
    return num_providers, num_errors


if __name__ == "__main__":
    sync_dependencies_without_dev()
    ProvidersManager().initialize_providers_configuration()
    architecture = Architecture.get_current()
    console.print(f"Verifying packages on {architecture} architecture. Platform: {platform.machine()}.")
    provider_files_found = [
        path
        for path in pathlib.Path(AIRFLOW_ROOT_PATH, "providers").rglob("provider.yaml")
        if "/.venv/" not in path.as_posix()
    ]
    console.print(f"Found {len(provider_files_found)} provider.yaml files:")
    all_provider_files = sorted(str(path) for path in provider_files_found)
    if len(sys.argv) > 1:
        paths = [os.fspath(AIRFLOW_ROOT_PATH / "providers" / f) for f in sorted(sys.argv[1:])]
        console.print("Provider.yaml files were specified explicitly")
    else:
        paths = all_provider_files
        console.print("Provider.yaml files were found in all providers")
    console.print(paths)

    all_parsed_yaml_files: dict[str, dict] = _load_package_data(paths)

    all_files_loaded = len(all_provider_files) == len(paths)
    check_integration_duplicates(all_parsed_yaml_files)
    check_duplicates_in_list_of_transfers(all_parsed_yaml_files)
    check_duplicates_in_integrations_names_of_hooks_sensors_operators(all_parsed_yaml_files)

    check_completeness_of_list_of_transfers(all_parsed_yaml_files)
    check_hook_class_name_entries_in_connection_types(all_parsed_yaml_files)
    check_conn_fields_match_form_widgets(all_parsed_yaml_files)
    check_hook_classes_with_conn_type_are_registered(all_parsed_yaml_files)
    check_executor_classes(all_parsed_yaml_files)
    check_queue_classes(all_parsed_yaml_files)
    check_plugin_classes(all_parsed_yaml_files)
    check_extra_link_classes(all_parsed_yaml_files)
    check_secrets_backend_classes(all_parsed_yaml_files)
    check_auth_manager_classes(all_parsed_yaml_files)
    check_logging_classes(all_parsed_yaml_files)
    check_db_manager_classes(all_parsed_yaml_files)
    check_correctness_of_list_of_sensors_operators_hook_trigger_modules(all_parsed_yaml_files)
    check_all_provider_classes_are_registered(all_parsed_yaml_files)
    check_notification_classes(all_parsed_yaml_files)
    check_unique_provider_name(all_parsed_yaml_files)
    check_providers_have_all_documentation_files(all_parsed_yaml_files)

    if all_files_loaded:
        # Only check those if all provider files are loaded
        check_doc_files(all_parsed_yaml_files)
        check_invalid_integration(all_parsed_yaml_files)
        check_providers_are_mentioned_in_issue_template(all_parsed_yaml_files)

    # remove errors related to suspended module imports.
    print("suspended_providers ", suspended_providers)
    if suspended_providers and errors:
        errors = [
            error
            for error in errors
            for module in suspended_providers
            if f"No module named '{module.replace('apache-', '', 1).replace('-', '.')}'" not in error
        ]

    if errors:
        error_num = len(errors)
        console.print(f"[red]Found {error_num} error{'' if error_num == 1 else 's'} in providers[/]")
        for error in errors:
            console.print(f"[red]Error:[/] {error}")
        sys.exit(1)
