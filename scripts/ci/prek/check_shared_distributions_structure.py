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
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "rich>=13.6.0",
#   "tomli>=2.0.1",
# ]
# ///
"""
Check shared projects in the "shared" subfolder for compliance.
"""

from __future__ import annotations

import ast
import itertools
import re
import sys
from pathlib import Path

try:
    import tomllib
except ImportError:
    import tomli as tomllib  # type: ignore[no-redef]

from common_prek_utils import AIRFLOW_ROOT_PATH, console
import logging
logger = logging.getLogger(__name__)

SHARED_DIR = AIRFLOW_ROOT_PATH / "shared"
TASK_SDK_DIR = AIRFLOW_ROOT_PATH / "task-sdk"
AIRFLOW_CORE_DIR = AIRFLOW_ROOT_PATH / "airflow-core"


def check_pyproject_exists(shared_path: Path) -> bool:
    logger.debug(">>> Entering check_pyproject_exists(shared_path=%s)", shared_path)
    pyproject_path = shared_path / "pyproject.toml"
    if pyproject_path.exists():
        logger.debug("check_pyproject_exists(shared_path=%s): pyproject_path → %s", shared_path, pyproject_path)
        console.print(
            f"  pyproject.toml exists for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(f"  [red]pyproject.toml missing for for [magenta]{shared_path.name}[/magenta][/red]")
    logger.debug("<<< Exiting check_pyproject_exists(shared_path=%s)", shared_path)
    return False


def check_project_name(shared_path: Path, pyproject: dict) -> tuple[bool, str]:
    logger.debug(">>> Entering check_project_name(shared_path=%s,pyproject=%s)", shared_path, pyproject)
    name = pyproject.get("project", {}).get("name", "")
    logger.debug("check_project_name(shared_path=%s,pyproject=%s): name → %s", shared_path, pyproject, name)
    # Normalize directory name: convert underscores to hyphens for package name
    normalized_name = shared_path.name.replace("_", "-")
    logger.debug("check_project_name(shared_path=%s,pyproject=%s): normalized_name → %s", shared_path, pyproject, normalized_name)
    expected_name = f"apache-airflow-shared-{normalized_name}"
    logger.debug("check_project_name(shared_path=%s,pyproject=%s): expected_name → %s", shared_path, pyproject, expected_name)

    m = re.match(r"apache-airflow-shared-(.+)", name)
    logger.debug("check_project_name(shared_path=%s,pyproject=%s): m → %s", shared_path, pyproject, m)
    if m and name == expected_name:
        console.print(
            f"  project name matches [magenta]{shared_path.name}[/magenta] and is '{expected_name}' [bold green]OK[/bold green]"
        )
        # Return the original directory name (with underscores), not the normalized package name
        return True, shared_path.name
    console.print(
        f"  [red]project name '{name}' does not match for [magenta]{shared_path.name}[/magenta] or is not '{expected_name}'[/red]"
    )
    logger.debug("<<< Exiting check_project_name(shared_path=%s,pyproject=%s)", shared_path, pyproject)
    return False, shared_path.name


def check_src_airflow_shared_pkg(shared_path: Path, pkg_name: str) -> bool:
    logger.debug(">>> Entering check_src_airflow_shared_pkg(shared_path=%s,pkg_name=%s)", shared_path, pkg_name)
    pkg_path = shared_path / "src" / "airflow_shared" / pkg_name
    logger.debug("check_src_airflow_shared_pkg(shared_path=%s,pkg_name=%s): pkg_path → %s", shared_path, pkg_name, pkg_path)
    if pkg_path.exists():
        console.print(
            f"  src/airflow_shared/{pkg_name} exists for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]{pkg_path} for [magenta]{shared_path.name}[/magenta] does not exist (should be sub-package of airflow_shared)[/red]"
    )
    logger.debug("<<< Exiting check_src_airflow_shared_pkg(shared_path=%s,pkg_name=%s)", shared_path, pkg_name)
    return False


def check_no_init_in_airflow_shared(shared_path: Path) -> bool:
    logger.debug(">>> Entering check_no_init_in_airflow_shared(shared_path=%s)", shared_path)
    airflow_shared_path = shared_path / "src" / "airflow_shared"
    init_file = airflow_shared_path / "__init__.py"
    if not init_file.exists():
        logger.debug("check_no_init_in_airflow_shared(shared_path=%s): airflow_shared_path → %s", shared_path, airflow_shared_path)
        logger.debug("check_no_init_in_airflow_shared(shared_path=%s): init_file → %s", shared_path, init_file)
        console.print(
            f"  src/airflow_shared/__init__.py does not exist for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]{init_file} should NOT exist for [magenta]{shared_path.name}[/magenta] (implicit namespace package)[/red]"
    )
    logger.debug("<<< Exiting check_no_init_in_airflow_shared(shared_path=%s)", shared_path)
    return False


def check_tests_pkg(shared_path: Path, pkg_name: str) -> bool:
    logger.debug(">>> Entering check_tests_pkg(shared_path=%s,pkg_name=%s)", shared_path, pkg_name)
    tests_pkg_path = shared_path / "tests" / pkg_name
    logger.debug("check_tests_pkg(shared_path=%s,pkg_name=%s): tests_pkg_path → %s", shared_path, pkg_name, tests_pkg_path)
    if tests_pkg_path.exists():
        console.print(
            f"  tests/{pkg_name} exists for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]{tests_pkg_path} does not exist for [magenta]{shared_path.name}[/magenta] (should be test package)[/red]"
    )
    logger.debug("<<< Exiting check_tests_pkg(shared_path=%s,pkg_name=%s)", shared_path, pkg_name)
    return False


def check_private_classifier(pyproject: dict) -> bool:
    logger.debug(">>> Entering check_private_classifier(pyproject=%s)", pyproject)
    classifiers = pyproject.get("project", {}).get("classifiers", [])
    logger.debug("check_private_classifier(pyproject=%s): classifiers → %s", pyproject, classifiers)
    if classifiers == ["Private :: Do Not Upload"]:
        console.print(
            "  'Private :: Do Not Upload' classifier is only classifier [bold green]OK[/bold green]"
        )
        return True
    console.print(f"  [red]classifiers are not exactly ['Private :: Do Not Upload']: {classifiers}[/red]")
    logger.debug("<<< Exiting check_private_classifier(pyproject=%s)", pyproject)
    return False


def check_build_system(pyproject: dict, shared_path: Path) -> bool:
    logger.debug(">>> Entering check_build_system(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    build_system = pyproject.get("build-system", {})
    logger.debug("check_build_system(pyproject=%s,shared_path=%s): build_system → %s", pyproject, shared_path, build_system)
    if build_system["build-backend"] == "hatchling.build":
        console.print(
            f"  build-system is correct for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]build-system is not correct for [magenta]{shared_path.name}[/magenta]: {build_system}[/red]"
    )
    logger.debug("<<< Exiting check_build_system(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    return False


def check_hatch_build_targets(pyproject: dict, shared_path: Path) -> bool:
    logger.debug(">>> Entering check_hatch_build_targets(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    hatch_build_targets = pyproject.get("tool", {}).get("hatch", {}).get("build", {}).get("targets", {})
    logger.debug("check_hatch_build_targets(pyproject=%s,shared_path=%s): hatch_build_targets → %s", pyproject, shared_path, hatch_build_targets)
    if hatch_build_targets.get("wheel", {}).get("packages", []) == ["src/airflow_shared"]:
        console.print(
            f"  tool.hatch.build.targets.wheel is correct for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]tool.hatch.build.targets.wheel is not correct for [magenta]{shared_path.name}[/magenta]: {hatch_build_targets}[/red]"
    )
    logger.debug("<<< Exiting check_hatch_build_targets(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    return False


def check_ruff(pyproject: dict, shared_path: Path) -> tuple[bool, dict]:
    logger.debug(">>> Entering check_ruff(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    ruff = pyproject.get("tool", {}).get("ruff", {})
    logger.debug("check_ruff(pyproject=%s,shared_path=%s): ruff → %s", pyproject, shared_path, ruff)
    if ruff.get("extend", None) == "../../pyproject.toml" and ruff.get("src", None) == ["src"]:
        console.print(
            f"  tool.ruff is correct for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True, ruff
    console.print(f"  [red]tool.ruff is not correct for [magenta]{shared_path.name}[/magenta]: {ruff}[/red]")
    logger.debug("<<< Exiting check_ruff(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    return False, ruff


def check_ruff_lint_rules(ruff: dict, shared_path: Path) -> bool:
    logger.debug(">>> Entering check_ruff_lint_rules(ruff=%s,shared_path=%s)", ruff, shared_path)
    ruff_lint = ruff.get("lint", {})
    logger.debug("check_ruff_lint_rules(ruff=%s,shared_path=%s): ruff_lint → %s", ruff, shared_path, ruff_lint)
    per_file_ignores = ruff_lint.get("per-file-ignores", {})
    if per_file_ignores.get("!src/*", None) == ["D", "S101", "TRY002"]:
        logger.debug("check_ruff_lint_rules(ruff=%s,shared_path=%s): per_file_ignores → %s", ruff, shared_path, per_file_ignores)
        console.print(
            f"  tool.ruff.lint rules are correct for [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
        )
        return True
    console.print(
        f"  [red]tool.ruff.lint rules are not correct for [magenta]{shared_path.name}[/magenta]: {ruff_lint}[/red]"
    )
    logger.debug("<<< Exiting check_ruff_lint_rules(ruff=%s,shared_path=%s)", ruff, shared_path)
    return False


def _parse_python_file(py_file: Path, base_path: Path) -> ast.Module | None:
    """Parse a Python file and return an AST tree, handling errors gracefully."""
    logger.debug(">>> Entering _parse_python_file(py_file=%s,base_path=%s)", py_file, base_path)
    try:
        with open(py_file, encoding="utf-8") as f:
            return ast.parse(f.read(), filename=str(py_file))
    except SyntaxError as e:
        console.print(f"  [yellow]Warning: Could not parse {py_file.relative_to(base_path)}: {e}[/yellow]")
        return None
    except Exception as e:
        console.print(f"  [yellow]Warning: Error reading {py_file.relative_to(base_path)}: {e}[/yellow]")
        logger.debug("<<< Exiting _parse_python_file(py_file=%s,base_path=%s)", py_file, base_path)
        return None


def _is_type_checking_guard(node: ast.If) -> bool:
    """Check if an ``If`` node is a ``TYPE_CHECKING`` guard."""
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


def _check_imports_in_files(
    py_files: list[Path],
    base_path: Path,
    import_predicate,
    dist_name: str,
) -> list[tuple[Path, int, str]]:
    """
    Check imports in Python files based on a predicate function.

    Imports nested inside ``if TYPE_CHECKING:`` blocks are skipped — they are type-only
    and never resolved at runtime, so they cannot create real dependencies between
    distributions.

    Args:
        py_files: List of Python files to check
        base_path: Base path for relative path calculation
        import_predicate: Function that takes (node, alias/module) and returns (should_report, import_stmt)
        dist_name: Distribution name for logging

    Returns:
        List of violations (file_path, lineno, import_stmt)
    """
    violations = []
    console.print(f"  Checking imports in {len(py_files)} files for [magenta]{dist_name}[/magenta]")
    for py_file in py_files:
        tree = _parse_python_file(py_file, base_path)
        if tree is None:
            continue

        type_checking_ids = _collect_type_checking_node_ids(tree)

        for node in ast.walk(tree):
            if id(node) in type_checking_ids:
                continue
            if isinstance(node, ast.Import):
                for alias in node.names:
                    should_report, import_stmt = import_predicate(node, alias.name, is_from_import=False)
                    if should_report:
                        violations.append((py_file, node.lineno, import_stmt))

            elif isinstance(node, ast.ImportFrom):
                if node.module:
                    should_report, import_stmt = import_predicate(node, node.module, is_from_import=True)
                    if should_report:
                        violations.append((py_file, node.lineno, import_stmt))

    return violations


def check_no_airflow_dependencies(pyproject: dict, shared_path: Path) -> bool:
    """Check that airflow packages are not listed as dependencies."""
    logger.debug(">>> Entering check_no_airflow_dependencies(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    forbidden_packages = {"apache-airflow", "apache-airflow-core", "apache-airflow-task-sdk"}
    logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): forbidden_packages → %s", pyproject, shared_path, forbidden_packages)
    violations = []
    logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): violations → %s", pyproject, shared_path, violations)

    # Check regular dependencies
    dependencies = pyproject.get("project", {}).get("dependencies", [])
    logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): dependencies → %s", pyproject, shared_path, dependencies)
    for dep in dependencies:
        # Parse dependency string (may include version specifiers)
        dep_name = dep.split("[")[0].split(">")[0].split("<")[0].split("=")[0].split("!")[0].strip()
        logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): dep_name → %s", pyproject, shared_path, dep_name)
        if dep_name in forbidden_packages:
            violations.append(("dependencies", dep))

    # Check optional dependencies
    optional_deps = pyproject.get("project", {}).get("optional-dependencies", {})
    logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): optional_deps → %s", pyproject, shared_path, optional_deps)
    for group_name, deps in optional_deps.items():
        for dep in deps:
            dep_name = dep.split("[")[0].split(">")[0].split("<")[0].split("=")[0].split("!")[0].strip()
            if dep_name in forbidden_packages:
                violations.append((f"optional-dependencies.{group_name}", dep))

    # Check dependency groups (PEP 735)
    dependency_groups = pyproject.get("dependency-groups", {})
    logger.debug("check_no_airflow_dependencies(pyproject=%s,shared_path=%s): dependency_groups → %s", pyproject, shared_path, dependency_groups)
    for group_name, deps in dependency_groups.items():
        for dep in deps:
            dep_name = dep.split("[")[0].split(">")[0].split("<")[0].split("=")[0].split("!")[0].strip()
            if dep_name in forbidden_packages:
                violations.append((f"dependency-groups.{group_name}", dep))

    if violations:
        console.print(
            f"  [red]Found forbidden airflow dependencies in [magenta]{shared_path.name}[/magenta]:[/red]"
        )
        for location, dep in violations:
            console.print(f"    [red]{location}: {dep}[/red]")
        console.print()
        console.print(f"  [red]Shared distributions must not depend on {', '.join(forbidden_packages)}[/red]")
        return False

    console.print(
        f"  No forbidden airflow dependencies in [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
    )
    logger.debug("<<< Exiting check_no_airflow_dependencies(pyproject=%s,shared_path=%s)", pyproject, shared_path)
    return True


def check_no_airflow_imports(shared_path: Path) -> bool:
    """Check that no Python files in src/ or tests/ import from airflow using AST."""
    logger.debug(">>> Entering check_no_airflow_imports(shared_path=%s)", shared_path)
    src_path = shared_path / "src"
    test_path = shared_path / "tests"
    if not src_path.exists():
        logger.debug("check_no_airflow_imports(shared_path=%s): test_path → %s", shared_path, test_path)
        logger.debug("check_no_airflow_imports(shared_path=%s): src_path → %s", shared_path, src_path)
        console.print(
            f"  [yellow]src/ directory does not exist for [magenta]{shared_path.name}[/magenta][/yellow]"
        )
        logger.debug("<<< Exiting check_no_airflow_imports(shared_path=%s)", shared_path)
        return True

    def airflow_import_predicate(node, module_name, is_from_import):
        """Check if import is from airflow package."""
        logger.debug(">>> Entering airflow_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        if module_name == "airflow" or module_name.startswith("airflow."):
            if is_from_import:
                imported_names = ", ".join(alias.name for alias in node.names)
                logger.debug("airflow_import_predicate(node=%s,module_name=%s,is_from_import=%s): imported_names → %s", node, module_name, is_from_import, imported_names)
                return True, f"from {module_name} import {imported_names}"
            return True, f"import {module_name}"
        logger.debug("<<< Exiting airflow_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        return False, ""

    py_files = list(itertools.chain(src_path.rglob("*.py"), test_path.rglob("*.py")))
    violations = _check_imports_in_files(py_files, shared_path, airflow_import_predicate, shared_path.name)

    if violations:
        console.print(f"  [red]Found airflow imports in [magenta]{shared_path.name}[/magenta]:[/red]")
        for file_path, lineno, import_stmt in violations:
            rel_path = file_path.relative_to(shared_path)
            console.print(f"    [red]{rel_path}:{lineno}: {import_stmt}[/red]")
        console.print()
        console.print(
            f"  [red]Please remove airflow imports from [magenta]{shared_path.name}[/magenta][/red] "
            f"in the way described below:"
        )
        console.print()
        console.print("  [yellow]How to fix: When you see `airflow` import in `src`:[/]")
        console.print()
        console.print(
            "[bright_blue]"
            "    * When you want to use `from airflow.**._shared.ANOTHER_DISTRIBUTION` - use \n"
            "      relative import `from ..ANOTHER_DISTRIBUTION` (might need ../../ or ../../..)"
        )
        console.print(
            "  [bright_blue]"
            "    * When you want to use `from airflow.MODULE`, move the module to another shared \n"
            "      distribution (sometimes it might cause loss of DRY)"
        )
        console.print()
        console.print("  [yellow]How to fix: When you see `airflow` import in `tests`:[/]")
        console.print()
        console.print(
            "[bright_blue]"
            "    * When you want to use `from airflow.**._shared.MY_DISTRIBUTION`\n"
            "      use `from airflow_shared.MY_DISTRIBUTION import ...` "
        )
        console.print(
            "[bright_blue]"
            "    * When you want to use `from airflow.MODULE` where it is some test-related code \n"
            "      this code should likely be moved to `devel-common`"
        )
        return False

    console.print(
        f"  No airflow imports found in [magenta]{shared_path.name}[/magenta] [bold green]OK[/bold green]"
    )
    return True


def check_shared_distribution(shared_path: Path) -> bool:
    logger.debug(">>> Entering check_shared_distribution(shared_path=%s)", shared_path)
    pyproject_path = shared_path / "pyproject.toml"
    console.print(f"\n[bold blue]Checking:[/bold blue] [magenta]{shared_path.name}[/magenta] shared project")
    logger.debug("check_shared_distribution(shared_path=%s): pyproject_path → %s", shared_path, pyproject_path)
    if not check_pyproject_exists(shared_path):
        return False
    with open(pyproject_path, "rb") as f:
        logger.error("Exception in check_shared_distribution(shared_path=%s)", shared_path, exc_info=True)
        pyproject = tomllib.load(f)
        logger.debug("check_shared_distribution(shared_path=%s): pyproject → %s", shared_path, pyproject)
    ok, pkg_name = check_project_name(shared_path, pyproject)
    if not ok:
        return False
    if not check_src_airflow_shared_pkg(shared_path, pkg_name):
        return False
    if not check_no_init_in_airflow_shared(shared_path):
        return False
    if not check_tests_pkg(shared_path, pkg_name):
        return False
    if not check_private_classifier(pyproject):
        return False
    if not check_build_system(pyproject, shared_path):
        return False
    if not check_hatch_build_targets(pyproject, shared_path):
        return False
    ok, ruff = check_ruff(pyproject, shared_path)
    if not ok:
        return False
    if not check_ruff_lint_rules(ruff, shared_path):
        return False
    if not check_no_airflow_dependencies(pyproject, shared_path):
        return False
    if not check_no_airflow_imports(shared_path):
        return False
    console.print(f"[bold green]Summary: {shared_path.name} is OK[/bold green]")
    logger.debug("<<< Exiting check_shared_distribution(shared_path=%s)", shared_path)
    return True


def check_no_airflow_shared_imports(dist_path: Path, dist_name: str) -> bool:
    """Check that no Python files use ``airflow_shared`` imports.

    The ``airflow_shared`` namespace is what shared distributions expose to consumers
    that install them as PyPI packages. Inside the monorepo, distributions like
    ``task-sdk`` and ``airflow-core`` consume shared code via the ``_shared`` symlinks
    (e.g. ``airflow.sdk._shared.*``, ``airflow._shared.*``) and must NOT import the
    PyPI namespace directly.
    """
    logger.debug(">>> Entering check_no_airflow_shared_imports(dist_path=%s,dist_name=%s)", dist_path, dist_name)
    src_path = dist_path / "src"
    if not src_path.exists():
        logger.debug("check_no_airflow_shared_imports(dist_path=%s,dist_name=%s): src_path → %s", dist_path, dist_name, src_path)
        console.print(f"  [yellow]src/ directory does not exist for [magenta]{dist_name}[/magenta][/yellow]")
        logger.debug("<<< Exiting check_no_airflow_shared_imports(dist_path=%s,dist_name=%s)", dist_path, dist_name)
        return True

    def airflow_shared_import_predicate(node, module_name, is_from_import):
        """Check if import is from airflow_shared package."""
        logger.debug(">>> Entering airflow_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        if module_name == "airflow_shared" or module_name.startswith("airflow_shared."):
            if is_from_import:
                imported_names = ", ".join(alias.name for alias in node.names)
                logger.debug("airflow_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s): imported_names → %s", node, module_name, is_from_import, imported_names)
                return True, f"from {module_name} import {imported_names}"
            return True, f"import {module_name}"
        logger.debug("<<< Exiting airflow_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        return False, ""

    py_files = list(src_path.rglob("*.py"))
    violations = _check_imports_in_files(py_files, dist_path, airflow_shared_import_predicate, dist_name)

    if violations:
        console.print(f"  [red]Found airflow_shared imports in [magenta]{dist_name}[/magenta]:[/red]")
        for file_path, lineno, import_stmt in violations:
            rel_path = file_path.relative_to(dist_path)
            console.print(f"    [red]{rel_path}:{lineno}: {import_stmt}[/red]")
        console.print()
        console.print(
            f"  [red]Please do not use airflow_shared imports in [magenta]{dist_name}[/magenta][/red]"
        )
        console.print(
            "  [yellow]Use proper _shared imports instead (e.g., airflow._shared.* or airflow.sdk._shared.*)[/yellow]"
        )
        return False

    console.print(
        f"  No airflow_shared imports found in [magenta]{dist_name}[/magenta] [bold green]OK[/bold green]"
    )
    return True


def check_only_allowed_shared_imports(dist_path: Path, dist_name: str, allowed_prefix: str) -> bool:
    """Check that only imports with the allowed _shared prefix are used."""
    logger.debug(">>> Entering check_only_allowed_shared_imports(dist_path=%s,dist_name=%s,allowed_prefix=%s)", dist_path, dist_name, allowed_prefix)
    src_path = dist_path / "src"
    if not src_path.exists():
        logger.debug("check_only_allowed_shared_imports(dist_path=%s,dist_name=%s,allowed_prefix=%s): src_path → %s", dist_path, dist_name, allowed_prefix, src_path)
        console.print(f"  [yellow]src/ directory does not exist for [magenta]{dist_name}[/magenta][/yellow]")
        logger.debug("<<< Exiting check_only_allowed_shared_imports(dist_path=%s,dist_name=%s,allowed_prefix=%s)", dist_path, dist_name, allowed_prefix)
        return True

    def allowed_shared_import_predicate(node, module_name, is_from_import):
        """Check if _shared import uses the correct prefix."""
        logger.debug(">>> Entering allowed_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        if "._shared" in module_name or module_name.endswith("._shared"):
            if not module_name.startswith(allowed_prefix):
                if is_from_import:
                    imported_names = ", ".join(alias.name for alias in node.names)
                    logger.debug("allowed_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s): imported_names → %s", node, module_name, is_from_import, imported_names)
                    return True, f"from {module_name} import {imported_names}"
                return True, f"import {module_name}"
        logger.debug("<<< Exiting allowed_shared_import_predicate(node=%s,module_name=%s,is_from_import=%s)", node, module_name, is_from_import)
        return False, ""

    py_files = list(src_path.rglob("*.py"))
    violations = _check_imports_in_files(py_files, dist_path, allowed_shared_import_predicate, dist_name)

    if violations:
        console.print(f"  [red]Found disallowed _shared imports in [magenta]{dist_name}[/magenta]:[/red]")
        for file_path, lineno, import_stmt in violations:
            rel_path = file_path.relative_to(dist_path)
            console.print(f"    [red]{rel_path}:{lineno}: {import_stmt}[/red]")
        console.print()
        console.print(
            f"  [red]Only imports starting with '{allowed_prefix}' are allowed in [magenta]{dist_name}[/magenta][/red]"
        )
        return False

    console.print(
        f"  Only allowed _shared imports found in [magenta]{dist_name}[/magenta] [bold green]OK[/bold green]"
    )
    return True


def check_task_sdk_distribution() -> bool:
    """Check task-sdk for airflow_shared and cross-distribution _shared imports."""
    logger.debug(">>> Entering check_task_sdk_distribution()")
    dist_name = "task-sdk"
    logger.debug("check_task_sdk_distribution(): dist_name → %s", dist_name)
    console.print(f"\n[bold blue]Checking:[/bold blue] [magenta]{dist_name}[/magenta] distribution")
    if not TASK_SDK_DIR.exists():
        console.print(f"  [yellow]{dist_name} directory does not exist[/yellow]")
        return True
    all_ok = True
    logger.debug("check_task_sdk_distribution(): all_ok → %s", all_ok)
    if not check_no_airflow_shared_imports(TASK_SDK_DIR, dist_name):
        all_ok = False
    if not check_only_allowed_shared_imports(TASK_SDK_DIR, dist_name, "airflow.sdk._shared"):
        all_ok = False
    if all_ok:
        console.print(f"[bold green]Summary: {dist_name} is OK[/bold green]")
    logger.debug("<<< Exiting check_task_sdk_distribution()")
    return all_ok


def check_airflow_core_distribution() -> bool:
    """Check airflow-core for airflow_shared imports.

    Note: ``check_only_allowed_shared_imports`` is intentionally not run here yet —
    airflow-core currently imports a few symbols from ``airflow.sdk._shared`` (e.g.
    ``SecretsMasker``) that need to be relocated before that check can be enabled.
    """
    logger.debug(">>> Entering check_airflow_core_distribution()")
    dist_name = "airflow-core"
    logger.debug("check_airflow_core_distribution(): dist_name → %s", dist_name)
    console.print(f"\n[bold blue]Checking:[/bold blue] [magenta]{dist_name}[/magenta] distribution")
    if not AIRFLOW_CORE_DIR.exists():
        console.print(f"  [yellow]{dist_name} directory does not exist[/yellow]")
        return True
    all_ok = True
    logger.debug("check_airflow_core_distribution(): all_ok → %s", all_ok)
    if not check_no_airflow_shared_imports(AIRFLOW_CORE_DIR, dist_name):
        all_ok = False
    if all_ok:
        console.print(f"[bold green]Summary: {dist_name} is OK[/bold green]")
    logger.debug("<<< Exiting check_airflow_core_distribution()")
    return all_ok


def main() -> None:
    logger.debug(">>> Entering main()")
    if not SHARED_DIR.exists():
        print("No shared directory found.")
        sys.exit(1)
    all_ok = True
    logger.debug("main(): all_ok → %s", all_ok)
    for shared_project in SHARED_DIR.iterdir():
        if shared_project.is_dir():
            # Not having a pyproject.toml means no distribution here, so using it as a marker to skip
            if not (shared_project / "pyproject.toml").exists():
                console.print(
                    f"\n[yellow]Skipping empty directory:[/yellow] [magenta]{shared_project.name}[/magenta]"
                )
                continue
            ok = check_shared_distribution(shared_project)
            logger.debug("main(): ok → %s", ok)
            if not ok:
                all_ok = False
    if not check_task_sdk_distribution():
        all_ok = False
    if not check_airflow_core_distribution():
        all_ok = False
    if not all_ok:
        sys.exit(2)
        logger.debug("<<< Exiting main()")


if __name__ == "__main__":
    main()
