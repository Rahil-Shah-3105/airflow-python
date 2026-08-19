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

"""
Check for problematic context manager decorators on test classes.

Context managers (ContextDecorator, @contextlib.contextmanager) when used as class decorators
transform the class into a callable wrapper, which prevents pytest from collecting the class.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path
import logging
logger = logging.getLogger(__name__)


class ContextManagerClassDecoratorChecker(ast.NodeVisitor):
    """AST visitor to check for context manager decorators on test classes."""

    def __init__(self, filename: str):
        logger.debug(">>> Entering __init__(filename=%s)", filename)
        self.filename = filename
        logger.debug("__init__(self=%s,filename=%s): self.filename → %s", self, filename, self.filename)
        self.errors: list[str] = []
        logger.debug("<<< Exiting __init__(filename=%s)", filename)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        """Check class definitions for problematic decorators."""
        logger.debug(">>> Entering visit_ClassDef(node=%s)", node)
        if not node.name.startswith("Test"):
            self.generic_visit(node)
            logger.debug("<<< Exiting visit_ClassDef(node=%s)", node)
            return

        for decorator in node.decorator_list:
            decorator_name = self._get_decorator_name(decorator)
            logger.debug("visit_ClassDef(self=%s,node=%s): decorator_name → %s", self, node, decorator_name)
            if self._is_problematic_decorator(decorator_name):
                self.errors.append(
                    f"{self.filename}:{node.lineno}: Class '{node.name}' uses @{decorator_name} "
                    f"decorator which prevents pytest collection. Use @pytest.mark.usefixtures instead."
                )

        self.generic_visit(node)

    def _get_decorator_name(self, decorator: ast.expr) -> str:
        """Extract decorator name from AST node."""
        logger.debug(">>> Entering _get_decorator_name(decorator=%s)", decorator)
        if isinstance(decorator, ast.Name):
            return decorator.id
        if isinstance(decorator, ast.Call):
            if isinstance(decorator.func, ast.Name):
                return decorator.func.id
            if isinstance(decorator.func, ast.Attribute):
                return f"{self._get_attr_chain(decorator.func)}"
        elif isinstance(decorator, ast.Attribute):
            return f"{self._get_attr_chain(decorator)}"
        logger.debug("<<< Exiting _get_decorator_name(decorator=%s)", decorator)
        return "unknown"

    def _get_attr_chain(self, node: ast.Attribute) -> str:
        """Get the full attribute chain (e.g., 'contextlib.contextmanager')."""
        logger.debug(">>> Entering _get_attr_chain(node=%s)", node)
        if isinstance(node.value, ast.Name):
            return f"{node.value.id}.{node.attr}"
        if isinstance(node.value, ast.Attribute):
            return f"{self._get_attr_chain(node.value)}.{node.attr}"
        logger.debug("<<< Exiting _get_attr_chain(node=%s)", node)
        return node.attr

    def _is_problematic_decorator(self, decorator_name: str) -> bool:
        """Check if decorator is known to break pytest class collection."""
        logger.debug(">>> Entering _is_problematic_decorator(decorator_name=%s)", decorator_name)
        problematic_decorators = {
            "conf_vars",
            "env_vars",
            "contextlib.contextmanager",
            "contextmanager",
        }
        logger.debug("<<< Exiting _is_problematic_decorator(decorator_name=%s)", decorator_name)
        return decorator_name in problematic_decorators


def check_file(filepath: Path) -> list[str]:
    """Check a single file for problematic decorators."""
    logger.debug(">>> Entering check_file(filepath=%s)", filepath)
    try:
        with open(filepath, encoding="utf-8") as f:
            logger.error("Exception in check_file(filepath=%s): %s", filepath, str(e), exc_info=True)
            content = f.read()
            logger.debug("check_file(filepath=%s): content → %s", filepath, content)

        tree = ast.parse(content, filename=str(filepath))
        logger.debug("check_file(filepath=%s): tree → %s", filepath, tree)
        checker = ContextManagerClassDecoratorChecker(str(filepath))
        logger.debug("check_file(filepath=%s): checker → %s", filepath, checker)
        checker.visit(tree)
        return checker.errors
    except Exception as e:
        logger.debug("<<< Exiting check_file(filepath=%s)", filepath)
        return [f"{filepath}: Error parsing file: {e}"]


def main() -> int:
    """Main entry point."""
    logger.debug(">>> Entering main()")
    if len(sys.argv) < 2:
        print("Usage: check_contextmanager_class_decorators.py <file_or_directory>...")
        return 1

    all_errors = []
    logger.debug("main(): all_errors → %s", all_errors)

    for arg in sys.argv[1:]:
        path = Path(arg)
        logger.debug("main(): path → %s", path)
        if path.is_file() and path.suffix == ".py":
            if "test" in str(path):  # Only check test files
                all_errors.extend(check_file(path))
            else:
                print(f"Skipping non-test file: {path}")
        elif path.is_dir():
            for py_file in path.rglob("*.py"):
                if "test" in str(py_file):  # Only check test files
                    all_errors.extend(check_file(py_file))

    if all_errors:
        print("Found problematic context manager class decorators:")
        for error in all_errors:
            print(f"  {error}")
        return 1

    logger.debug("<<< Exiting main()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
