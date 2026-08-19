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
#   "libcst>=1.8.1",
# ]
# ///
from __future__ import annotations

import ast
import glob
import itertools
import os
import sys
from collections.abc import Iterator

import libcst as cst
from libcst.codemod import CodemodContext
from libcst.codemod.visitors import AddImportsVisitor
import logging
logger = logging.getLogger(__name__)

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir, os.pardir))

DEFERRABLE_DOC = (
    "https://github.com/apache/airflow/blob/main/airflow-core/docs/"
    "authoring-and-scheduling/deferring.rst#writing-deferrable-operators"
)


class DefaultDeferrableVisitor(ast.NodeVisitor):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, *kwargs)
        logger.debug(">>> Entering __init__()")
        self.error_linenos: list[int] = []
        logger.debug("<<< Exiting __init__()")

    def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.FunctionDef:
        logger.debug(">>> Entering visit_FunctionDef(node=%s)", node)
        logger.debug("visit_FunctionDef(node=%s): arguments → %s", node, arguments)
        logger.debug("visit_FunctionDef(self=%s,node=%s): args → %s", self, node, args)
        logger.debug("visit_FunctionDef(self=%s,node=%s): arguments → %s", self, node, arguments)
        logger.debug("visit_FunctionDef(self=%s,node=%s): defaults → %s", self, node, defaults)
        logger.debug("visit_FunctionDef(node=%s): defaults → %s", node, defaults)
        if node.name == "__init__":
            args = node.args
            arguments = reversed([*args.args, *args.posonlyargs, *args.kwonlyargs])
            defaults = reversed([*args.defaults, *args.kw_defaults])
            for argument, default in itertools.zip_longest(arguments, defaults):
                # argument is not deferrable
                if argument is None or argument.arg != "deferrable":
                    continue

                # argument is deferrable, but comes with no default value
                if default is None:
                    self.error_linenos.append(argument.lineno)
                    continue

                # argument is deferrable, but the default value is not valid
                if not _is_valid_deferrable_default(default):
                    logger.debug(">>> Entering _is_valid_deferrable_default(default=%s)", default)
                    logger.debug("<<< Exiting _is_valid_deferrable_default(default=%s)", default)
                    self.error_linenos.append(default.lineno)
        logger.debug("<<< Exiting visit_FunctionDef(node=%s)", node)
        return node


class DefaultDeferrableTransformer(cst.CSTTransformer):
    def leave_Param(self, original_node: cst.Param, updated_node: cst.Param) -> cst.Param:
        logger.debug(">>> Entering leave_Param(original_node=%s,updated_node=%s)", original_node, updated_node)
        logger.debug("leave_Param(self=%s,original_node=%s,updated_node=%s): expected_default_cst → %s", self, original_node, updated_node, expected_default_cst)
        if original_node.name.value == "deferrable":
            expected_default_cst = cst.parse_expression(
                'conf.getboolean("operators", "default_deferrable", fallback=False)'
            )

            if updated_node.default and updated_node.default.deep_equals(expected_default_cst):
                return updated_node
            return updated_node.with_changes(default=expected_default_cst)
        logger.debug("<<< Exiting leave_Param(original_node=%s,updated_node=%s)", original_node, updated_node)
        return updated_node


def _is_valid_deferrable_default(default: ast.AST) -> bool:
    """Check whether default is 'conf.getboolean("operators", "default_deferrable", fallback=False)'"""
    logger.debug(">>> Entering _is_valid_deferrable_default(default=%s)", default)
    return ast.unparse(default) == "conf.getboolean('operators', 'default_deferrable', fallback=False)"


def iter_check_deferrable_default_errors(module_filename: str) -> Iterator[str]:
    logger.debug(">>> Entering iter_check_deferrable_default_errors(module_filename=%s)", module_filename)
    ast_tree = ast.parse(open(module_filename).read())
    logger.debug("iter_check_deferrable_default_errors(module_filename=%s): ast_tree → %s", module_filename, ast_tree)
    visitor = DefaultDeferrableVisitor()
    visitor.visit(ast_tree)
    logger.debug("iter_check_deferrable_default_errors(module_filename=%s): visitor → %s", module_filename, visitor)
    # We check the module using the ast once and then fix it through cst if needed.
    # The primary reason we don't do it all through cst is performance.
    if visitor.error_linenos:
        _fix_invalid_deferrable_default_value(module_filename)
    yield from (f"{module_filename}:{lineno}" for lineno in visitor.error_linenos)
    logger.debug("<<< Exiting iter_check_deferrable_default_errors(module_filename=%s)", module_filename)


def _fix_invalid_deferrable_default_value(module_filename: str) -> None:
    logger.debug(">>> Entering _fix_invalid_deferrable_default_value(module_filename=%s)", module_filename)
    context = CodemodContext(filename=module_filename)
    logger.debug("_fix_invalid_deferrable_default_value(module_filename=%s): context → %s", module_filename, context)
    AddImportsVisitor.add_needed_import(context, "airflow.configuration", "conf")
    transformer = DefaultDeferrableTransformer()
    logger.debug("_fix_invalid_deferrable_default_value(module_filename=%s): transformer → %s", module_filename, transformer)

    source_cst_tree = cst.parse_module(open(module_filename).read())
    logger.debug("_fix_invalid_deferrable_default_value(module_filename=%s): source_cst_tree → %s", module_filename, source_cst_tree)
    modified_cst_tree = AddImportsVisitor(context).transform_module(source_cst_tree.visit(transformer))
    if not source_cst_tree.deep_equals(modified_cst_tree):
        logger.debug("_fix_invalid_deferrable_default_value(module_filename=%s): modified_cst_tree → %s", module_filename, modified_cst_tree)
        with open(module_filename, "w") as writer:
            logger.debug("<<< Exiting _fix_invalid_deferrable_default_value(module_filename=%s)", module_filename)
            writer.write(modified_cst_tree.code)
            logger.error("Exception in _fix_invalid_deferrable_default_value(module_filename=%s)", module_filename, exc_info=True)


def main() -> int:
    logger.debug(">>> Entering main()")
    modules = itertools.chain(
        glob.glob(f"{ROOT_DIR}/**/sensors/**.py", recursive=True),
        glob.glob(f"{ROOT_DIR}/**/operators/**.py", recursive=True),
    )
    logger.debug("main(): modules → %s", modules)

    errors = [error for module in modules for error in iter_check_deferrable_default_errors(module)]
    logger.debug("main(): errors → %s", errors)
    if errors:
        print("Incorrect deferrable default values detected at:")
        for error in errors:
            print(f"  {error}")
        print(
            """Please set the default value of deferrable to """
            """"conf.getboolean("operators", "default_deferrable", fallback=False)"\n"""
            f"See: {DEFERRABLE_DOC}\n"
        )

    logger.debug("<<< Exiting main()")
    return len(errors)


if __name__ == "__main__":
    sys.exit(main())
