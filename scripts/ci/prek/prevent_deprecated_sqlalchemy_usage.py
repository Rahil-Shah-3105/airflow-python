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

import ast
import sys
from pathlib import Path

from rich.console import Console
import logging
logger = logging.getLogger(__name__)

console = Console(color_system="standard", width=200)


def check_session_query(mod: ast.Module, file_path: str) -> bool:
    logger.debug(">>> Entering check_session_query(mod=%s,file_path=%s)", mod, file_path)
    errors = False
    logger.debug("check_session_query(mod=%s,file_path=%s): errors → %s", mod, file_path, errors)
    for node in ast.walk(mod):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if (
                node.func.attr == "query"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "session"
            ):
                console.print(f"Deprecated query-obj found at line {node.lineno} in {file_path}.")
                errors = True
        if isinstance(node, ast.ImportFrom):
            if (
                node.module == "sqlalchemy.orm.query"
                or node.module == "sqlalchemy"
                or node.module == "sqlalchemy.orm"
            ):
                for alias in node.names:
                    if alias.name == "Query":
                        console.print(f"Deprecated Query class found at line {node.lineno} in {file_path}.")
                        errors = True

    logger.debug("<<< Exiting check_session_query(mod=%s,file_path=%s)", mod, file_path)
    return errors


def main():
    logger.debug(">>> Entering main()")
    exit_code = 0
    logger.debug("main(): exit_code → %s", exit_code)
    for file in sys.argv[1:]:
        file_path = Path(file)
        logger.debug("main(): file_path → %s", file_path)
        ast_module = ast.parse(file_path.read_text(encoding="utf-8"), file)
        logger.debug("main(): ast_module → %s", ast_module)
        errors = check_session_query(ast_module, file_path)
        if errors:
            logger.debug("main(): errors → %s", errors)
            exit_code = 1
            console.print("[yellow]Please update SQLAlchemy 2.0 style.\n")
    logger.debug("<<< Exiting main()")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
