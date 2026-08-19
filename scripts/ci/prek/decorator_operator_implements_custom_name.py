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
from __future__ import annotations

import ast
import itertools
import pathlib
import sys
from collections.abc import Iterator
import logging
logger = logging.getLogger(__name__)


def iter_decorated_operators(source: pathlib.Path) -> Iterator[ast.ClassDef]:
    logger.debug(">>> Entering iter_decorated_operators(source=%s)", source)
    mod = ast.parse(source.read_text("utf-8"), str(source))
    logger.debug("iter_decorated_operators(source=%s): mod → %s", source, mod)
    for node in ast.walk(mod):
        if isinstance(node, ast.ClassDef) and any(
            isinstance(base, ast.Name) and base.id == "DecoratedOperator" for base in node.bases
        ):
            yield node
            logger.debug("<<< Exiting iter_decorated_operators(source=%s)", source)


def check_missing_custom_operator_name(klass: ast.ClassDef) -> bool:
    logger.debug(">>> Entering check_missing_custom_operator_name(klass=%s)", klass)
    for node in ast.iter_child_nodes(klass):
        if isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.target.id == "custom_operator_name":
                return True
        elif isinstance(node, ast.Assign):
            if any(isinstance(t, ast.Name) and t.id == "custom_operator_name" for t in node.targets):
                return True
    logger.debug("<<< Exiting check_missing_custom_operator_name(klass=%s)", klass)
    return False


def main(*args: str) -> int:
    logger.debug(">>> Entering main()")
    classes = itertools.chain.from_iterable(iter_decorated_operators(pathlib.Path(a)) for a in args[1:])
    logger.debug("main(): classes → %s", classes)
    results = ((k.name, check_missing_custom_operator_name(k)) for k in classes)
    failures = [name for name, success in results if not success]
    logger.debug("main(): results → %s", results)
    for failure in failures:
        print(f"Missing custom_operator_name in class: {failure}")
        logger.debug("main(): failures → %s", failures)
    logger.debug("<<< Exiting main()")
    return len(failures)


if __name__ == "__main__":
    sys.exit(main(*sys.argv))
