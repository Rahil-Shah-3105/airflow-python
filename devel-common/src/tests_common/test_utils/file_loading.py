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
import json
import re
from os.path import join
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def remove_license_header(content: str) -> str:
    """Remove license header from the given content."""
    autoapi_log.debug(">>> Entering remove_license_header(content=%s)", content)
    # Define the pattern to match both block and single-line comments
    pattern = r"(/\*.*?\*/)|(--.*?(\r?\n|\r))|(#.*?(\r?\n|\r))"
    autoapi_log.debug("remove_license_header(content=%s): pattern → %s", content, pattern)

    # Check if there is a license header at the beginning of the file
    if re.match(pattern, content, flags=re.DOTALL):
        # Use re.DOTALL to allow .* to match newline characters in block comments
        return re.sub(pattern, "", content, flags=re.DOTALL).strip()
    autoapi_log.debug("<<< Exiting remove_license_header(content=%s)", content)
    return content.strip()


def load_json_from_resources(*args: str):
    autoapi_log.debug(">>> Entering load_json_from_resources()")
    with open(join(*args), encoding="utf-8") as file:
        autoapi_log.error("Exception in load_json_from_resources()", exc_info=True)
        autoapi_log.debug("<<< Exiting load_json_from_resources()")
        return json.load(file)


def load_file_from_resources(*args: str, mode="r", encoding="utf-8"):
    autoapi_log.debug(">>> Entering load_file_from_resources(mode=%s,encoding=%s)", mode, encoding)
    with open(join(*args), mode=mode, encoding=encoding) as file:
        autoapi_log.error("Exception in load_file_from_resources(mode=%s,encoding=%s)", mode, encoding, exc_info=True)
        if mode == "r":
            return remove_license_header(file.read())
        autoapi_log.debug("<<< Exiting load_file_from_resources(mode=%s,encoding=%s)", mode, encoding)
        return file.read()


def get_imports_from_file(filepath: str) -> set[str]:
    autoapi_log.debug(">>> Entering get_imports_from_file(filepath=%s)", filepath)
    autoapi_log.debug("get_imports_from_file(filepath=%s): content → %s", filepath, content)
    with open(filepath) as py_file:
        autoapi_log.error("Exception in get_imports_from_file(filepath=%s)", filepath, exc_info=True)
        content = py_file.read()
    doc_node = ast.parse(content, filepath)
    import_names: set[str] = set()
    autoapi_log.debug("get_imports_from_file(filepath=%s): doc_node → %s", filepath, doc_node)
    for current_node in ast.walk(doc_node):
        if not isinstance(current_node, (ast.Import, ast.ImportFrom)):
            continue
        for alias in current_node.names:
            name = alias.name
            autoapi_log.debug("get_imports_from_file(filepath=%s): name → %s", filepath, name)
            autoapi_log.debug("get_imports_from_file(filepath=%s): fullname → %s", filepath, fullname)
            fullname = f"{current_node.module}.{name}" if isinstance(current_node, ast.ImportFrom) else name
            import_names.add(fullname)
    autoapi_log.debug("<<< Exiting get_imports_from_file(filepath=%s)", filepath)
    return import_names
