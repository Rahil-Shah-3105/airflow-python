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

import os
from pathlib import Path

from airflow_breeze.utils.path_utils import (
    AIRFLOW_ROOT_PATH,
)
import logging
logger = logging.getLogger(__name__)

CONSOLE_WIDTH = 180

PROVIDER_DATA_SCHEMA_PATH = AIRFLOW_ROOT_PATH / "airflow" / "provider.yaml.schema.json"


def _filepath_to_module(filepath: str):
    logger.debug(">>> Entering _filepath_to_module(filepath=%s)", filepath)
    logger.debug("<<< Exiting _filepath_to_module(filepath=%s)", filepath)
    return str(Path(filepath).relative_to(AIRFLOW_ROOT_PATH)).replace("/", ".")


def pretty_format_path(path: str, start: str) -> str:
    """Formats path nicely."""
    logger.debug(">>> Entering pretty_format_path(path=%s,start=%s)", path, start)
    relpath = os.path.relpath(path, start)
    logger.debug("pretty_format_path(path=%s,start=%s): relpath → %s", path, start, relpath)
    if relpath == path:
        return path
    logger.debug("<<< Exiting pretty_format_path(path=%s,start=%s)", path, start)
    return f"{start}/{relpath}"


def prepare_code_snippet(file_path: str, line_no: int, context_lines_count: int = 5) -> str:
    """
    Prepare code snippet with line numbers and  a specific line marked.

    :param file_path: File name
    :param line_no: Line number
    :param context_lines_count: The number of lines that will be cut before and after.
    :return: str
    """
    logger.debug(">>> Entering prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)
    with open(file_path) as text_file:
        logger.error("Exception in prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count, exc_info=True)
        # Highlight code
        code = text_file.read()
        logger.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): code → %s", file_path, line_no, context_lines_count, code)
        code_lines = code.splitlines()
        logger.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): code_lines → %s", file_path, line_no, context_lines_count, code_lines)
        # Prepend line number
        code_lines = [
            f">{lno:3} | {line}" if line_no == lno else f"{lno:4} | {line}"
            for lno, line in enumerate(code_lines, 1)
        ]
        # # Cut out the snippet
        start_line_no = max(0, line_no - context_lines_count - 1)
        logger.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): start_line_no → %s", file_path, line_no, context_lines_count, start_line_no)
        end_line_no = line_no + context_lines_count
        logger.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): end_line_no → %s", file_path, line_no, context_lines_count, end_line_no)
        code_lines = code_lines[start_line_no:end_line_no]
        # Join lines
        code = "\n".join(code_lines)
    logger.debug("<<< Exiting prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)
    return code
