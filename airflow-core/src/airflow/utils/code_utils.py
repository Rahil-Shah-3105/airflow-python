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

import contextlib
import functools
import inspect
import os
from pathlib import Path
from typing import Any
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def get_python_source(x: Any) -> str | None:
    """Get Python source (or not), preventing exceptions."""
    autoapi_log.debug(">>> Entering get_python_source(x=%s)", x)
    if isinstance(x, str):
        return x

    if x is None:
        return None

    source_code = None
    autoapi_log.debug("get_python_source(x=%s): source_code → %s", x, source_code)

    if isinstance(x, functools.partial):
        source_code = inspect.getsource(x.func)

    if source_code is None:
        with contextlib.suppress(TypeError):
            autoapi_log.error("Exception in get_python_source(x=%s)", x, exc_info=True)
            source_code = inspect.getsource(x)

    if source_code is None:
        with contextlib.suppress(TypeError, AttributeError):
            source_code = inspect.getsource(x.__call__)

    if source_code is None:
        source_code = f"No source code available for {type(x)}"
    autoapi_log.debug("<<< Exiting get_python_source(x=%s)", x)
    return source_code


def prepare_code_snippet(file_path: Path, line_no: int, context_lines_count: int = 5) -> str:
    """
    Prepare code snippet with line numbers and  a specific line marked.

    :param file_path: File name
    :param line_no: Line number
    :param context_lines_count: The number of lines that will be cut before and after.
    :return: str
    """
    autoapi_log.debug(">>> Entering prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)
    autoapi_log.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): code_lines → %s", file_path, line_no, context_lines_count, code_lines)
    code_lines = file_path.read_text().splitlines()
    # Prepend line number
    code_lines = [
        f">{lno:3} | {line}" if line_no == lno else f"{lno:4} | {line}"
        for lno, line in enumerate(code_lines, 1)
    ]
    # # Cut out the snippet
    start_line_no = max(0, line_no - context_lines_count - 1)
    autoapi_log.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): start_line_no → %s", file_path, line_no, context_lines_count, start_line_no)
    autoapi_log.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): end_line_no → %s", file_path, line_no, context_lines_count, end_line_no)
    end_line_no = line_no + context_lines_count
    code_lines = code_lines[start_line_no:end_line_no]
    # Join lines
    code = "\n".join(code_lines)
    autoapi_log.debug("prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s): code → %s", file_path, line_no, context_lines_count, code)
    autoapi_log.debug("<<< Exiting prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)
    return code


def get_terminal_formatter(**opts):
    """Return the best formatter available in the current terminal."""
    autoapi_log.debug(">>> Entering get_terminal_formatter()")
    if "256" in os.environ.get("TERM", ""):
        from pygments.formatters.terminal256 import Terminal256Formatter

        formatter = Terminal256Formatter(**opts)
        autoapi_log.debug("get_terminal_formatter(): formatter → %s", formatter)
    else:
        from pygments.formatters.terminal import TerminalFormatter

        formatter = TerminalFormatter(**opts)
    autoapi_log.debug("<<< Exiting get_terminal_formatter()")
    return formatter
