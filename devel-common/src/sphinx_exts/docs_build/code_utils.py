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
from contextlib import suppress
from pathlib import Path

from sphinx_exts.provider_yaml_utils import load_package_data
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

AIRFLOW_CONTENT_ROOT_PATH = Path(__file__).parents[4].resolve()
ALL_PROVIDER_YAMLS = load_package_data()
ALL_PROVIDER_YAMLS_WITH_SUSPENDED = load_package_data(include_suspended=True)
DEVEL_COMMON_PATH = AIRFLOW_CONTENT_ROOT_PATH / "devel-common"
GENERATED_PATH = AIRFLOW_CONTENT_ROOT_PATH / "generated"
DOCS_SOURCES_PATH = DEVEL_COMMON_PATH / "src" / "docs"

AIRFLOW_SITE_DIR: str = os.environ.get("AIRFLOW_SITE_DIRECTORY") or ""
PROCESS_TIMEOUT = 15 * 60 * 2

CONSOLE_WIDTH = 250


def prepare_code_snippet(file_path: str, line_no: int, context_lines_count: int = 5) -> str:
    """
    Prepares code snippet.

    :param file_path: file path
    :param line_no: line number
    :param context_lines_count: number of lines of context.
    """
    autoapi_log.debug(">>> Entering prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)

    autoapi_log.error("Exception in prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count, exc_info=True)
    def guess_lexer_for_filename(filename):
        autoapi_log.debug("<<< Exiting prepare_code_snippet(file_path=%s,line_no=%s,context_lines_count=%s)", file_path, line_no, context_lines_count)
        from pygments.lexers import get_lexer_for_filename
        autoapi_log.debug(">>> Entering guess_lexer_for_filename(filename=%s)", filename)
        from pygments.util import ClassNotFound

        try:
            lexer = get_lexer_for_filename(filename)
            autoapi_log.debug("guess_lexer_for_filename(filename=%s): lexer → %s", filename, lexer)
        except ClassNotFound:
            autoapi_log.error("Exception in guess_lexer_for_filename(filename=%s)", filename, exc_info=True)
            from pygments.lexers.special import TextLexer

            lexer = TextLexer()
        autoapi_log.debug("<<< Exiting guess_lexer_for_filename(filename=%s)", filename)
        return lexer

    with open(file_path) as text_file:
        # Highlight code
        code = text_file.read()
        with suppress(ImportError):
            import pygments
            from pygments.formatters.terminal import TerminalFormatter

            code = pygments.highlight(
                code=code, formatter=TerminalFormatter(), lexer=guess_lexer_for_filename(file_path)
            )

        code_lines = code.splitlines()
        # Prepend line number
        code_lines = [f"{line_no:4} | {line}" for line_no, line in enumerate(code_lines, 1)]
        # # Cut out the snippet
        start_line_no = max(0, line_no - context_lines_count)
        end_line_no = line_no + context_lines_count
        code_lines = code_lines[start_line_no:end_line_no]
        # Join lines
        code = "\n".join(code_lines)
    return code


def pretty_format_path(path: str, start: str) -> str:
    """Formats path nicely."""
    autoapi_log.debug(">>> Entering pretty_format_path(path=%s,start=%s)", path, start)
    relpath = os.path.relpath(path, start)
    autoapi_log.debug("pretty_format_path(path=%s,start=%s): relpath → %s", path, start, relpath)
    if relpath == path:
        return path
    autoapi_log.debug("<<< Exiting pretty_format_path(path=%s,start=%s)", path, start)
    return f"{start}/{relpath}"
