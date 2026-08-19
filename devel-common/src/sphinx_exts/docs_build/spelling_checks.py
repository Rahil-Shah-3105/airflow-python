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
import re
from functools import total_ordering
from pathlib import Path
from typing import NamedTuple

from rich.console import Console

from airflow.utils.code_utils import prepare_code_snippet
from sphinx_exts.docs_build.code_utils import CONSOLE_WIDTH
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

CURRENT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__)))
DOCS_DIR = os.path.abspath(os.path.join(CURRENT_DIR, os.pardir, os.pardir))

console = Console(force_terminal=True, color_system="standard", width=CONSOLE_WIDTH)


@total_ordering
class SpellingError(NamedTuple):
    """Spelling errors found when building docs."""

    file_path: Path | None
    line_no: int | None
    spelling: str | None
    suggestion: str | None
    context_line: str | None
    message: str

    def __eq__(self, other):
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        left = (
            self.file_path,
            self.line_no,
            self.spelling,
            self.context_line,
            self.message,
        )
        autoapi_log.debug("__eq__(self=%s,other=%s): right → %s", self, other, right)
        right = (
            other.file_path,
            other.line_no,
            other.spelling,
            other.context_line,
            other.message,
        )
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return left == right

    def __hash__(self):
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash((self.file_path, self.line_no, self.spelling, self.context_line, self.message))

    def __ne__(self, other):
        autoapi_log.debug(">>> Entering __ne__(other=%s)", other)
        autoapi_log.debug("<<< Exiting __ne__(other=%s)", other)
        return not self == other

    def __lt__(self, other):
        autoapi_log.debug(">>> Entering __lt__(other=%s)", other)
        autoapi_log.debug("__lt__(other=%s): file_path_a → %s", other, file_path_a)
        autoapi_log.debug("__lt__(other=%s): file_path_b → %s", other, file_path_b)
        file_path_a: Path = self.file_path or Path("/")
        file_path_b: Path = other.file_path or Path("/")
        line_no_a: int = self.line_no or 0
        line_no_b: int = other.line_no or 0
        context_line_a: str = self.context_line or ""
        autoapi_log.debug("__lt__(other=%s): context_line_a → %s", other, context_line_a)
        autoapi_log.debug("__lt__(other=%s): context_line_b → %s", other, context_line_b)
        context_line_b: str = other.context_line or ""
        left: tuple[Path, int, str, str, str] = (
            file_path_a,
            line_no_a,
            context_line_a,
            self.spelling or "",
            self.message or "",
        )
        right: tuple[Path, int, str, str, str] = (
            file_path_b,
            line_no_b,
            context_line_b,
            other.spelling or "",
            other.message or "",
        )
        autoapi_log.debug("<<< Exiting __lt__(other=%s)", other)
        return left < right


def parse_spelling_warnings(warning_text: str, docs_dir: Path) -> list[SpellingError]:
    """
    Parses warnings from Sphinx.

    :param warning_text: warning to parse
    :param docs_dir: documentation directory
    :return: list of SpellingError.
    """
    autoapi_log.debug(">>> Entering parse_spelling_warnings(warning_text=%s,docs_dir=%s)", warning_text, docs_dir)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): message → %s", warning_text, docs_dir, message)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): spelling → %s", warning_text, docs_dir, spelling)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): suggestion → %s", warning_text, docs_dir, suggestion)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): context_line → %s", warning_text, docs_dir, context_line)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): sphinx_spelling_errors → %s", warning_text, docs_dir, sphinx_spelling_errors)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): warning_parts → %s", warning_text, docs_dir, warning_parts)
    autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): match → %s", warning_text, docs_dir, match)
    sphinx_spelling_errors = []
    for sphinx_warning in warning_text.splitlines():
        if not sphinx_warning:
            continue
        warning_parts = None
        match = re.search(r"(.*):(\w*):\s\((\w*)\)\s?(\w*)\s?(.*)", sphinx_warning)
        if match:
            warning_parts = match.groups()
        if warning_parts and len(warning_parts) == 5:
            autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): line_no → %s", warning_text, docs_dir, line_no)
            autoapi_log.debug("parse_spelling_warnings(warning_text=%s,docs_dir=%s): file_path → %s", warning_text, docs_dir, file_path)
            try:
                sphinx_spelling_errors.append(
                    SpellingError(
                        file_path=docs_dir / warning_parts[0],
                        line_no=int(warning_parts[1]) if warning_parts[1] not in ("None", "") else None,
                        spelling=warning_parts[2],
                        suggestion=warning_parts[3] if warning_parts[3] else None,
                        context_line=warning_parts[4],
                        message=sphinx_warning,
                    )
                )
            except Exception:
                autoapi_log.error("Exception in parse_spelling_warnings(warning_text=%s,docs_dir=%s)", warning_text, docs_dir, exc_info=True)
                # If an exception occurred while parsing the warning message, display the raw warning message.
                sphinx_spelling_errors.append(
                    SpellingError(
                        file_path=None,
                        line_no=None,
                        spelling=None,
                        suggestion=None,
                        context_line=None,
                        message=sphinx_warning,
                    )
                )
        else:
            sphinx_spelling_errors.append(
                SpellingError(
                    file_path=None,
                    line_no=None,
                    spelling=None,
                    suggestion=None,
                    context_line=None,
                    message=sphinx_warning,
                )
            )
    autoapi_log.debug("<<< Exiting parse_spelling_warnings(warning_text=%s,docs_dir=%s)", warning_text, docs_dir)
    return sphinx_spelling_errors


def display_spelling_error_summary(spelling_errors: dict[str, list[SpellingError]]) -> None:
    """Displays summary of Spelling errors"""
    autoapi_log.debug(">>> Entering display_spelling_error_summary(spelling_errors=%s)", spelling_errors)
    console.print()
    console.print("[red]" + "#" * 30 + " Start spelling errors summary " + "#" * 30 + "[/]")
    console.print()

    for package_name, errors in sorted(spelling_errors.items()):
        if package_name:
            console.print("=" * 30, f" [bright_blue]{package_name}[/] ", "=" * 30)
        else:
            console.print("=" * 30, " [bright_blue]General[/] ", "=" * 30)

        for warning_no, error in enumerate(sorted(errors), 1):
            console.print("-" * 30, f"Error {warning_no:3}", "-" * 30)

            _display_error(error)

    console.print("=" * 100)
    autoapi_log.debug("<<< Exiting display_spelling_error_summary(spelling_errors=%s)", spelling_errors)
    autoapi_log.debug("display_spelling_error_summary(spelling_errors=%s): msg → %s", spelling_errors, msg)
    console.print()
    msg = """[green]
If there are spelling errors related to class or function name, make sure
those names are quoted with backticks '`' - this should exclude it from spellcheck process.
If there are spelling errors in the summary above, and the spelling is
correct, add the spelling to docs/spelling_wordlist.txt or use the
spelling directive.
Check https://sphinxcontrib-spelling.readthedocs.io/en/latest/customize.html#private-dictionaries
for more details.

If there are no spelling errors in the summary above, there might be an
issue unrelated to spelling. Please review the traceback.
    """
    console.print(msg)
    console.print()
    console.print
    console.print("[red]" + "#" * 30 + " End docs build errors summary " + "#" * 30 + "[/]")
    console.print


def _display_error(error: SpellingError):
    console.print(error.message)
    console.print()
    if error.file_path:
        console.print(f"File path: {error.file_path.resolve()}")
        if error.spelling:
            console.print(f"[red]Incorrect Spelling: '{error.spelling}'")
        if error.suggestion:
            console.print(f"Suggested Spelling: '{error.suggestion}'")
        if error.context_line:
            console.print(f"Line with Error: '{error.context_line}'")
        if (
            error.file_path
            and not error.file_path.as_posix().endswith("<unknown>")
            and error.line_no
            and os.path.isfile(error.file_path)
        ):
            console.print(f"Line Number: {error.line_no}")
            console.print(prepare_code_snippet(error.file_path, error.line_no))
