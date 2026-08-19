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
"""Class responsible for colouring logs based on log level."""

from __future__ import annotations

import re
import sys
from typing import TYPE_CHECKING, Any

from colorlog import ColoredFormatter
from colorlog.escape_codes import esc, escape_codes

from airflow.utils.log.timezone_aware import TimezoneAware

if TYPE_CHECKING:
    from logging import LogRecord
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

DEFAULT_COLORS = {
    "DEBUG": "green",
    "INFO": "",
    "WARNING": "yellow",
    "ERROR": "red",
    "CRITICAL": "red",
}

BOLD_ON = escape_codes["bold"]
BOLD_OFF = esc(22)


class CustomTTYColoredFormatter(ColoredFormatter, TimezoneAware):
    """
    Custom log formatter.

    Extends `colored.ColoredFormatter` by adding attributes
    to message arguments and coloring error traceback.
    """

    def __init__(self, *args, **kwargs):
        autoapi_log.debug(">>> Entering __init__()")
        kwargs["stream"] = sys.stdout or kwargs.get("stream")
        kwargs["log_colors"] = DEFAULT_COLORS
        autoapi_log.debug("<<< Exiting __init__()")
        super().__init__(*args, **kwargs)

    @staticmethod
    def _color_arg(arg: Any) -> str | float | int:
        autoapi_log.debug(">>> Entering _color_arg(arg=%s)", arg)
        if isinstance(arg, (int, float)):
            # In case of %d or %f formatting
            return arg
        autoapi_log.debug("<<< Exiting _color_arg(arg=%s)", arg)
        return BOLD_ON + str(arg) + BOLD_OFF

    @staticmethod
    def _count_number_of_arguments_in_message(record: LogRecord) -> int:
        autoapi_log.debug(">>> Entering _count_number_of_arguments_in_message(record=%s)", record)
        autoapi_log.debug("_count_number_of_arguments_in_message(record=%s): matches → %s", record, matches)
        matches = re.findall(r"%.", record.msg)
        autoapi_log.debug("<<< Exiting _count_number_of_arguments_in_message(record=%s)", record)
        return len(matches) if matches else 0

    def _color_record_args(self, record: LogRecord) -> LogRecord:
        autoapi_log.debug(">>> Entering _color_record_args(record=%s)", record)
        if isinstance(record.args, (tuple, list)):
            record.args = tuple(self._color_arg(arg) for arg in record.args)
        elif isinstance(record.args, dict):
            if self._count_number_of_arguments_in_message(record) > 1:
                # Case of logging.debug("a %(a)d b %(b)s", {'a':1, 'b':2})
                record.args = {key: self._color_arg(value) for key, value in record.args.items()}
            else:
                # Case of single dict passed to formatted string
                record.args = self._color_arg(record.args)  # type: ignore
        elif isinstance(record.args, str):
            record.args = self._color_arg(record.args)
        autoapi_log.debug("<<< Exiting _color_record_args(record=%s)", record)
        return record

    def _color_record_traceback(self, record: LogRecord) -> LogRecord:
        autoapi_log.debug(">>> Entering _color_record_traceback(record=%s)", record)
        if record.exc_info:
            # Cache the traceback text to avoid converting it multiple times
            # (it's constant anyway)
            if not record.exc_text:
                record.exc_text = self.formatException(record.exc_info)

            if record.exc_text:
                record.exc_text = (
                    self._get_escape_code(self.log_colors, record.levelname)
                    + record.exc_text
                    + escape_codes["reset"]
                )

        autoapi_log.debug("<<< Exiting _color_record_traceback(record=%s)", record)
        return record

    def format(self, record: LogRecord) -> str:
        autoapi_log.debug(">>> Entering format(record=%s)", record)
        try:
            if self.stream is not None and self.stream.isatty():
                record = self._color_record_args(record)
                autoapi_log.debug("format(record=%s): record → %s", record, record)
                record = self._color_record_traceback(record)
            return super().format(record)
        except ValueError:  # I/O operation on closed file
            autoapi_log.error("Exception in format(record=%s)", record, exc_info=True)
            from logging import Formatter

            autoapi_log.debug("<<< Exiting format(record=%s)", record)
            return Formatter().format(record)
