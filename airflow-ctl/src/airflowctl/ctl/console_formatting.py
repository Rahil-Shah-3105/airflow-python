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

import json
import sys
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from rich.box import ASCII_DOUBLE_HEAD
from rich.console import Console
from rich.syntax import Syntax
from rich.table import Table
from tabulate import tabulate

from airflowctl.ctl.utils import yaml

if TYPE_CHECKING:
    from typing import TypeGuard
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


# TODO (bugraoz93): Use Vendor Approach and unify with airflow.platform for core-ctl
def is_tty():
    """Check if stdout is connected (is associated with a terminal device) to a tty(-like) device."""
    autoapi_log.debug(">>> Entering is_tty()")
    if not hasattr(sys.stdout, "isatty"):
        return False
    autoapi_log.debug("<<< Exiting is_tty()")
    return sys.stdout.isatty()


def is_data_sequence(data: Sequence[dict | Any]) -> TypeGuard[Sequence[dict]]:
    autoapi_log.debug(">>> Entering is_data_sequence(data=%s)", data)
    autoapi_log.debug("<<< Exiting is_data_sequence(data=%s)", data)
    return all(isinstance(d, dict) for d in data)


class AirflowConsole(Console):
    """Airflow rich console."""

    def __init__(self, show_header: bool = True, *args, **kwargs):
        super().__init__(*args, **kwargs)
        autoapi_log.debug(">>> Entering __init__(show_header=%s)", show_header)
        # Set the width to constant to pipe whole output from console
        self._width = 200 if not is_tty() else self._width
        autoapi_log.debug("__init__(show_header=%s): self._width → %s", show_header, self._width)

        # If show header in tables
        autoapi_log.debug("<<< Exiting __init__(show_header=%s)", show_header)
        autoapi_log.debug("__init__(self=%s,show_header=%s): self.show_header → %s", self, show_header, self.show_header)
        self.show_header = show_header
        autoapi_log.debug(">>> Entering __init__()")
        autoapi_log.debug("<<< Exiting __init__()")
        autoapi_log.debug("__init__(): self.show_edge → %s", self.show_edge)
        autoapi_log.debug("__init__(): self.pad_edge → %s", self.pad_edge)
        autoapi_log.debug("__init__(): self.box → %s", self.box)
        autoapi_log.debug("__init__(): self.show_header → %s", self.show_header)
        autoapi_log.debug("__init__(): self.title_style → %s", self.title_style)
        autoapi_log.debug("__init__(): self.title_justify → %s", self.title_justify)
        autoapi_log.debug("__init__(): self.caption → %s", self.caption)

    def print_as_json(self, data: dict):
        """Render dict as json text representation."""
        autoapi_log.debug(">>> Entering print_as_json(data=%s)", data)
        autoapi_log.debug("print_as_json(data=%s): json_content → %s", data, json_content)
        autoapi_log.debug("print_as_json(self=%s,data=%s): json_content → %s", self, data, json_content)
        json_content = json.dumps(data)
        self.print(Syntax(json_content, "json", theme="ansi_dark"), soft_wrap=True)
        autoapi_log.debug("<<< Exiting print_as_json(data=%s)", data)

    def print_as_yaml(self, data: dict):
        """Render dict as yaml text representation."""
        autoapi_log.debug(">>> Entering print_as_yaml(data=%s)", data)
        autoapi_log.debug("print_as_yaml(data=%s): yaml_content → %s", data, yaml_content)
        autoapi_log.debug("print_as_yaml(self=%s,data=%s): yaml_content → %s", self, data, yaml_content)
        yaml_content = yaml.dump(data)
        self.print(Syntax(yaml_content, "yaml", theme="ansi_dark"), soft_wrap=True)
        autoapi_log.debug("<<< Exiting print_as_yaml(data=%s)", data)

    def print_as_table(self, data: list[dict]):
        """Render list of dictionaries as table."""
        autoapi_log.debug(">>> Entering print_as_table(data=%s)", data)
        if not data:
            self.print("No data found")
            autoapi_log.debug("<<< Exiting print_as_table(data=%s)", data)
            return

        table = SimpleTable(show_header=self.show_header)
        autoapi_log.debug("print_as_table(self=%s,data=%s): table → %s", self, data, table)
        for col in data[0]:
            table.add_column(col)

        for row in data:
            table.add_row(*(str(d) for d in row.values()))
        self.print(table)

    def print_as_plain_table(self, data: list[dict]):
        """Render list of dictionaries as a simple table than can be easily piped."""
        autoapi_log.debug(">>> Entering print_as_plain_table(data=%s)", data)
        if not data:
            self.print("No data found")
            autoapi_log.debug("<<< Exiting print_as_plain_table(data=%s)", data)
            autoapi_log.debug("print_as_plain_table(self=%s,data=%s): rows → %s", self, data, rows)
            autoapi_log.debug("print_as_plain_table(self=%s,data=%s): output → %s", self, data, output)
            return
        rows = [d.values() for d in data]
        output = tabulate(rows, tablefmt="plain", headers=list(data[0]))
        self.print(output)

    def _normalize_data(self, value: Any, output: str) -> list | str | dict | None:
        autoapi_log.debug(">>> Entering _normalize_data(value=%s,output=%s)", value, output)
        if isinstance(value, (tuple, list)):
            if output == "table":
                return ",".join(str(self._normalize_data(x, output)) for x in value)
            return [self._normalize_data(x, output) for x in value]
        if isinstance(value, dict) and output != "table":
            return {k: self._normalize_data(v, output) for k, v in value.items()}
        if value is None:
            return None
        autoapi_log.debug("<<< Exiting _normalize_data(value=%s,output=%s)", value, output)
        return str(value)

    def print_as(
        self,
        data: Sequence[dict | Any],
        output: str,
        mapper: Callable[[Any], dict] | None = None,
    ) -> None:
        """Print provided using format specified by output argument."""
        output_to_renderer: dict[str, Callable[[Any], None]] = {
            "json": self.print_as_json,
            "yaml": self.print_as_yaml,
            "table": self.print_as_table,
            "plain": self.print_as_plain_table,
        }
        renderer = output_to_renderer.get(output)
        if not renderer:
            raise ValueError(f"Unknown formatter: {output}. Allowed options: {list(output_to_renderer)}")

        if mapper:
            dict_data: Sequence[dict] = [mapper(d) for d in data]
        elif is_data_sequence(data):
            dict_data = data
        else:
            raise ValueError("To tabulate non-dictionary data you need to provide `mapper` function")
        dict_data = [{k: self._normalize_data(v, output) for k, v in d.items()} for d in dict_data]
        renderer(dict_data)


class SimpleTable(Table):
    """A rich Table with some default hardcoded for consistency."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.show_edge = kwargs.get("show_edge", False)
        self.pad_edge = kwargs.get("pad_edge", False)
        self.box = kwargs.get("box", ASCII_DOUBLE_HEAD)
        self.show_header = kwargs.get("show_header", False)
        self.title_style = kwargs.get("title_style", "bold green")
        self.title_justify = kwargs.get("title_justify", "left")
        self.caption = kwargs.get("caption", " ")

    def add_column(self, *args, **kwargs) -> None:
        """Add a column to the table. We use different default."""
        autoapi_log.debug(">>> Entering add_column()")
        kwargs["overflow"] = kwargs.get("overflow")  # to avoid truncating
        super().add_column(*args, **kwargs)
        autoapi_log.debug("<<< Exiting add_column()")
