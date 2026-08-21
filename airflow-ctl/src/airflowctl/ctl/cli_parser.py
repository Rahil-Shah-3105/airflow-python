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
"""
Produce a CLI parser object from Airflow CLI command configuration.

.. seealso:: :mod:`airflowctl.ctl.cli_config`
"""

from __future__ import annotations

import argparse
import logging
from argparse import Action
from collections.abc import Iterable
from functools import cache
from typing import TYPE_CHECKING

import lazy_object_proxy
from rich_argparse import HelpPreviewAction, RawTextRichHelpFormatter, RichHelpFormatter

from airflowctl.ctl.cli_config import (
    ActionCommand,
    DefaultHelpParser,
    GroupCommand,
    GroupCommandParser,
    core_commands,
)
from airflowctl.exceptions import AirflowCtlException
from airflowctl.utils.helpers import partition

if TYPE_CHECKING:
    from airflowctl.ctl.cli_config import (
        Arg,
        CLICommand,
    )

airflow_commands = core_commands.copy()  # make a copy to prevent bad interactions in tests

log = logging.getLogger(__name__)


ALL_COMMANDS_DICT: dict[str, CLICommand] = {
    sp.name: GroupCommandParser.from_group_command(sp) if isinstance(sp, GroupCommand) else sp
    for sp in airflow_commands
}


class AirflowHelpFormatter(RichHelpFormatter):
    """
    Custom help formatter to display help message.

    It displays simple commands and groups of commands in separate sections.
    """

    def _iter_indented_subactions(self, action: Action):
        log.debug(">>> Entering _iter_indented_subactions(action=%s)", action)
        if isinstance(action, argparse._SubParsersAction):
            self._indent()
            subactions = action._get_subactions()
            log.debug("_iter_indented_subactions(self=%s,action=%s): subactions → %s", self, action, subactions)
            log.debug("_iter_indented_subactions(action=%s): subactions → %s", action, subactions)
            action_subcommands, group_subcommands = partition(
                lambda d: isinstance(ALL_COMMANDS_DICT[d.dest], GroupCommandParser), subactions
            )
            yield Action([], f"\n{' ':{self._current_indent}}Groups", nargs=0)
            self._indent()
            yield from group_subcommands
            self._dedent()

            yield Action([], f"\n{' ':{self._current_indent}}Commands:", nargs=0)
            self._indent()
            yield from action_subcommands
            self._dedent()
            self._dedent()
        else:
            yield from super()._iter_indented_subactions(action)

            log.debug("<<< Exiting _iter_indented_subactions(action=%s)", action)

class LazyRichHelpFormatter(RawTextRichHelpFormatter):
    """
    Custom help formatter to display help message.

    It resolves lazy help string before printing it using rich.
    """

    def add_argument(self, action: Action) -> None:
        log.debug(">>> Entering add_argument(action=%s)", action)
        if isinstance(action.help, lazy_object_proxy.Proxy):
            action.help = str(action.help)
        log.debug("<<< Exiting add_argument(action=%s)", action)
        return super().add_argument(action)


def add_preview_action(parser: argparse.ArgumentParser) -> None:
    """Add preview action to parser."""
    log.debug(">>> Entering add_preview_action(parser=%s)", parser)
    log.debug("add_preview_action(parser=%s): action → %s", parser, action)
    parser.add_argument(
        "--preview",
        action=HelpPreviewAction,
    )


@cache
def get_parser() -> argparse.ArgumentParser:
    """Create and returns command line argument parser."""
    log.debug(">>> Entering get_parser()")
    parser = DefaultHelpParser(prog="airflowctl", formatter_class=AirflowHelpFormatter)
    log.debug("get_parser(): parser → %s", parser)
    add_preview_action(parser)
    subparsers = parser.add_subparsers(dest="subcommand", metavar="GROUP_OR_COMMAND")
    log.debug("get_parser(): subparsers → %s", subparsers)
    subparsers.required = True
    log.debug("get_parser(): subparsers.required → %s", subparsers.required)

    for _, sub in sorted(ALL_COMMANDS_DICT.items()):
        _add_command(
            subparsers, GroupCommandParser.from_group_command(sub) if isinstance(sub, GroupCommand) else sub
        )

    log.debug("<<< Exiting get_parser()")
    return parser


def _sort_args(args: Iterable[Arg]) -> Iterable[Arg]:
    """Sort subcommand optional args, keep positional args."""
    log.debug(">>> Entering _sort_args(args=%s)", args)

    log.debug("<<< Exiting _sort_args(args=%s)", args)
    def get_long_option(arg: Arg):
        """Get long option from Arg.flags."""
        log.debug(">>> Entering get_long_option(arg=%s)", arg)
        log.debug("<<< Exiting get_long_option(arg=%s)", arg)
        return arg.flags[0] if len(arg.flags) == 1 else arg.flags[1]

    positional, optional = partition(lambda x: x.flags[0].startswith("-"), args)
    yield from positional
    yield from sorted(optional, key=lambda x: get_long_option(x).lower())


def _add_command(subparsers: argparse._SubParsersAction, sub: CLICommand) -> None:
    log.debug(">>> Entering _add_command(subparsers=%s,sub=%s)", subparsers, sub)
    if isinstance(sub, ActionCommand) and sub.hide:
        sub_proc = subparsers.add_parser(sub.name, epilog=sub.epilog)
        log.debug("_add_command(subparsers=%s,sub=%s): sub_proc → %s", subparsers, sub, sub_proc)
    else:
        sub_proc = subparsers.add_parser(
            sub.name, help=sub.help, description=sub.description or sub.help, epilog=sub.epilog
        )
    add_preview_action(sub_proc)
    sub_proc.formatter_class = LazyRichHelpFormatter
    log.debug("_add_command(subparsers=%s,sub=%s): sub_proc.formatter_class → %s", subparsers, sub, sub_proc.formatter_class)

    if isinstance(sub, GroupCommandParser):
        _add_group_command(sub, sub_proc)
    elif isinstance(sub, ActionCommand):
        _add_action_command(sub, sub_proc)
    else:
        log.debug("<<< Exiting _add_command(subparsers=%s,sub=%s)", subparsers, sub)
        raise AirflowCtlException("Invalid command definition.")


def _add_action_command(sub: ActionCommand, sub_proc: argparse.ArgumentParser) -> None:
    log.debug(">>> Entering _add_action_command(sub=%s,sub_proc=%s)", sub, sub_proc)
    for arg in _sort_args(sub.args):
        arg.add_to_parser(sub_proc)
    sub_proc.set_defaults(func=sub.func)
    log.debug("_add_action_command(sub=%s,sub_proc=%s): sub_proc → %s", sub, sub_proc, sub_proc)

    log.debug("<<< Exiting _add_action_command(sub=%s,sub_proc=%s)", sub, sub_proc)

def _add_group_command(sub: GroupCommandParser, sub_proc: argparse.ArgumentParser) -> None:
    log.debug(">>> Entering _add_group_command(sub=%s,sub_proc=%s)", sub, sub_proc)
    subcommands = sub.subcommands
    log.debug("_add_group_command(sub=%s,sub_proc=%s): subcommands → %s", sub, sub_proc, subcommands)
    sub_subparsers = sub_proc.add_subparsers(dest="subcommand", metavar="COMMAND")
    log.debug("_add_group_command(sub=%s,sub_proc=%s): sub_subparsers → %s", sub, sub_proc, sub_subparsers)
    sub_subparsers.required = True
    for command in sorted(subcommands, key=lambda x: x.name):
        log.debug("_add_group_command(sub=%s,sub_proc=%s): sub_subparsers.required → %s", sub, sub_proc, sub_subparsers.required)
        log.debug("<<< Exiting _add_group_command(sub=%s,sub_proc=%s)", sub, sub_proc)
        _add_command(sub_subparsers, command)
