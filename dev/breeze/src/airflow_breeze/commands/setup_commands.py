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

import hashlib
import json
import os
import shutil
import subprocess
import sys
import textwrap
from copy import copy
from pathlib import Path
from typing import Any

import click
from click import Context
from rich.console import Console

from airflow_breeze import NAME, VERSION
from airflow_breeze.commands.common_options import (
    option_answer,
    option_backend,
    option_dry_run,
    option_llm_model,
    option_mysql_version,
    option_postgres_version,
    option_python,
    option_terminal_multiplexer,
    option_verbose,
)
from airflow_breeze.commands.developer_commands import option_auth_manager
from airflow_breeze.commands.main_command import main
from airflow_breeze.utils.cache import check_if_cache_exists, delete_cache, touch_cache_file
from airflow_breeze.utils.click_utils import BreezeGroup
from airflow_breeze.utils.confirm import STANDARD_TIMEOUT, Answer, user_confirm
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.custom_param_types import BetterChoice
from airflow_breeze.utils.docker_command_utils import VOLUMES_FOR_SELECTED_MOUNTS
from airflow_breeze.utils.path_utils import (
    AIRFLOW_ROOT_PATH,
    BREEZE_IMAGES_PATH,
    BREEZE_ROOT_PATH,
    BREEZE_SOURCES_PATH,
    SCRIPTS_CI_DOCKER_COMPOSE_LOCAL_YAML_PATH,
    get_installation_airflow_sources,
    get_installation_sources_config_metadata_hash,
    get_used_airflow_sources,
    get_used_sources_setup_metadata_hash,
)
from airflow_breeze.utils.recording import generating_command_images
from airflow_breeze.utils.reinstall import reinstall_breeze, warn_non_editable
from airflow_breeze.utils.run_utils import run_command
from airflow_breeze.utils.shared_options import get_dry_run, get_verbose
from airflow_breeze.utils.visuals import ASCIIART, ASCIIART_STYLE
import logging
logger = logging.getLogger(__name__)


@click.group(cls=BreezeGroup, name="setup", help="Tools that developers can use to configure Breeze")
def setup_group():
    logger.debug(">>> Entering setup_group()")
    pass
    logger.debug("<<< Exiting setup_group()")


@click.option(
    "-a",
    "--use-current-airflow-sources",
    is_flag=True,
    help="Use current workdir Airflow sources for upgrade"
    + (f" rather than {get_installation_airflow_sources()}." if not generating_command_images() else "."),
)
@setup_group.command(
    name="self-upgrade",
    help=f"Self upgrade Breeze. By default it re-installs Breeze from {get_installation_airflow_sources()}."
    if not generating_command_images()
    else "Self upgrade Breeze.",
)
def self_upgrade(use_current_airflow_sources: bool):
    logger.debug(">>> Entering self_upgrade(use_current_airflow_sources=%s)", use_current_airflow_sources)
    if use_current_airflow_sources:
        airflow_sources: Path | None = get_used_airflow_sources()
    else:
        airflow_sources = get_installation_airflow_sources()
        logger.debug("self_upgrade(use_current_airflow_sources=%s): airflow_sources → %s", use_current_airflow_sources, airflow_sources)
    if airflow_sources is not None:
        breeze_sources = airflow_sources / "dev" / "breeze"
        reinstall_breeze(breeze_sources, re_run=False)
        logger.debug("self_upgrade(use_current_airflow_sources=%s): breeze_sources → %s", use_current_airflow_sources, breeze_sources)
    else:
        warn_non_editable()
        sys.exit(1)
        logger.debug("<<< Exiting self_upgrade(use_current_airflow_sources=%s)", use_current_airflow_sources)


@setup_group.command(name="autocomplete")
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Force autocomplete setup even if already setup before (overrides the setup).",
)
@option_verbose
@option_dry_run
@option_answer
def autocomplete(force: bool):
    """
    Enables autocompletion of breeze commands.
    """
    logger.debug(">>> Entering autocomplete(force=%s)", force)
    # Determine if the shell is bash/zsh/powershell. It helps to build the autocomplete path
    detected_shell = os.environ.get("SHELL")
    detected_shell = None if detected_shell is None else Path(detected_shell).name
    logger.debug("autocomplete(force=%s): detected_shell → %s", force, detected_shell)
    if detected_shell not in ["bash", "zsh", "fish"]:
        console_print(f"\n[error] The shell {detected_shell} is not supported for autocomplete![/]\n")
        sys.exit(1)
    console_print(f"Installing {detected_shell} completion for local user")
    autocomplete_path = BREEZE_ROOT_PATH / "autocomplete" / f"{NAME}-complete-{detected_shell}.sh"
    logger.debug("autocomplete(force=%s): autocomplete_path → %s", force, autocomplete_path)
    console_print(f"[info]Activation command script is available here: {autocomplete_path}[/]\n")
    console_print(f"[warning]We need to add above script to your {detected_shell} profile.[/]\n")
    given_answer = user_confirm(
        "Should we proceed with modifying the script?", default_answer=Answer.NO, timeout=STANDARD_TIMEOUT
    )
    if given_answer == Answer.YES:
        if detected_shell == "bash":
            script_path = str(Path("~").expanduser() / ".bash_completion")
            logger.debug("autocomplete(force=%s): script_path → %s", force, script_path)
            command_to_execute = f"source {autocomplete_path}"
            logger.debug("autocomplete(force=%s): command_to_execute → %s", force, command_to_execute)
            write_to_shell(command_to_execute, script_path, force)
        elif detected_shell == "zsh":
            script_path = str(Path("~").expanduser() / ".zshrc")
            command_to_execute = f"source {autocomplete_path}"
            write_to_shell(command_to_execute, script_path, force)
        elif detected_shell == "fish":
            # Include steps for fish shell
            script_path = str(Path("~").expanduser() / f".config/fish/completions/{NAME}.fish")
            if os.path.exists(script_path) and not force:
                console_print(
                    "\n[warning]Autocompletion is already setup. Skipping. "
                    "You can force autocomplete installation by adding --force/]\n"
                )
            else:
                with open(autocomplete_path) as source_file, open(script_path, "w") as destination_file:
                    logger.error("Exception in autocomplete(force=%s)", force, exc_info=True)
                    for line in source_file:
                        destination_file.write(line)
        else:
            # Include steps for powershell
            subprocess.check_call(["powershell", "Set-ExecutionPolicy Unrestricted -Scope CurrentUser"])
            script_path = (
                subprocess.check_output(["powershell", "-NoProfile", "echo $profile"]).decode("utf-8").strip()
            )
            command_to_execute = f". {autocomplete_path}"
            write_to_shell(command_to_execute=command_to_execute, script_path=script_path, force_setup=force)
    elif given_answer == Answer.NO:
        console_print(
            "\nPlease follow the https://click.palletsprojects.com/en/8.1.x/shell-completion/ "
            "to setup autocompletion for breeze manually if you want to use it.\n"
        )
    else:
        sys.exit(0)
        logger.debug("<<< Exiting autocomplete(force=%s)", force)


@setup_group.command()
@option_verbose
@option_dry_run
def version():
    """Print information about version of apache-airflow-breeze."""
    logger.debug(">>> Entering version()")

    console_print(ASCIIART, style=ASCIIART_STYLE)
    console_print(f"\n[info]Breeze version: {VERSION}[/]")
    console_print(f"[info]Breeze installed from: {get_installation_airflow_sources()}[/]")
    console_print(f"[info]Used Airflow sources : {get_used_airflow_sources()}[/]\n")
    if get_verbose():
        console_print(
            f"[info]Installation sources config hash : {get_installation_sources_config_metadata_hash()}[/]"
        )
        console_print(f"[info]Used sources config hash         : {get_used_sources_setup_metadata_hash()}[/]")
        logger.debug("<<< Exiting version()")


@setup_group.command(name="config")
@option_python
@option_backend
@option_postgres_version
@option_terminal_multiplexer
@option_mysql_version
@option_auth_manager
@option_llm_model
@click.option("-C/-c", "--cheatsheet/--no-cheatsheet", help="Enable/disable cheatsheet.", default=None)
@click.option("-A/-a", "--asciiart/--no-asciiart", help="Enable/disable ASCIIart.", default=None)
@click.option(
    "--colour/--no-colour",
    help="Enable/disable Colour mode (useful for colour blind-friendly communication).",
    default=None,
)
def change_config(
    python: str,
    backend: str,
    terminal_multiplexer: str,
    postgres_version: str,
    mysql_version: str,
    auth_manager: str,
    llm_model: str,
    cheatsheet: bool,
    asciiart: bool,
    colour: bool,
):
    """
    Show/update configuration (Python, Backend, Cheatsheet, ASCIIART).
    """
    asciiart_file = "suppress_asciiart"
    cheatsheet_file = "suppress_cheatsheet"
    colour_file = "suppress_colour"
    if asciiart is not None:
        if asciiart:
            delete_cache(asciiart_file)
            console_print("[info]Enable ASCIIART[/]")
        else:
            touch_cache_file(asciiart_file)
            console_print("[info]Disable ASCIIART[/]")
    if cheatsheet is not None:
        if cheatsheet:
            delete_cache(cheatsheet_file)
            console_print("[info]Enable Cheatsheet[/]")
        elif cheatsheet is not None:
            touch_cache_file(cheatsheet_file)
            console_print("[info]Disable Cheatsheet[/]")
    if colour is not None:
        if colour:
            delete_cache(colour_file)
            console_print("[info]Enable Colour[/]")
        elif colour is not None:
            touch_cache_file(colour_file)
            console_print("[info]Disable Colour[/]")

    def get_suppress_status(file: str):
        logger.debug(">>> Entering get_suppress_status(file=%s)", file)
        logger.debug("<<< Exiting get_suppress_status(file=%s)", file)
        return "disabled" if check_if_cache_exists(file) else "enabled"

    console_print()
    console_print("[info]Current configuration:[/]")
    console_print()
    console_print(f"[info]* Python: {python}[/]")
    console_print(f"[info]* Backend: {backend}[/]")
    console_print(f"[info]* Postgres version: {postgres_version}[/]")
    console_print(f"[info]* MySQL version: {mysql_version}[/]")
    console_print(f"[info]* Terminal multiplexer: {terminal_multiplexer}[/]")
    console_print(f"[info]* Auth Manager: {auth_manager}[/]")
    console_print(f"[info]* LLM Model: {llm_model}[/]")
    console_print()
    console_print(f"[info]* ASCIIART: {get_suppress_status(asciiart_file)}[/]")
    console_print(f"[info]* Cheatsheet: {get_suppress_status(cheatsheet_file)}[/]")
    console_print()
    console_print(f"[info]* Colour: {get_suppress_status(colour_file)}[/]")
    console_print()


def dedent_help(dictionary: dict[str, Any]) -> None:
    """
    Dedent help stored in the dictionary.

    Python 3.13 automatically dedents docstrings retrieved from functions.
    See https://github.com/python/cpython/issues/81283

    However, click uses docstrings in the absence of help strings, and we are using click
    command definition dictionary hash to detect changes in the command definitions, so if the
    help strings are not dedented, the hash will change.

    That's why we must de-dent all the help strings in the command definition dictionary
    before we hash it.
    """
    logger.debug(">>> Entering dedent_help(dictionary=%s)", dictionary)
    for key, value in dictionary.items():
        if isinstance(value, dict):
            dedent_help(value)
        elif key == "help" and isinstance(value, str):
            dictionary[key] = textwrap.dedent(value)
            logger.debug("<<< Exiting dedent_help(dictionary=%s)", dictionary)


def recursively_sort_opts(object: dict[str, Any] | list[Any]) -> None:
    logger.debug(">>> Entering recursively_sort_opts(object=%s)", object)
    if isinstance(object, dict):
        for key in object:
            if key == "opts" and isinstance(object[key], list):
                object[key] = sorted(object[key])
            elif isinstance(object[key], dict):
                recursively_sort_opts(object[key])
            elif isinstance(object[key], list):
                recursively_sort_opts(object[key])
    elif isinstance(object, list):
        for element in object:
            recursively_sort_opts(element)
            logger.debug("<<< Exiting recursively_sort_opts(object=%s)", object)


def dict_hash(dictionary: dict[str, Any], dedent_help_strings: bool = True, sort_opts: bool = True) -> str:
    """
    MD5 hash of a dictionary of configuration for click.

    Sorted and dumped via json to account for random sequence of keys in the dictionary. Also it
    implements a few corrections to the dict because click does not always keep the same sorting order in
    options or produced differently indented help strings.

    :param dictionary: dictionary to hash
    :param dedent_help_strings: whether to dedent help strings before hashing
    :param sort_opts: whether to sort options before hashing
    """
    logger.debug(">>> Entering dict_hash(dictionary=%s,dedent_help_strings=%s,sort_opts=%s)", dictionary, dedent_help_strings, sort_opts)
    if dedent_help_strings:
        dedent_help(dictionary)
    if sort_opts:
        recursively_sort_opts(dictionary)
    # noinspection InsecureHash
    dhash = hashlib.md5()
    logger.debug("dict_hash(dictionary=%s,dedent_help_strings=%s,sort_opts=%s): dhash → %s", dictionary, dedent_help_strings, sort_opts, dhash)
    try:
        encoded = json.dumps(dictionary, sort_keys=True, default=vars).encode()
        logger.debug("dict_hash(dictionary=%s,dedent_help_strings=%s,sort_opts=%s): encoded → %s", dictionary, dedent_help_strings, sort_opts, encoded)
    except TypeError:
        console_print(dictionary)
        raise
    dhash.update(encoded)
    logger.debug("<<< Exiting dict_hash(dictionary=%s,dedent_help_strings=%s,sort_opts=%s)", dictionary, dedent_help_strings, sort_opts)
    return dhash.hexdigest()


def is_short_flag(opt):
    logger.debug(">>> Entering is_short_flag(opt=%s)", opt)
    logger.debug("<<< Exiting is_short_flag(opt=%s)", opt)
    return len(opt) == 2 and (not opt.startswith("--"))


def validate_params_for_command(command_params, command):
    logger.debug(">>> Entering validate_params_for_command(command_params=%s,command=%s)", command_params, command)
    options_command_map = {}
    logger.debug("validate_params_for_command(command_params=%s,command=%s): options_command_map → %s", command_params, command, options_command_map)
    is_duplicate_found = False
    logger.debug("validate_params_for_command(command_params=%s,command=%s): is_duplicate_found → %s", command_params, command, is_duplicate_found)
    if "params" in command_params:
        for param in command_params["params"]:
            name = param["name"]
            logger.debug("validate_params_for_command(command_params=%s,command=%s): name → %s", command_params, command, name)
            for opt in param["opts"]:
                if is_short_flag(opt):
                    if opt not in options_command_map:
                        options_command_map[opt] = [[command, name]]
                    else:
                        # same flag used in same command
                        console_print(
                            f"[error] {opt} short flag has duplicate short hand commands under command(s): "
                            f"{'breeze ' + command} for parameters "
                            f"{options_command_map[opt][0][1]} and {name}\n"
                        )
                        options_command_map[opt][0][1] = name
                        is_duplicate_found = True
    logger.debug("<<< Exiting validate_params_for_command(command_params=%s,command=%s)", command_params, command)
    return is_duplicate_found


def get_command_hash_dict() -> dict[str, str]:
    logger.debug(">>> Entering get_command_hash_dict()")
    import rich_click

    hashes: dict[str, str] = {}
    with Context(main) as ctx:
        logger.error("Exception in get_command_hash_dict()", exc_info=True)
        the_context_dict = ctx.to_info_dict()
        logger.debug("get_command_hash_dict(): the_context_dict → %s", the_context_dict)
        commands_dict = the_context_dict["command"]["commands"]
        logger.debug("get_command_hash_dict(): commands_dict → %s", commands_dict)
        options = rich_click.rich_click.OPTION_GROUPS
        logger.debug("get_command_hash_dict(): options → %s", options)
        for command in sorted(commands_dict.keys()):
            duplicate_found = validate_params_for_command(commands_dict[command], command)
            logger.debug("get_command_hash_dict(): duplicate_found → %s", duplicate_found)
            if duplicate_found:
                sys.exit(1)
            current_command_dict = commands_dict[command]
            logger.debug("get_command_hash_dict(): current_command_dict → %s", current_command_dict)
            subcommands = current_command_dict.get("commands", {})
            logger.debug("get_command_hash_dict(): subcommands → %s", subcommands)
            if subcommands:
                only_subcommands_with_help = copy(current_command_dict)
                logger.debug("get_command_hash_dict(): only_subcommands_with_help → %s", only_subcommands_with_help)
                only_subcommands_with_help["commands"] = {
                    subcommand: {
                        "name": subcommands[subcommand]["name"],
                        "help": subcommands[subcommand]["help"],
                    }
                    for subcommand in subcommands
                    if subcommands[subcommand].get("help")
                }
                hashes[f"{command}"] = dict_hash(only_subcommands_with_help) + "\n"
            else:
                hashes[f"{command}"] = dict_hash(current_command_dict) + "\n"
            duplicate_found_subcommand = False
            logger.debug("get_command_hash_dict(): duplicate_found_subcommand → %s", duplicate_found_subcommand)
            for subcommand in sorted(subcommands.keys()):
                # Skip hidden commands (e.g., deprecated aliases) from image generation
                if subcommands[subcommand].get("hidden", False):
                    continue
                duplicate_found = validate_params_for_command(
                    commands_dict[command]["commands"][subcommand], command + " " + subcommand
                )
                if duplicate_found:
                    duplicate_found_subcommand = True
                subcommand_click_dict = subcommands[subcommand]
                logger.debug("get_command_hash_dict(): subcommand_click_dict → %s", subcommand_click_dict)
                try:
                    subcommand_rich_click_dict = options[f"breeze {command} {subcommand}"]
                    logger.debug("get_command_hash_dict(): subcommand_rich_click_dict → %s", subcommand_rich_click_dict)
                except KeyError:
                    console_print(
                        f"[error]The `breeze {command} {subcommand}` is missing in rich-click options[/]"
                    )
                    console_print(
                        "[info]Please add it to rich_click.OPTION_GROUPS "
                        "via one of the `*_commands_config.py` "
                        "files in `dev/breeze/src/airflow_breeze/commands`[/]"
                    )
                    sys.exit(1)
                final_dict = {
                    "click_commands": subcommand_click_dict,
                    "rich_click_options": subcommand_rich_click_dict,
                }
                hashes[f"{command}:{subcommand}"] = dict_hash(final_dict) + "\n"
            if duplicate_found_subcommand:
                sys.exit(1)
    logger.debug("<<< Exiting get_command_hash_dict()")
    return hashes


def write_to_shell(command_to_execute: str, script_path: str, force_setup: bool) -> bool:
    logger.debug(">>> Entering write_to_shell(command_to_execute=%s,script_path=%s,force_setup=%s)", command_to_execute, script_path, force_setup)
    skip_check = False
    logger.debug("write_to_shell(command_to_execute=%s,script_path=%s,force_setup=%s): skip_check → %s", command_to_execute, script_path, force_setup, skip_check)
    script_path_file = Path(script_path)
    logger.debug("write_to_shell(command_to_execute=%s,script_path=%s,force_setup=%s): script_path_file → %s", command_to_execute, script_path, force_setup, script_path_file)
    if not script_path_file.exists():
        skip_check = True
    if not skip_check:
        if BREEZE_COMMENT in script_path_file.read_text():
            if not force_setup:
                console_print(
                    "\n[warning]Autocompletion is already setup. Skipping. "
                    "You can force autocomplete installation by adding --force[/]\n"
                )
                return False
            backup(script_path_file)
            remove_autogenerated_code(script_path)
    text = ""
    logger.debug("write_to_shell(command_to_execute=%s,script_path=%s,force_setup=%s): text → %s", command_to_execute, script_path, force_setup, text)
    if script_path_file.exists():
        console_print(f"\nModifying the {script_path} file!\n")
        console_print(f"\nCopy of the original file is held in {script_path}.bak !\n")
        if not get_dry_run():
            backup(script_path_file)
            text = script_path_file.read_text()
    else:
        console_print(f"\nCreating the {script_path} file!\n")
    if not get_dry_run():
        script_path_file.write_text(
            text
            + ("\n" if not text.endswith("\n") else "")
            + START_LINE
            + command_to_execute
            + "\n"
            + END_LINE
        )
    else:
        console_print(f"[info]The autocomplete script would be added to {script_path}[/]")
    console_print(f"\n[warning]Please exit and re-enter your shell or run:[/]\n\n   source {script_path}\n")
    logger.debug("<<< Exiting write_to_shell(command_to_execute=%s,script_path=%s,force_setup=%s)", command_to_execute, script_path, force_setup)
    return True


BREEZE_COMMENT = "Added by Updated Airflow Breeze autocomplete setup"
START_LINE = f"# START: {BREEZE_COMMENT}\n"
END_LINE = f"# END: {BREEZE_COMMENT}\n"


def remove_autogenerated_code(script_path: str):
    logger.debug(">>> Entering remove_autogenerated_code(script_path=%s)", script_path)
    lines = Path(script_path).read_text().splitlines(keepends=True)
    logger.debug("remove_autogenerated_code(script_path=%s): lines → %s", script_path, lines)
    new_lines = []
    pass_through = True
    logger.debug("remove_autogenerated_code(script_path=%s): new_lines → %s", script_path, new_lines)
    logger.debug("remove_autogenerated_code(script_path=%s): pass_through → %s", script_path, pass_through)
    for line in lines:
        if line == START_LINE:
            pass_through = False
        elif line.startswith(END_LINE):
            pass_through = True
        elif pass_through:
            new_lines.append(line)
    Path(script_path).write_text("".join(new_lines))
    logger.debug("<<< Exiting remove_autogenerated_code(script_path=%s)", script_path)


def backup(script_path_file: Path):
    logger.debug(">>> Entering backup(script_path_file=%s)", script_path_file)
    shutil.copy(str(script_path_file), str(script_path_file) + ".bak")
    logger.debug("<<< Exiting backup(script_path_file=%s)", script_path_file)


def get_old_command_hash() -> dict[str, str]:
    logger.debug(">>> Entering get_old_command_hash()")
    command_hash = {}
    logger.debug("get_old_command_hash(): command_hash → %s", command_hash)
    for file in BREEZE_IMAGES_PATH.glob("output_*.txt"):
        command = ":".join(file.name.split("_")[1:])[:-4]
        logger.debug("get_old_command_hash(): command → %s", command)
        command_hash[command] = file.read_text()
    logger.debug("<<< Exiting get_old_command_hash()")
    return command_hash


SCREENSHOT_WIDTH = "120"


def print_difference(dict1: dict[str, str], dict2: dict[str, str]):
    logger.debug(">>> Entering print_difference(dict1=%s,dict2=%s)", dict1, dict2)
    console = Console(width=int(SCREENSHOT_WIDTH), color_system="standard")
    logger.debug("print_difference(dict1=%s,dict2=%s): console → %s", dict1, dict2, console)
    console.print(f"Difference: {set(dict1.items()) ^ set(dict2.items())}")
    logger.debug("<<< Exiting print_difference(dict1=%s,dict2=%s)", dict1, dict2)


def regenerate_help_images_for_all_commands(commands: tuple[str, ...], check_only: bool, force: bool) -> int:
    logger.debug(">>> Entering regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s)", commands, check_only, force)
    console = Console(width=int(SCREENSHOT_WIDTH), color_system="standard")
    logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): console → %s", commands, check_only, force, console)
    if check_only and force:
        console.print("[error]The --check-only flag cannot be used with --force flag.")
        return 2
    if check_only and commands:
        console.print("[error]The --check-only flag cannot be used with --command flag.")
        return 2
    env = os.environ.copy()
    logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): env → %s", commands, check_only, force, env)
    env["AIRFLOW_ROOT_PATH"] = str(AIRFLOW_ROOT_PATH)
    env["RECORD_BREEZE_WIDTH"] = SCREENSHOT_WIDTH
    env["TERM"] = "xterm-256color"
    env["PYTHONPATH"] = str(BREEZE_SOURCES_PATH)
    new_hash_dict = get_command_hash_dict()
    logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): new_hash_dict → %s", commands, check_only, force, new_hash_dict)
    regenerate_all_commands = False
    logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): regenerate_all_commands → %s", commands, check_only, force, regenerate_all_commands)
    commands_list = list(commands)
    logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): commands_list → %s", commands, check_only, force, commands_list)
    if force:
        console.print("[info]Force regeneration all breeze command images")
        commands_list.extend(new_hash_dict.keys())
        regenerate_all_commands = True
    elif commands_list:
        console.print(f"[info]Regenerating breeze command images for specified commands:{commands_list}")
    else:
        old_hash_dict = get_old_command_hash()
        if old_hash_dict == new_hash_dict:
            if check_only:
                console.print(
                    "[bright_blue]The hash dumps old/new are the same. Returning with return code 0."
                )
            else:
                console.print("[bright_blue]Skip generation of SVG images as command hashes are unchanged.")
            return 0
        if check_only:
            console.print("[yellow]The hash files differ. Returning 1")
            print_difference(old_hash_dict, new_hash_dict)
            return 1
        console.print("[yellow]The hash files differ. Regenerating changed commands")
        print_difference(old_hash_dict, new_hash_dict)
        for hash_command in new_hash_dict:
            if hash_command not in old_hash_dict:
                console.print(f"[yellow]New command: {hash_command}")
                commands_list.append(hash_command)
            elif old_hash_dict[hash_command] != new_hash_dict[hash_command]:
                console.print(f"[yellow]Updated command: {hash_command}")
                commands_list.append(hash_command)
            else:
                console.print(f"[bright_blue]Unchanged command: {hash_command}")
        regenerate_all_commands = True
    if regenerate_all_commands:
        env["RECORD_BREEZE_TITLE"] = "Breeze commands"
        env["RECORD_BREEZE_OUTPUT_FILE"] = str(BREEZE_IMAGES_PATH / "output-commands.svg")
        env["RECORD_BREEZE_UNIQUE_ID"] = "breeze-help"
        run_command(
            ["breeze", "--help"],
            env=env,
        )
    for command in commands_list:
        if command != "main":
            subcommands = command.split(":")
            logger.debug("regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s): subcommands → %s", commands, check_only, force, subcommands)
            env["RECORD_BREEZE_TITLE"] = f"Command: {' '.join(subcommands)}"
            env["RECORD_BREEZE_OUTPUT_FILE"] = str(BREEZE_IMAGES_PATH / f"output_{'_'.join(subcommands)}.svg")
            env["RECORD_BREEZE_UNIQUE_ID"] = f"breeze-{'-'.join(subcommands)}"
            run_command(["breeze", *subcommands, "--help"], env=env)
    if regenerate_all_commands:
        for command, hash_txt in new_hash_dict.items():
            (BREEZE_IMAGES_PATH / f"output_{'_'.join(command.split(':'))}.txt").write_text(hash_txt)
        console_print("\n[info]New hash of breeze commands written\n")
    logger.debug("<<< Exiting regenerate_help_images_for_all_commands(commands=%s,check_only=%s,force=%s)", commands, check_only, force)
    return 1


COMMON_PARAM_NAMES = ["--help", "--verbose", "--dry-run", "--answer"]
COMMAND_PATH_PREFIX = "dev/breeze/src/airflow_breeze/commands/"

DEVELOPER_COMMANDS = [
    "start-airflow",
    "build-docs",
    "down",
    "exec",
    "shell",
    "run",
    "cleanup",
    "generate-migration-file",
    "doctor",
]


def command_path(command: str) -> str:
    logger.debug(">>> Entering command_path(command=%s)", command)
    if command in DEVELOPER_COMMANDS:
        return COMMAND_PATH_PREFIX + "developer_commands.py"
    logger.debug("<<< Exiting command_path(command=%s)", command)
    return COMMAND_PATH_PREFIX + command.replace("-", "_") + "_commands.py"


def command_path_config(command: str) -> str:
    logger.debug(">>> Entering command_path_config(command=%s)", command)
    if command in DEVELOPER_COMMANDS:
        return COMMAND_PATH_PREFIX + "developer_commands_config.py"
    logger.debug("<<< Exiting command_path_config(command=%s)", command)
    return COMMAND_PATH_PREFIX + command.replace("-", "_") + "_commands_config.py"


def find_options_in_options_list(option: str, option_list: list[list[str]]) -> int | None:
    logger.debug(">>> Entering find_options_in_options_list(option=%s,option_list=%s)", option, option_list)
    for i, options in enumerate(option_list):
        if option in options:
            return i
    logger.debug("<<< Exiting find_options_in_options_list(option=%s,option_list=%s)", option, option_list)
    return None


def errors_detected_in_params(command: str, subcommand: str | None, command_dict: dict[str, Any]) -> bool:
    logger.debug(">>> Entering errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s)", command, subcommand, command_dict)
    import rich_click

    console_print(
        f"[info]Checking if params are in groups for specified command :{command}"
        + (f" {subcommand}." if subcommand else ".")
    )
    errors_detected = False
    logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): errors_detected → %s", command, subcommand, command_dict, errors_detected)
    options = rich_click.rich_click.OPTION_GROUPS
    logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): options → %s", command, subcommand, command_dict, options)
    rich_click_key = "breeze " + command + (f" {subcommand}" if subcommand else "")
    logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): rich_click_key → %s", command, subcommand, command_dict, rich_click_key)
    if rich_click_key not in options:
        console_print(
            f"[error]The command `{rich_click_key}` not found in dictionaries "
            f"defined in rich click configuration."
        )
        console_print(f"[warning]Please add it to the `{command_path_config(command)}`.")
        logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): defined_param_names → %s", command, subcommand, command_dict, defined_param_names)
        logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): rich_click_param_groups → %s", command, subcommand, command_dict, rich_click_param_groups)
        return True
    rich_click_param_groups = options[rich_click_key]
    defined_param_names = [
        param["opts"] for param in command_dict["params"] if param["param_type_name"] == "option"
    ]
    for group in rich_click_param_groups:
        if "options" in group:
            for param in group["options"]:
                index = find_options_in_options_list(param, defined_param_names)
                logger.debug("errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s): index → %s", command, subcommand, command_dict, index)
                if index is not None:
                    del defined_param_names[index]
                else:
                    console_print(
                        f"[error]Parameter `{param}` is not defined as option in {command_path(command)} in "
                        f"`{rich_click_key}`, but is present in the "
                        f"`{rich_click_key}` group in `{command_path_config(command)}`."
                    )
                    console_print(
                        "[warning]Please remove it from there or add parameter in "
                        "the command. NOTE! This error might be printed when the option is"
                        "added twice in the command definition!."
                    )
                    errors_detected = True
    for param in COMMON_PARAM_NAMES:
        index = find_options_in_options_list(param, defined_param_names)
        if index is not None:
            del defined_param_names[index]
    if defined_param_names:
        for param in defined_param_names:
            console_print(
                f"[error]Parameter `{param}` is defined in `{command_path(command)}` in "
                f"`{rich_click_key}`, but does not belong to any group options "
                f"in `{rich_click_key}` group in `{command_path_config(command)}` and is not common."
            )
            console_print("[warning]Please add it to relevant group or create new group there.")
        errors_detected = True
    logger.debug("<<< Exiting errors_detected_in_params(command=%s,subcommand=%s,command_dict=%s)", command, subcommand, command_dict)
    return errors_detected


def check_that_all_params_are_in_groups(commands: tuple[str, ...]) -> int:
    logger.debug(">>> Entering check_that_all_params_are_in_groups(commands=%s)", commands)
    Console(width=int(SCREENSHOT_WIDTH), color_system="standard")
    env = os.environ.copy()
    logger.debug("check_that_all_params_are_in_groups(commands=%s): env → %s", commands, env)
    env["AIRFLOW_ROOT_PATH"] = str(AIRFLOW_ROOT_PATH)
    env["RECORD_BREEZE_WIDTH"] = SCREENSHOT_WIDTH
    env["TERM"] = "xterm-256color"
    env["PYTHONPATH"] = str(BREEZE_SOURCES_PATH)
    with Context(main) as ctx:
        logger.error("Exception in check_that_all_params_are_in_groups(commands=%s)", commands, exc_info=True)
        the_context_dict = ctx.to_info_dict()
        logger.debug("check_that_all_params_are_in_groups(commands=%s): the_context_dict → %s", commands, the_context_dict)
    commands_dict = the_context_dict["command"]["commands"]
    logger.debug("check_that_all_params_are_in_groups(commands=%s): commands_dict → %s", commands, commands_dict)
    if commands:
        commands_list = list(commands)
        logger.debug("check_that_all_params_are_in_groups(commands=%s): commands_list → %s", commands, commands_list)
    else:
        commands_list = commands_dict.keys()
    errors_detected = False
    logger.debug("check_that_all_params_are_in_groups(commands=%s): errors_detected → %s", commands, errors_detected)
    for command in commands_list:
        current_command_dict = commands_dict[command]
        logger.debug("check_that_all_params_are_in_groups(commands=%s): current_command_dict → %s", commands, current_command_dict)
        if "commands" in current_command_dict:
            subcommands = current_command_dict["commands"]
            logger.debug("check_that_all_params_are_in_groups(commands=%s): subcommands → %s", commands, subcommands)
            for subcommand in sorted(subcommands.keys()):
                # Skip hidden commands (e.g., deprecated aliases) from param group validation
                if subcommands[subcommand].get("hidden", False):
                    continue
                if errors_detected_in_params(command, subcommand, subcommands[subcommand]):
                    errors_detected = True
        else:
            if errors_detected_in_params(command, None, current_command_dict):
                errors_detected = True
    logger.debug("<<< Exiting check_that_all_params_are_in_groups(commands=%s)", commands)
    return 1 if errors_detected else 0


@setup_group.command(name="regenerate-command-images", help="Regenerate breeze command images.")
@click.option("--force", is_flag=True, help="Forces regeneration of all images", envvar="FORCE")
@click.option(
    "--check-only",
    is_flag=True,
    help="Only check if some images need to be regenerated. Return 0 if no need or 1 if needed. "
    "Cannot be used together with --command flag or --force.",
    envvar="CHECK_ONLY",
)
@click.option(
    "--command",
    help="Command(s) to regenerate images for (optional, might be repeated)",
    show_default=True,
    multiple=True,
    type=BetterChoice(sorted(list(get_old_command_hash().keys()))),
)
@option_verbose
@option_dry_run
def regenerate_command_images(command: tuple[str, ...], force: bool, check_only: bool):
    logger.debug(">>> Entering regenerate_command_images(command=%s,force=%s,check_only=%s)", command, force, check_only)
    return_code = regenerate_help_images_for_all_commands(
        commands=command, check_only=check_only, force=force
    )
    logger.debug("regenerate_command_images(command=%s,force=%s,check_only=%s): return_code → %s", command, force, check_only, return_code)
    logger.debug("regenerate_command_images(command=%s,force=%s,check_only=%s): commands → %s", command, force, check_only, commands)
    sys.exit(return_code)
    logger.debug("<<< Exiting regenerate_command_images(command=%s,force=%s,check_only=%s)", command, force, check_only)


@setup_group.command(name="check-all-params-in-groups", help="Check that all parameters are put in groups.")
@click.option(
    "--command",
    help="Command(s) to regenerate images for (optional, might be repeated)",
    show_default=True,
    multiple=True,
    type=BetterChoice(sorted(list(get_old_command_hash().keys()))),
)
@option_verbose
@option_dry_run
def check_all_params_in_groups(command: tuple[str, ...]):
    logger.debug(">>> Entering check_all_params_in_groups(command=%s)", command)
    return_code = check_that_all_params_are_in_groups(commands=command)
    logger.debug("check_all_params_in_groups(command=%s): return_code → %s", command, return_code)
    sys.exit(return_code)
    logger.debug("<<< Exiting check_all_params_in_groups(command=%s)", command)


def _insert_documentation(file_path: Path, content: list[str], header: str, footer: str):
    logger.debug(">>> Entering _insert_documentation(file_path=%s,content=%s,header=%s,footer=%s)", file_path, content, header, footer)
    text = file_path.read_text().splitlines(keepends=True)
    logger.debug("_insert_documentation(file_path=%s,content=%s,header=%s,footer=%s): text → %s", file_path, content, header, footer, text)
    replacing = False
    result: list[str] = []
    logger.debug("_insert_documentation(file_path=%s,content=%s,header=%s,footer=%s): replacing → %s", file_path, content, header, footer, replacing)
    for line in text:
        if line.strip().startswith(header.strip()):
            replacing = True
            result.append(line)
            result.extend(content)
        if line.strip().startswith(footer.strip()):
            replacing = False
        if not replacing:
            result.append(line)
    src = "".join(result)
    logger.debug("_insert_documentation(file_path=%s,content=%s,header=%s,footer=%s): src → %s", file_path, content, header, footer, src)
    file_path.write_text(src)
    logger.debug("<<< Exiting _insert_documentation(file_path=%s,content=%s,header=%s,footer=%s)", file_path, content, header, footer)


@setup_group.command(
    name="synchronize-local-mounts",
    help="Synchronize local mounts between python files and docker compose yamls.",
)
@option_verbose
@option_dry_run
def synchronize_local_mounts():
    logger.debug(">>> Entering synchronize_local_mounts()")
    logger.debug("synchronize_local_mounts(): mounts_header → %s", mounts_header)
    console_print("[info]Synchronizing local mounts between python files and docker compose yamls.[/]")
    mounts_header = (
        "        # START automatically generated volumes from "
        "VOLUMES_FOR_SELECTED_MOUNTS in docker_command_utils.py"
    )
    mounts_footer = (
        "        # END automatically generated volumes from "
        "VOLUMES_FOR_SELECTED_MOUNTS in docker_command_utils.py"
    )
    prefix = "      "
    logger.debug("synchronize_local_mounts(): prefix → %s", prefix)
    volumes = []
    logger.debug("synchronize_local_mounts(): volumes → %s", volumes)
    for src, dest in VOLUMES_FOR_SELECTED_MOUNTS:
        volumes.extend(
            [
                prefix + "- type: bind\n",
                prefix + f"  source: ../../../{src}\n",
                prefix + f"  target: {dest}\n",
            ]
        )
    _insert_documentation(SCRIPTS_CI_DOCKER_COMPOSE_LOCAL_YAML_PATH, volumes, mounts_header, mounts_footer)
    logger.debug("<<< Exiting synchronize_local_mounts()")
    console_print("[success]Synchronized local mounts.[/]")
