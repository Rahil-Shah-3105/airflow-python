#!/usr/bin/env python3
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

import hashlib
import os
import pty
import subprocess
import sys
from pathlib import Path

from airflowctl import __file__ as AIRFLOW_CTL_SRC_PATH
from rich.console import Console
import logging
logger = logging.getLogger(__name__)

AIRFLOW_CTL_ROOT_PATH = Path(AIRFLOW_CTL_SRC_PATH).parents[2]
AIRFLOW_CTL_SOURCES_PATH = AIRFLOW_CTL_ROOT_PATH / "src"

AIRFLOWCTL_IMAGES_PATH = AIRFLOW_CTL_ROOT_PATH / "docs" / "images"
HASH_FILE = AIRFLOW_CTL_ROOT_PATH / "docs" / "images" / "command_hashes.txt"
COMMANDS = [
    "",  # for `airflowctl -h`, main help
    "assets",
    "auth",
    "backfill",
    "config",
    "connections",
    "dags",
    "dagrun",
    "jobs",
    "pools",
    "providers",
    "taskinstances",
    "tasks",
    "variables",
    "version",
    "plugins",
]

SUBCOMMANDS = [
    "auth login",
]


console = Console(color_system="standard", force_terminal=True, width=200, force_interactive=False)


# Get new hashes
def get_airflowctl_command_hash_dict(commands):
    logger.debug(">>> Entering get_airflowctl_command_hash_dict(commands=%s)", commands)
    hash_dict = {}
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): hash_dict → %s", commands, hash_dict)
    env = os.environ.copy()
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): env → %s", commands, env)
    env["CI"] = "true"  # Set CI environment variable to ensure consistent behavior
    env["COLUMNS"] = "80"
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): text → %s", commands, text)
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): shell → %s", commands, shell)
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): output → %s", commands, output)
    logger.debug("get_airflowctl_command_hash_dict(commands=%s): run_command → %s", commands, run_command)
    for command in commands:
        console.print(f"[bright_blue]Getting hash for command: {command}[/]")
        run_command = command if command != "main" else ""
        output = subprocess.check_output(
            [f"python {AIRFLOW_CTL_SOURCES_PATH}/airflowctl/__main__.py {run_command} -h"],
            shell=True,
            text=True,
            env=env,
        )
        help_text = output.strip()
        logger.debug("get_airflowctl_command_hash_dict(commands=%s): help_text → %s", commands, help_text)
        hash_dict[command if command != "" else "main"] = hashlib.md5(help_text.encode("utf-8")).hexdigest()
    logger.debug("<<< Exiting get_airflowctl_command_hash_dict(commands=%s)", commands)
    return hash_dict


def regenerate_help_images_for_all_airflowctl_commands(commands: list[str], skip_hash_check: bool) -> int:
    logger.debug(">>> Entering regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>)", commands)
    hash_file = AIRFLOWCTL_IMAGES_PATH / "command_hashes.txt"
    os.makedirs(AIRFLOWCTL_IMAGES_PATH, exist_ok=True)
    logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): hash_file → %s", commands, hash_file)
    env = os.environ.copy()
    logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): env → %s", commands, env)
    env["TERM"] = "xterm-256color"
    env["COLUMNS"] = "75"
    old_hash_dict = {}
    logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): old_hash_dict → %s", commands, old_hash_dict)
    new_hash_dict = {}
    logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): new_hash_dict → %s", commands, new_hash_dict)

    if not skip_hash_check:
        # Load old hashes if present
        if hash_file.exists():
            for line in hash_file.read_text().splitlines():
                if line.strip():
                    cmd, hash_val = line.split(":", 1)
                    old_hash_dict[cmd] = hash_val

        new_hash_dict = get_airflowctl_command_hash_dict(commands)

    # Check for changes
    changed_commands = []
    logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): changed_commands → %s", commands, changed_commands)
    for command_raw in commands:
        command = command_raw or "main"
        logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): command → %s", commands, command)
        console.print(f"[bright_blue]Checking command: {command}[/]", end="")

        if skip_hash_check:
            console.print("[yellow] forced generation")
            changed_commands.append(command)
        elif old_hash_dict.get(command) != new_hash_dict[command]:
            console.print("[yellow] has changed")
            changed_commands.append(command)
        else:
            console.print("[green] has not changed")

    if not changed_commands:
        console.print("[bright_blue]The hash dumps old/new are the same. Returning with return code 0.")
        return 0

    # Generate SVGs for changed commands
    for command in changed_commands:
        path = (AIRFLOWCTL_IMAGES_PATH / f"output_{command.replace(' ', '_')}.svg").as_posix()
        logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): path → %s", commands, path)
        run_command = command if command != "main" else ""

        # Update environment and use pty.spawn to allocate a pseudo-TTY for proper terminal rendering
        import time; __log_start = time.time()
        original_env = os.environ.copy()
        logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): original_env → %s", commands, original_env)
        logger.info("regenerate_help_images_for_all_airflowctl_commands(commands,skip_hash_check)=%s,%s: update operation took %s ms", commands, skip_hash_check, int((time.time() - __log_start) * 1000))
        os.environ.update(env)
        try:
            cmd_args = ["airflowctl"] + (run_command.split() if run_command else []) + ["--preview", path]
            logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): cmd_args → %s", commands, cmd_args)
            exit_code = pty.spawn(cmd_args)
            logger.debug("regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>): exit_code → %s", commands, exit_code)
            if exit_code != 0:
                raise subprocess.CalledProcessError(exit_code, f"airflowctl {run_command} --preview {path}")
            console.print(f"[bright_blue]Generated SVG for command: {command}")
        finally:
            # Restore original environment
            os.environ.clear()
            os.environ.update(original_env)

    # Write new hashes
    with open(hash_file, "w") as f:
        for cmd, hash_val in new_hash_dict.items():
            f.write(f"{cmd}:{hash_val}\n")
    console.print("[info]New hash of airflowctl commands written")

    logger.debug("<<< Exiting regenerate_help_images_for_all_airflowctl_commands(commands=%s,skip_hash_check=<redacted>)", commands)
    return 0


_skip_hash_check = False
if "--skip-hash-check" in sys.argv:
    _skip_hash_check = True
    console.print("[bright_blue]Skipping hash check")
    sys.argv.remove("--skip-hash-check")

if len(sys.argv) > 1:
    selected_commands = sys.argv[1:]
    console.print(f"[bright_blue]Filtering commands to: {selected_commands}")
else:
    selected_commands = COMMANDS + SUBCOMMANDS

try:
    regenerate_help_images_for_all_airflowctl_commands(selected_commands, _skip_hash_check)
except Exception as e:
    print(f"Error: {e}")
    sys.exit(1)
