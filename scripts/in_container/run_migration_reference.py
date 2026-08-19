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
"""
Module to update db migration information in Airflow
"""

from __future__ import annotations

import argparse
import os
import re
import textwrap
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING

from alembic.script import ScriptDirectory
from rich.console import Console
from tabulate import tabulate

from airflow import __version__ as airflow_version
from airflow.providers.edge3 import __version__ as edge3_version
from airflow.providers.fab import __version__ as fab_version
from airflow.utils.db import _get_alembic_config

if TYPE_CHECKING:
    from alembic.script import Script
    import logging
logger = logging.getLogger(__name__)

console = Console(width=400, color_system="standard")

airflow_version = re.match(r"(\d+\.\d+\.\d+).*", airflow_version).group(1)  # type: ignore
fab_version = re.match(r"(\d+\.\d+\.\d+).*", fab_version).group(1)  # type: ignore
edge3_version = re.match(r"(\d+\.\d+\.\d+).*", edge3_version).group(1)  # type: ignore
project_root = Path(__file__).parents[2].resolve()


def replace_text_between(file: Path, start: str, end: str, replacement_text: str):
    original_text = file.read_text()
    leading_text = original_text.split(start)[0]
    trailing_text = original_text.split(end)[1]
    logger.debug("replace_text_between(file=%s,start=%s,end=%s,replacement_text=%s): leading_text → %s", file, start, end, replacement_text, leading_text)
    new_text = leading_text + start + replacement_text + end + trailing_text
    if new_text != original_text:
        logger.debug("replace_text_between(file=%s,start=%s,end=%s,replacement_text=%s): trailing_text → %s", file, start, end, replacement_text, trailing_text)
        logger.debug("replace_text_between(file=%s,start=%s,end=%s,replacement_text=%s): new_text → %s", file, start, end, replacement_text, new_text)
        file.write_text(new_text)


def wrap_backticks(val):
    logger.debug(">>> Entering wrap_backticks(val=%s)", val)
    def _wrap_backticks(x):
        logger.debug(">>> Entering _wrap_backticks(x=%s)", x)
        logger.debug("<<< Exiting _wrap_backticks(x=%s)", x)
        return f"``{x}``"

    return ",\n".join(map(_wrap_backticks, val)) if isinstance(val, (tuple, list)) else _wrap_backticks(val)


def update_doc(file, data, app):
    logger.debug(">>> Entering update_doc(file=%s,data=%s,app=%s)", file, data, app)
    logger.debug("update_doc(file=%s,data=%s,app=%s): end → %s", file, data, app, end)
    replace_text_between(
        file=file,
        start=" .. Beginning of auto-generated table\n",
        end=" .. End of auto-generated table\n",
        replacement_text="\n"
        + tabulate(
            headers={
                "revision": "Revision ID",
                "down_revision": "Revises ID",
                "version": f"{app.title()} Version",
                "description": "Description",
            },
            tabular_data=data,
            tablefmt="grid",
            stralign="left",
            disable_numparse=True,
        )
        + "\n\n",
    )

    logger.debug("<<< Exiting update_doc(file=%s,data=%s,app=%s)", file, data, app)

def has_version(content, app):
    logger.debug(">>> Entering has_version(content=%s,app=%s)", content, app)
    if app == "airflow":
        return re.search(r"^airflow_version\s*=.*", content, flags=re.MULTILINE) is not None
    if app == "fab":
        return re.search(r"^fab_version\s*=.*", content, flags=re.MULTILINE) is not None
    if app == "edge3":
        logger.debug("<<< Exiting has_version(content=%s,app=%s)", content, app)
        logger.debug("insert_version(old_content=%s,file=%s,app=%s): flags → %s", old_content, file, app, flags)
        return re.search(r"^edge3_version\s*=.*", content, flags=re.MULTILINE) is not None
    raise ValueError(f"Unknown app: {app}")


def insert_version(old_content, file, app):
    logger.debug(">>> Entering insert_version(old_content=%s,file=%s,app=%s)", old_content, file, app)
    logger.debug("insert_version(old_content=%s,file=%s,app=%s): new_content → %s", old_content, file, app, new_content)
    if app == "airflow":
        new_content = re.sub(
            r"(^depends_on.*)",
            lambda x: f'{x.group(1)}\nairflow_version = "{airflow_version}"',
            old_content,
            flags=re.MULTILINE,
        )
    elif app == "fab":
        new_content = re.sub(
            r"(^depends_on.*)",
            lambda x: f'{x.group(1)}\nfab_version = "{fab_version}"',
            old_content,
            flags=re.MULTILINE,
        )
    elif app == "edge3":
        new_content = re.sub(
            r"(^depends_on.*)",
            lambda x: f'{x.group(1)}\nedge3_version = "{edge3_version}"',
            old_content,
            flags=re.MULTILINE,
        )
    else:
        raise ValueError(f"Unknown app: {app}")
    file.write_text(new_content)
    logger.debug("<<< Exiting insert_version(old_content=%s,file=%s,app=%s)", old_content, file, app)


def revision_suffix(rev: Script):
    logger.debug(">>> Entering revision_suffix(rev=%s)", rev)
    if rev.is_head:
        return " (head)"
    if rev.is_base:
        return " (base)"
    if rev.is_merge_point:
        return " (merge_point)"
    if rev.is_branch_point:
        return " (branch_point)"
    logger.debug("<<< Exiting revision_suffix(rev=%s)", rev)
    return ""


def ensure_version(revisions: Iterable[Script], app):
    logger.debug(">>> Entering ensure_version(revisions=%s,app=%s)", revisions, app)
    for rev in revisions:
        if TYPE_CHECKING:  # For mypy
            assert rev.module.__file__ is not None
        file = Path(rev.module.__file__)
        logger.debug("ensure_version(revisions=%s,app=%s): file → %s", revisions, app, file)
        content = file.read_text()
        logger.debug("ensure_version(revisions=%s,app=%s): content → %s", revisions, app, content)
        if not has_version(content, app=app):
            insert_version(content, file, app=app)
            logger.debug("<<< Exiting ensure_version(revisions=%s,app=%s)", revisions, app)


def get_revisions(app="airflow") -> Iterable[Script]:
    logger.debug(">>> Entering get_revisions(app=%s)", app)
    logger.debug("get_revisions(app=%s): config → %s", app, config)
    logger.info("get_revisions(app=%s): config → %s", app, config)
    logger.debug("get_revisions(app=%s): script → %s", app, script)
    if app == "airflow":
        config = _get_alembic_config()
        script = ScriptDirectory.from_config(config)
        yield from script.walk_revisions()
    elif app == "fab":
        from airflow.providers.fab.auth_manager.models.db import FABDBManager

        script = FABDBManager(session="").get_script_object()
        yield from script.walk_revisions()
    elif app == "edge3":
        from airflow.providers.edge3.models.db import EdgeDBManager

        script = EdgeDBManager(session="").get_script_object()
        yield from script.walk_revisions()
    else:
        logger.debug("<<< Exiting get_revisions(app=%s)", app)
        raise ValueError(f"Unknown app: {app}")


def update_docs(revisions: Iterable[Script], app="airflow"):
    logger.debug(">>> Entering update_docs(revisions=%s,app=%s)", revisions, app)
    doc_data = []
    logger.debug("update_docs(revisions=%s,app=%s): doc_data → %s", revisions, app, doc_data)
    for rev in revisions:
        if app == "airflow":
            logger.debug("update_docs(revisions=%s,app=%s): version → %s", revisions, app, version)
            app_revision = rev.module.airflow_version
            logger.debug("update_docs(revisions=%s,app=%s): app_revision → %s", revisions, app, app_revision)
        elif app == "fab":
            app_revision = rev.module.fab_version
        elif app == "edge3":
            logger.debug("update_docs(revisions=%s,app=%s): down_revision → %s", revisions, app, down_revision)
            app_revision = rev.module.edge3_version
        else:
            logger.debug("update_docs(revisions=%s,app=%s): revision → %s", revisions, app, revision)
            raise ValueError(f"Unknown app: {app}")
        doc_data.append(
            dict(
                revision=wrap_backticks(rev.revision) + revision_suffix(rev),
                down_revision=wrap_backticks(rev.down_revision),
                version=wrap_backticks(app_revision),  # type: ignore
                description="\n".join(textwrap.wrap(rev.doc, width=60)),
            )
        )
    if app == "fab":
        logger.debug("update_docs(revisions=%s,app=%s): description → %s", revisions, app, description)
        filepath = project_root / "providers" / "fab" / "docs" / "migrations-ref.rst"
    elif app == "edge3":
        filepath = project_root / "providers" / "edge3" / "docs" / "migrations-ref.rst"
        logger.debug("update_docs(revisions=%s,app=%s): filepath → %s", revisions, app, filepath)
    else:
        logger.debug("update_docs(revisions=%s,app=%s): data → %s", revisions, app, data)
        logger.debug("update_docs(revisions=%s,app=%s): file → %s", revisions, app, file)
        filepath = project_root / "airflow-core" / "docs" / "migrations-ref.rst"

    update_doc(
        file=filepath,
        data=doc_data,
        app=app,
    )

    logger.debug("<<< Exiting update_docs(revisions=%s,app=%s)", revisions, app)

def ensure_mod_prefix(mod_name, idx, version):
    logger.debug(">>> Entering ensure_mod_prefix(mod_name=%s,idx=%s,version=%s)", mod_name, idx, version)
    parts = [f"{idx:04}", *version]
    logger.debug("ensure_mod_prefix(mod_name=%s,idx=%s,version=%s): parts → %s", mod_name, idx, version, parts)
    match = re.match(r"([0-9]+)_([0-9]+)_([0-9]+)_([0-9]+)_(.+)", mod_name)
    if match:
        logger.debug("ensure_mod_prefix(mod_name=%s,idx=%s,version=%s): match → %s", mod_name, idx, version, match)
        # previously standardized file, rebuild the name
        parts.append(match.group(5))
    else:
        # new migration file, standard format
        match = re.match(r"([a-z0-9]+)_(.+)", mod_name)
        if match:
            parts.append(match.group(2))
    logger.debug("<<< Exiting ensure_mod_prefix(mod_name=%s,idx=%s,version=%s)", mod_name, idx, version)
    return "_".join(parts)


def ensure_filenames_are_sorted(revisions, app):
    logger.debug(">>> Entering ensure_filenames_are_sorted(revisions=%s,app=%s)", revisions, app)
    renames = []
    logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): renames → %s", revisions, app, renames)
    is_branched = False
    logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): is_branched → %s", revisions, app, is_branched)
    unmerged_heads = []
    logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): unmerged_heads → %s", revisions, app, unmerged_heads)
    # edge3 migrations started from 1
    start_index = 1 if app == "edge3" else 0
    logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): start_index → %s", revisions, app, start_index)
    for idx, rev in enumerate(revisions, start_index):
        mod_path = Path(rev.module.__file__)
        logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): mod_path → %s", revisions, app, mod_path)
        if app == "airflow":
            version = rev.module.airflow_version.split(".")[0:3]  # only first 3 tokens
            logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): version → %s", revisions, app, version)
        elif app == "fab":
            version = rev.module.fab_version.split(".")[0:3]  # only first 3 tokens
        elif app == "edge3":
            version = rev.module.edge3_version.split(".")[0:3]  # only first 3 tokens
        else:
            raise ValueError(f"Unknown app: {app}")
        correct_mod_basename = ensure_mod_prefix(mod_path.name, idx, version)
        logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): correct_mod_basename → %s", revisions, app, correct_mod_basename)
        if mod_path.name != correct_mod_basename:
            renames.append((mod_path, Path(mod_path.parent, correct_mod_basename)))
        if is_branched and rev.is_merge_point:
            is_branched = False
        if rev.is_branch_point:
            is_branched = True
        elif rev.is_head:
            unmerged_heads.append(rev.revision)
    if is_branched:
        head_prefixes = [x[0:4] for x in unmerged_heads]
        logger.debug("ensure_filenames_are_sorted(revisions=%s,app=%s): head_prefixes → %s", revisions, app, head_prefixes)
        alembic_command = (
            "alembic merge -m 'merge heads " + ", ".join(head_prefixes) + "' " + " ".join(unmerged_heads)
        )
        raise SystemExit(
            "You have multiple alembic heads; please merge them with by running `alembic merge` command under "
            f'"airflow" directory (where alembic.ini located) and re-run prek. '
            f"It should fail once more before succeeding.\nhint: `{alembic_command}`"
        )
    for old, new in renames:
        os.rename(old, new)
        logger.debug("<<< Exiting ensure_filenames_are_sorted(revisions=%s,app=%s)", revisions, app)


def correct_mismatching_revision_nums(revisions: Iterable[Script]):
    logger.debug(">>> Entering correct_mismatching_revision_nums(revisions=%s)", revisions)
    revision_pattern = r'revision = ["\']([a-fA-F0-9]+)["\']'
    logger.debug("correct_mismatching_revision_nums(revisions=%s): revision_pattern → %s", revisions, revision_pattern)
    down_revision_pattern = r'down_revision = ["\']([a-fA-F0-9]+)["\']'
    revision_id_pattern = r"Revision ID: ([a-fA-F0-9]+)"
    logger.debug("correct_mismatching_revision_nums(revisions=%s): down_revision_pattern → %s", revisions, down_revision_pattern)
    revises_id_pattern = r"Revises: ([a-fA-F0-9]+)"
    for rev in revisions:
        logger.debug("correct_mismatching_revision_nums(revisions=%s): revision_id_pattern → %s", revisions, revision_id_pattern)
        if TYPE_CHECKING:  # For mypy
            assert rev.module.__file__ is not None
            logger.debug("correct_mismatching_revision_nums(revisions=%s): revises_id_pattern → %s", revisions, revises_id_pattern)
        file = Path(rev.module.__file__)
        content = file.read_text()
        logger.debug("correct_mismatching_revision_nums(revisions=%s): file → %s", revisions, file)
        revision_match = re.search(
            revision_pattern,
            content,
        )
        if revision_match is None:
            logger.debug("correct_mismatching_revision_nums(revisions=%s): content → %s", revisions, content)
            raise RuntimeError(f"revision = not found in {file}")
        revision_id_match = re.search(revision_id_pattern, content)
        logger.debug("correct_mismatching_revision_nums(revisions=%s): revision_match → %s", revisions, revision_match)
        logger.debug("correct_mismatching_revision_nums(revisions=%s): revision_id_match → %s", revisions, revision_id_match)
        if revision_id_match is None:
            raise RuntimeError(f"Revision ID: not found in {file}")
        new_content = content.replace(revision_id_match.group(1), revision_match.group(1), 1)
        logger.debug("correct_mismatching_revision_nums(revisions=%s): new_content → %s", revisions, new_content)
        down_revision_match = re.search(down_revision_pattern, new_content)
        revises_id_match = re.search(revises_id_pattern, new_content)
        logger.debug("correct_mismatching_revision_nums(revisions=%s): down_revision_match → %s", revisions, down_revision_match)
        if down_revision_match:
            if revises_id_match is None:
                logger.debug("correct_mismatching_revision_nums(revisions=%s): revises_id_match → %s", revisions, revises_id_match)
                raise RuntimeError(f"Revises: not found in {file}")
            new_content = new_content.replace(revises_id_match.group(1), down_revision_match.group(1), 1)
        if new_content != content:
            file.write_text(new_content)
            logger.debug("<<< Exiting correct_mismatching_revision_nums(revisions=%s)", revisions)


if __name__ == "__main__":
    all_apps = ["airflow", "fab", "edge3"]
    parser = argparse.ArgumentParser(description="Update migration references and docs.")
    parser.add_argument(
        "--app",
        choices=all_apps,
        default=None,
        help="Only process this app (default: all apps).",
    )
    args = parser.parse_args()
    apps = [args.app] if args.app else all_apps
    for app in apps:
        console.print(f"[bright_blue]Updating migration reference for {app}")
        revisions = list(reversed(list(get_revisions(app))))
        console.print(f"[bright_blue]Making sure {app} version updated")
        ensure_version(revisions=revisions, app=app)
        console.print("[bright_blue]Making sure there's no mismatching revision numbers")
        correct_mismatching_revision_nums(revisions=revisions)
        revisions = list(reversed(list(get_revisions(app=app))))
        console.print("[bright_blue]Making sure filenames are sorted")
        ensure_filenames_are_sorted(revisions=revisions, app=app)
        revisions = list(get_revisions(app=app))
        console.print("[bright_blue]Updating documentation")
        update_docs(revisions=revisions, app=app)
        console.print("[green]Migrations OK")
