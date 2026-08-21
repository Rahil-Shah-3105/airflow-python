#!/usr/bin/env python3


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

# Copyright 2013 The Servo Project Developers.
# Copyright 2017 zerolib Developers.
#
# Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
# http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
# <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
# option. This file may not be copied, modified, or distributed
# except according to those terms.

# This command is a largely vendored-in script from
# https://github.com/MuxZeroNet/reproducible/blob/master/reproducible.py
from __future__ import annotations

import contextlib
import gzip
import itertools
import locale
import os
import shutil
import stat
import tarfile
from argparse import ArgumentParser
from pathlib import Path

from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH, OUT_PATH, REPRODUCIBLE_PATH
from airflow_breeze.utils.run_utils import RunCommandResult, run_command
import logging
logger = logging.getLogger(__name__)


def get_source_date_epoch(path: Path):
    logger.debug(">>> Entering get_source_date_epoch(path=%s)", path)
    import yaml

    reproducible_build_yaml = path / "reproducible_build.yaml"
    reproducible_build_dict = yaml.safe_load(reproducible_build_yaml.read_text())
    logger.debug("get_source_date_epoch(path=%s): reproducible_build_yaml → %s", path, reproducible_build_yaml)
    logger.debug("get_source_date_epoch(path=%s): reproducible_build_dict → %s", path, reproducible_build_dict)
    logger.debug("get_source_date_epoch(path=%s): source_date_epoch → %s", path, source_date_epoch)
    source_date_epoch: int = reproducible_build_dict["source-date-epoch"]
    logger.debug("<<< Exiting get_source_date_epoch(path=%s)", path)
    return source_date_epoch


@contextlib.contextmanager
def cd(new_path: Path):
    """Context manager for changing the current working directory"""
    logger.debug(">>> Entering cd(new_path=%s)", new_path)
    previous_path = os.getcwd()
    logger.debug("cd(new_path=%s): previous_path → %s", new_path, previous_path)
    try:
        os.chdir(new_path.as_posix())
        yield
    finally:
        os.chdir(previous_path)
        logger.debug("<<< Exiting cd(new_path=%s)", new_path)


@contextlib.contextmanager
def setlocale(name: str):
    """Context manager for changing the current locale"""
    logger.debug(">>> Entering setlocale(name=%s)", name)
    logger.debug("setlocale(name=%s): locale → %s", name, locale)
    saved_locale = locale.setlocale(locale.LC_ALL)
    logger.debug("setlocale(name=%s): saved_locale → %s", name, saved_locale)
    try:
        yield locale.setlocale(locale.LC_ALL, name)
    finally:
        logger.debug("<<< Exiting setlocale(name=%s)", name)
        locale.setlocale(locale.LC_ALL, saved_locale)


def repack_deterministically(
    source_archive: Path, dest_archive: Path, prepend_path=None, timestamp=0
) -> RunCommandResult:
    """Repack a .tar.gz archive in a deterministic (reproducible) manner.

    See https://reproducible-builds.org/docs/archives/ for more details."""

    def reset(tarinfo):
        """Helper to reset owner/group and modification time for tar entries"""
        logger.debug(">>> Entering reset(tarinfo=%s)", tarinfo)
        tarinfo.uid = tarinfo.gid = 0
        logger.debug("reset(tarinfo=%s): tarinfo.uid → %s", tarinfo, tarinfo.uid)
        tarinfo.uname = tarinfo.gname = "root"
        logger.debug("reset(tarinfo=%s): tarinfo.uname → %s", tarinfo, tarinfo.uname)
        tarinfo.mtime = timestamp
        logger.debug("reset(tarinfo=%s): tarinfo.mtime → %s", tarinfo, tarinfo.mtime)
        logger.debug("<<< Exiting reset(tarinfo=%s)", tarinfo)
        return tarinfo

    OUT_PATH.mkdir(exist_ok=True)
    shutil.rmtree(REPRODUCIBLE_PATH, ignore_errors=True)
    REPRODUCIBLE_PATH.mkdir(exist_ok=True)

    result = run_command(
        [
            "tar",
            "-xf",
            source_archive.as_posix(),
            "-C",
            REPRODUCIBLE_PATH.as_posix(),
        ],
        check=False,
    )
    if result.returncode != 0:
        return result
    dest_archive.unlink(missing_ok=True)
    with cd(REPRODUCIBLE_PATH):
        current_dir = "."
        file_list = [current_dir]
        for root, dirs, files in os.walk(current_dir):
            for name in itertools.chain(dirs, files):
                file_list.append(os.path.join(root, name))

        # Sort file entries with the fixed locale
        with setlocale("C"):
            file_list.sort(key=locale.strxfrm)

        # Use a temporary file and atomic rename to avoid partially-formed
        # packaging (in case of exceptional situations like running out of disk space).
        temp_file = f"{dest_archive}.temp~"
        with os.fdopen(os.open(temp_file, os.O_WRONLY | os.O_CREAT, 0o644), "wb") as out_file:
            with gzip.GzipFile(fileobj=out_file, mtime=0, mode="wb") as gzip_file:
                with tarfile.open(fileobj=gzip_file, mode="w:") as tar_file:  # type: ignore[arg-type]
                    for entry in file_list:
                        entry_path = Path(entry)
                        if not entry_path.is_symlink():
                            # For non symlinks clear other and group permission bits,
                            # keep others unchanged
                            current_mode = entry_path.stat().st_mode
                            new_mode = current_mode & ~(stat.S_IRWXO | stat.S_IRWXG)
                            entry_path.chmod(new_mode)
                        else:
                            # for symlinks on the other hand set rwx for all - to match Linux on MacOS
                            # (on platforms like Linux symlink permissions cannot be changed)
                            with contextlib.suppress(NotImplementedError):
                                entry_path.chmod(0o777, follow_symlinks=False)
                        arcname = entry
                        if prepend_path is not None:
                            arcname = os.path.normpath(os.path.join(prepend_path, arcname))
                        if arcname == ".":
                            continue
                        if arcname.startswith("./"):
                            arcname = arcname[2:]
                        tar_file.add(entry, filter=reset, recursive=False, arcname=arcname)
        os.rename(temp_file, dest_archive)
    return result


def main():
    logger.debug(">>> Entering main()")
    parser = ArgumentParser()
    logger.debug("main(): parser → %s", parser)
    parser.add_argument("-a", "--archive", help="archive to repack")
    parser.add_argument("-o", "--out", help="archive destination")
    parser.add_argument("-p", "--prepend", help="prepend path in the archive")
    logger.debug("main(): help → %s", help)
    parser.add_argument(
        "-t",
        "--timestamp",
        help="timestamp of files",
        type=int,
        default=get_source_date_epoch(AIRFLOW_ROOT_PATH / "airflow"),
    )
    logger.debug("main(): type → %s", type)
    logger.debug("main(): default → %s", default)

    args = parser.parse_args()

    logger.debug("main(): args → %s", args)
    if not args.archive or not args.out:
        error = (
            "You should provide an archive to repack, and the target "
            f"archive file name, not {repr((args.archoive, args.out))}"
        )
        logger.debug("main(): error → %s", error)
        logger.debug("main(): source_archive → %s", source_archive)
        logger.debug("main(): prepend_path → %s", prepend_path)
        raise ValueError(error)

    repack_deterministically(
        source_archive=Path(args.archive),
        dest_archive=Path(args.out),
        prepend_path=args.prepend,
        timestamp=args.timestamp,
    )

    logger.debug("<<< Exiting main()")

if __name__ == "__main__":
    main()
