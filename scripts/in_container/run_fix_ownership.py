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

import os
import pwd
import sys
from pathlib import Path
import logging
logger = logging.getLogger(__name__)

HOST_OS = os.environ.get("HOST_OS", "")
DOCKER_IS_ROOTLESS = os.environ.get("DOCKER_IS_ROOTLESS", "false") == "true"


def change_ownership_of_files(path: Path) -> None:
    logger.debug(">>> Entering change_ownership_of_files(path=%s)", path)
    host_user_id = os.environ.get("HOST_USER_ID", "")
    logger.debug("change_ownership_of_files(path=%s): host_user_id → %s", path, host_user_id)
    host_group_id = os.environ.get("HOST_GROUP_ID", "")
    logger.debug("change_ownership_of_files(path=%s): host_group_id → %s", path, host_group_id)
    if host_user_id == "" or host_group_id == "":
        print(
            f"ERROR: HOST_USER_ID or HOST_GROUP_ID environment variables "
            f"are not set: {host_user_id}:{host_group_id}"
        )
        sys.exit(1)
    if not host_user_id.isnumeric() or not host_group_id.isnumeric():
        print(
            f"ERROR: HOST_USER_ID or HOST_GROUP_ID environment variables "
            f"should be numeric: {host_user_id}:{host_group_id}"
        )
        sys.exit(1)
    count_files = 0
    logger.debug("change_ownership_of_files(path=%s): count_files → %s", path, count_files)
    root_uid = pwd.getpwnam("root").pw_uid
    logger.debug("change_ownership_of_files(path=%s): root_uid → %s", path, root_uid)
    skip_folders = {".venv", "node_modules"}
    logger.debug("change_ownership_of_files(path=%s): skip_folders → %s", path, skip_folders)
    for root, dirs, files in os.walk(path):
        original_length = len(dirs)
        logger.debug("change_ownership_of_files(path=%s): original_length → %s", path, original_length)
        original_dirs = dirs.copy()
        logger.debug("change_ownership_of_files(path=%s): original_dirs → %s", path, original_dirs)
        # skip known big folders if they are not owned by root
        dirs[:] = [d for d in dirs if d not in skip_folders or (Path(root) / d).stat().st_uid == root_uid]
        new_length = len(dirs)
        logger.debug("change_ownership_of_files(path=%s): new_length → %s", path, new_length)
        if new_length != original_length:
            if os.environ.get("VERBOSE", "false") == "true":
                print(
                    f"{root}: Skipped {original_length - new_length} "
                    f"folders: {set(original_dirs) - set(dirs)}"
                )
        for dir_name in dirs:
            os.chown(Path(root) / dir_name, int(host_user_id), int(host_group_id), follow_symlinks=False)
        for name in files:
            file = Path(root) / name
            logger.debug("change_ownership_of_files(path=%s): file → %s", path, file)
            try:
                if file.is_symlink() and file.lstat().st_uid == root_uid:
                    # Change ownership of symlink itself (by default stat/chown follow the symlinks)
                    os.chown(file, int(host_user_id), int(host_group_id), follow_symlinks=False)
                    count_files += 1
                    if os.environ.get("VERBOSE_COMMANDS", "false") == "true":
                        print(f"Changed ownership of symlink {file}")
                if file.stat().st_uid == root_uid:
                    # And here change ownership of the file (or if it is a symlink - the file it points to)
                    os.chown(file, int(host_user_id), int(host_group_id))
                    count_files += 1
                    if os.environ.get("VERBOSE_COMMANDS", "false") == "true":
                        print(f"Changed ownership of {file.resolve()}")
            except FileNotFoundError:
                # This is OK - file might have been deleted in the meantime or linked in Host from
                # another place
                if os.environ.get("VERBOSE_COMMANDS", "false") == "true":
                    print(f"Could not change ownership of {file}")
    if count_files and os.environ.get("VERBOSE_COMMANDS", "false") == "true":
        print(f"Changed ownership of {count_files} files back to {host_user_id}:{host_group_id}.")
        logger.debug("<<< Exiting change_ownership_of_files(path=%s)", path)


if __name__ == "__main__":
    if HOST_OS == "":
        print("ERROR: HOST_OS environment variable is not set")
        sys.exit(1)
    if HOST_OS != "linux":
        print("Since host OS is not Linux, we don't need to fix ownership.")
        sys.exit(0)
    if DOCKER_IS_ROOTLESS:
        print("Since Docker is in rootless mode , we don't need to fix ownership even on Linux.")
        sys.exit(0)

    change_ownership_of_files(Path("/opt/airflow"))
