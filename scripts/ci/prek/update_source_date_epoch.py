#!/usr/bin/env python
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
# /// script
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "rich>=13.6.0",
#   "pyyaml>=6.0.3",
# ]
# ///
from __future__ import annotations

from hashlib import md5
from pathlib import Path
from time import time

import yaml
from common_prek_utils import AIRFLOW_ROOT_PATH
import logging
logger = logging.getLogger(__name__)

CHART_DIR = AIRFLOW_ROOT_PATH / "chart"

AIRFLOW_RELEASE_NOTES_FILE_PATH = AIRFLOW_ROOT_PATH / "RELEASE_NOTES.rst"
AIRFLOW_REPRODUCIBLE_BUILD_FILE = AIRFLOW_ROOT_PATH / "reproducible_build.yaml"

CHART_RELEASE_NOTES_FILE_PATH = CHART_DIR / "RELEASE_NOTES.rst"
CHART_REPRODUCIBLE_BUILD_FILE = CHART_DIR / "reproducible_build.yaml"


def write_reproducible_build_file(release_notes_path: Path, reproducible_build_path: Path):
    logger.debug(">>> Entering write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s)", release_notes_path, reproducible_build_path)
    hash_md5 = md5()
    logger.debug("write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s): hash_md5 → %s", release_notes_path, reproducible_build_path, hash_md5)
    hash_md5.update(release_notes_path.read_bytes())
    release_notes_hash = hash_md5.hexdigest()
    logger.debug("write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s): release_notes_hash → %s", release_notes_path, reproducible_build_path, release_notes_hash)
    reproducible_build_text = reproducible_build_path.read_text()
    reproducible_build = yaml.safe_load(reproducible_build_text)
    logger.debug("write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s): reproducible_build_text → %s", release_notes_path, reproducible_build_path, reproducible_build_text)
    old_hash = reproducible_build["release-notes-hash"]
    if release_notes_hash != old_hash:
        logger.debug("write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s): reproducible_build → %s", release_notes_path, reproducible_build_path, reproducible_build)
        # Replace the hash in the file
        reproducible_build["release-notes-hash"] = release_notes_hash
        logger.debug("write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s): old_hash → %s", release_notes_path, reproducible_build_path, old_hash)
        reproducible_build["source-date-epoch"] = int(time())
    reproducible_build_path.write_text(yaml.dump(reproducible_build))
    logger.debug("<<< Exiting write_reproducible_build_file(release_notes_path=%s,reproducible_build_path=%s)", release_notes_path, reproducible_build_path)


if __name__ == "__main__":
    write_reproducible_build_file(
        release_notes_path=AIRFLOW_RELEASE_NOTES_FILE_PATH,
        reproducible_build_path=AIRFLOW_REPRODUCIBLE_BUILD_FILE,
    )
    write_reproducible_build_file(
        release_notes_path=CHART_RELEASE_NOTES_FILE_PATH,
        reproducible_build_path=CHART_REPRODUCIBLE_BUILD_FILE,
    )
