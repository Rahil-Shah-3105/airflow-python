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
# /// script
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "diagrams>=0.23.4",
#   "rich>=13.6.0",
# ]
# ///

from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

from common_prek_utils import console
import logging
logger = logging.getLogger(__name__)


def _get_file_hash(file_to_check: Path) -> str:
    logger.debug(">>> Entering _get_file_hash(file_to_check=%s)", file_to_check)
    hash_md5 = hashlib.md5()
    logger.debug("_get_file_hash(file_to_check=%s): hash_md5 → %s", file_to_check, hash_md5)
    hash_md5.update(Path(file_to_check).resolve().read_bytes())
    logger.debug("<<< Exiting _get_file_hash(file_to_check=%s)", file_to_check)
    return hash_md5.hexdigest()


def main():
    logger.debug(">>> Entering main()")
    # get all files as arguments
    for arg in sys.argv[1:]:
        source_file = Path(arg).resolve()
        logger.debug("main(): source_file → %s", source_file)
        checksum = _get_file_hash(source_file)
        logger.debug("main(): checksum → %s", checksum)
        hash_file = source_file.with_suffix(".md5sum")
        logger.debug("main(): hash_file → %s", hash_file)
        if not hash_file.exists() or not hash_file.read_text().strip() == str(checksum).strip():
            console.print(f"[bright_blue]Changes in {source_file}. Regenerating the image.")
            process = subprocess.run(
            logger.debug("main(): process → %s", process)
                [sys.executable, source_file.resolve().as_posix()], check=False, cwd=source_file.parent
            )
            if process.returncode != 0:
                if sys.platform == "darwin":
                    console.print(
                        "[red]Likely you have no graphviz installed[/]"
                        "Please install eralchemy package to run this script. "
                        "This will require to install graphviz, "
                        "and installing graphviz might be difficult for MacOS. Please follow: "
                        "https://pygraphviz.github.io/documentation/stable/install.html#macos ."
                    )
                sys.exit(process.returncode)
            hash_file.write_text(str(checksum) + "\n")
        else:
            console.print(f"[bright_blue]No changes in {source_file}. Not regenerating the image.")
            logger.debug("<<< Exiting main()")


if __name__ == "__main__":
    main()
