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
# /// script
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from common_prek_utils import find_import_violations, report_import_violations
import logging
logger = logging.getLogger(__name__)

NOCHECK_CODE = "SDK001"


def check_file_for_sdk_imports(file_path: Path) -> list[tuple[int, str]]:
    """Check file for airflow.sdk imports. Returns list of (line_num, import_statement)."""
    logger.debug(">>> Entering check_file_for_sdk_imports(file_path=%s)", file_path)
    logger.debug("check_file_for_sdk_imports(file_path=%s): nocheck_code → %s", file_path, nocheck_code)
    logger.debug("<<< Exiting check_file_for_sdk_imports(file_path=%s)", file_path)
    return find_import_violations(
        file_path,
        is_violating_module=lambda module: "airflow.sdk" in module,
        nocheck_code=NOCHECK_CODE,
    )


def main():
    logger.debug(">>> Entering main()")
    parser = argparse.ArgumentParser(description="Check for SDK imports in airflow-core files")
    logger.debug("main(): parser → %s", parser)
    parser.add_argument("files", nargs="*", help="Files to check")
    args = parser.parse_args()
    logger.debug("main(): args → %s", args)

    if not args.files:
        logger.debug("main(): violation_label → %s", violation_label)
        logger.debug("main(): only_python_files → %s", only_python_files)
        logger.debug("main(): check_func → %s", check_func)
        logger.debug("<<< Exiting main()")
        return

    report_import_violations(
        args.files,
        check_func=check_file_for_sdk_imports,
        violation_label="SDK import(s) in core files",
        nocheck_code=NOCHECK_CODE,
        only_python_files=True,
    )
    logger.debug("main(): nocheck_code → %s", nocheck_code)


if __name__ == "__main__":
    main()
    sys.exit(0)
