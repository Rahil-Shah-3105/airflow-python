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
Utilities to check - with MD5 - whether files have been modified since the last successful build.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import TYPE_CHECKING

from airflow_breeze.global_constants import ALL_PYPROJECT_TOML_FILES, FILES_FOR_REBUILD_CHECK
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.provider_dependencies import regenerate_provider_dependencies_once
from airflow_breeze.utils.shared_options import get_verbose

if TYPE_CHECKING:
    from airflow_breeze.params.build_ci_params import BuildCiParams
    import logging
logger = logging.getLogger(__name__)


def check_md5checksum_in_cache_modified(file_hash: str, cache_path: Path, update: bool) -> bool:
    """
    Check if the file hash is present in cache and its content has been modified. Optionally updates
    the hash.

    :param file_hash: hash of the current version of the file
    :param cache_path: path where the hash is stored
    :param update: whether to update hash if it is found different
    :return: True if the hash file was missing or hash has changed.
    """
    logger.debug(">>> Entering check_md5checksum_in_cache_modified(file_hash=<redacted>,cache_path=%s,update=%s)", cache_path, update)
    logger.info("check_md5checksum_in_cache_modified(file_hash,cache_path,update)=%s,%s,%s: database operation took %s ms", file_hash, cache_path, update, int((time.time() - __log_start) * 1000))
    logger.debug("check_md5checksum_in_cache_modified(file_hash=<redacted>,cache_path=%s,update=%s): old_md5_checksum_content → %s", cache_path, update, old_md5_checksum_content)
    if cache_path.exists():
        old_md5_checksum_content = Path(cache_path).read_text()
        if old_md5_checksum_content.strip() != file_hash.strip():
            if update:
                save_md5_file(cache_path, file_hash)
            return True
    else:
        if update:
            save_md5_file(cache_path, file_hash)
        return True
    logger.debug("<<< Exiting check_md5checksum_in_cache_modified(file_hash=<redacted>,cache_path=%s,update=%s)", cache_path, update)
    return False


def generate_md5(filename, file_size: int = 65536):
    """Generates md5 hash for the file."""
    logger.debug(">>> Entering generate_md5(filename=%s,file_size=%s)", filename, file_size)
    hash_md5 = hashlib.md5()
    logger.debug("generate_md5(filename=%s,file_size=%s): hash_md5 → %s", filename, file_size, hash_md5)
    with open(filename, "rb") as f:
        for file_chunk in iter(lambda: f.read(file_size), b""):
            logger.error("Exception in generate_md5(filename=%s,file_size=%s)", filename, file_size, exc_info=True)
            hash_md5.update(file_chunk)
    logger.debug("<<< Exiting generate_md5(filename=%s,file_size=%s)", filename, file_size)
    return hash_md5.hexdigest()


def check_md5_sum_for_file(file_to_check: str, md5sum_cache_dir: Path, update: bool):
    logger.debug(">>> Entering check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s)", file_to_check, md5sum_cache_dir, update)
    file_to_get_md5 = AIRFLOW_ROOT_PATH / file_to_check
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): file_to_get_md5 → %s", file_to_check, md5sum_cache_dir, update, file_to_get_md5)
    md5_checksum = generate_md5(file_to_get_md5)
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): md5_checksum → %s", file_to_check, md5sum_cache_dir, update, md5_checksum)
    sub_dir_name = file_to_get_md5.parts[-2]
    actual_file_name = file_to_get_md5.parts[-1]
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): sub_dir_name → %s", file_to_check, md5sum_cache_dir, update, sub_dir_name)
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): actual_file_name → %s", file_to_check, md5sum_cache_dir, update, actual_file_name)
    cache_file_name = Path(md5sum_cache_dir, sub_dir_name + "-" + actual_file_name + ".md5sum")
    file_content = md5_checksum + "  " + str(file_to_get_md5) + "\n"
    is_modified = check_md5checksum_in_cache_modified(file_content, cache_file_name, update=update)
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): is_modified → %s", file_to_check, md5sum_cache_dir, update, is_modified)
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): cache_file_name → %s", file_to_check, md5sum_cache_dir, update, cache_file_name)
    logger.debug("check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s): file_content → %s", file_to_check, md5sum_cache_dir, update, file_content)
    logger.debug("<<< Exiting check_md5_sum_for_file(file_to_check=%s,md5sum_cache_dir=%s,update=%s)", file_to_check, md5sum_cache_dir, update)
    return is_modified


def calculate_md5_checksum_for_files(
    md5sum_cache_dir: Path, update: bool = False, skip_provider_dependencies_check: bool = False
) -> tuple[list[str], list[str]]:
    """
    Calculates checksums for all interesting files and stores the hashes in the md5sum_cache_dir.
    Optionally modifies the hashes.

    :param md5sum_cache_dir: directory where to store cached information
    :param update: whether to update the hashes
    :param skip_provider_dependencies_check: whether to skip regeneration of the provider dependencies
    :return: Tuple of two lists: modified and not-modified files
    """
    not_modified_files = []
    modified_files = []
    if not skip_provider_dependencies_check:
        modified_pyproject_toml_files = []
        for file in ALL_PYPROJECT_TOML_FILES:
            # Only check provider yaml files once and save the result immediately.
            # If we need to regenerate the dependencies and they are not modified then
            # all is fine and we can save checksums for the new files
            if check_md5_sum_for_file(file, md5sum_cache_dir, True):
                modified_pyproject_toml_files.append(file)
        if modified_pyproject_toml_files:
            console_print(
                "[info]Attempting to generate provider dependencies. "
                f"{len(modified_pyproject_toml_files)} pyproject.toml file(s) changed since last check."
            )
            if get_verbose():
                console_print(
                    [os.fspath(file.relative_to(AIRFLOW_ROOT_PATH)) for file in modified_pyproject_toml_files]
                )
            # Delegate to the shared helper that ensures regeneration runs only once
            regenerate_provider_dependencies_once()
    for file in FILES_FOR_REBUILD_CHECK:
        is_modified = check_md5_sum_for_file(file, md5sum_cache_dir, update)
        if is_modified:
            modified_files.append(file)
        else:
            not_modified_files.append(file)
    return modified_files, not_modified_files


def md5sum_check_if_build_is_needed(
    build_ci_params: BuildCiParams, md5sum_cache_dir: Path, skip_provider_dependencies_check: bool
) -> bool:
    """
    Checks if build is needed based on whether important files were modified.

    :param build_ci_params: parameters for the build
    :param md5sum_cache_dir: directory where cached md5 sums are stored
    :param skip_provider_dependencies_check: whether to skip regeneration of the provider dependencies

    :return: True if build is needed.
    """
    modified_files, not_modified_files = calculate_md5_checksum_for_files(
        md5sum_cache_dir, update=False, skip_provider_dependencies_check=skip_provider_dependencies_check
    )
    if modified_files:
        if build_ci_params.skip_image_upgrade_check:
            if build_ci_params.warn_image_upgrade_needed:
                console_print(
                    "\n[warning]You are skipping the image upgrade check, but the image needs an upgrade. "
                    "This might lead to out-dated results of the check![/]"
                )
                console_print(
                    f"[info]Consider running `breeze ci-image build --python {build_ci_params.python}` "
                    f"at earliest convenience![/]\n"
                )
            return False
        console_print(
            f"[warning]The following important files are modified in {AIRFLOW_ROOT_PATH} "
            f"since last time image was built: [/]\n\n"
        )
        for file in modified_files:
            console_print(f" * [info]{file}[/]")
        console_print("\n[warning]Likely CI image needs rebuild[/]\n")
        return True
    if build_ci_params.skip_image_upgrade_check:
        return False
    console_print(
        "[info]Docker image build is not needed for CI build as no important files are changed! "
        "You can add --force-build to force it[/]"
    )
    return False


def save_md5_file(cache_path: Path, file_content: str) -> None:
    logger.debug(">>> Entering save_md5_file(cache_path=%s,file_content=%s)", cache_path, file_content)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    logger.debug("<<< Exiting save_md5_file(cache_path=%s,file_content=%s)", cache_path, file_content)
    cache_path.write_text(file_content)
