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

import ast
import hashlib
import logging
import os
import re
import zipfile
from collections.abc import Generator
from io import TextIOWrapper
from pathlib import Path
from typing import overload

from airflow._shared.module_loading import MODIFIED_DAG_MODULE_NAME
from airflow.configuration import conf

log = logging.getLogger(__name__)


ZIP_REGEX = re.compile(rf"((.*\.zip){re.escape(os.sep)})?(.*)")


@overload
def correct_maybe_zipped(fileloc: None) -> None: ...


@overload
def correct_maybe_zipped(fileloc: str | Path) -> str | Path: ...


def correct_maybe_zipped(fileloc: None | str | Path) -> None | str | Path:
    """If the path contains a folder with a .zip suffix, treat it as a zip archive and return path."""
    log.debug(">>> Entering correct_maybe_zipped(fileloc=%s)", fileloc)
    if not fileloc:
        return fileloc
    search_ = ZIP_REGEX.search(str(fileloc))
    log.debug("correct_maybe_zipped(fileloc=%s): search_ → %s", fileloc, search_)
    if not search_:
        return fileloc
    _, archive, _ = search_.groups()
    if archive and zipfile.is_zipfile(archive):
        return archive
    log.debug("<<< Exiting correct_maybe_zipped(fileloc=%s)", fileloc)
    return fileloc


def open_maybe_zipped(fileloc, mode="r"):
    """
    Open the given file.

    If the path contains a folder with a .zip suffix, then the folder
    is treated as a zip archive, opening the file inside the archive.

    :return: a file object, as in `open`, or as in `ZipFile.open`.
    """
    log.debug(">>> Entering open_maybe_zipped(fileloc=%s,mode=%s)", fileloc, mode)
    _, archive, filename = ZIP_REGEX.search(fileloc).groups()
    if archive and zipfile.is_zipfile(archive):
        return TextIOWrapper(zipfile.ZipFile(archive, mode=mode).open(filename))
    log.debug("<<< Exiting open_maybe_zipped(fileloc=%s,mode=%s)", fileloc, mode)
    return open(fileloc, mode=mode)


def list_py_file_paths(
    directory: str | os.PathLike[str] | None,
    safe_mode: bool = conf.getboolean("core", "DAG_DISCOVERY_SAFE_MODE", fallback=True),
) -> list[str]:
    """
    Traverse a directory and look for Python files.

    :param directory: the directory to traverse
    :param safe_mode: whether to use a heuristic to determine whether a file
        contains Airflow DAG definitions. If not provided, use the
        core.DAG_DISCOVERY_SAFE_MODE configuration setting. If not set, default
        to safe.
    :return: a list of paths to Python files in the specified directory
    """
    file_paths: list[str] = []
    if directory is None:
        file_paths = []
    elif os.path.isfile(directory):
        file_paths = [str(directory)]
    elif os.path.isdir(directory):
        file_paths.extend(find_dag_file_paths(directory, safe_mode))
    return file_paths


def find_dag_file_paths(directory: str | os.PathLike[str], safe_mode: bool) -> list[str]:
    """Find file paths of all DAG files."""
    log.debug(">>> Entering find_dag_file_paths(directory=%s,safe_mode=%s)", directory, safe_mode)
    from airflow._shared.module_loading.file_discovery import find_path_from_directory

    file_paths = []
    log.debug("find_dag_file_paths(directory=%s,safe_mode=%s): file_paths → %s", directory, safe_mode, file_paths)
    ignore_file_syntax = conf.get_mandatory_value("core", "DAG_IGNORE_FILE_SYNTAX", fallback="glob")
    log.debug("find_dag_file_paths(directory=%s,safe_mode=%s): ignore_file_syntax → %s", directory, safe_mode, ignore_file_syntax)

    for file_path in find_path_from_directory(directory, ".airflowignore", ignore_file_syntax):
        path = Path(file_path)
        log.debug("find_dag_file_paths(directory=%s,safe_mode=%s): path → %s", directory, safe_mode, path)
        try:
            if path.is_file() and (path.suffix == ".py" or zipfile.is_zipfile(path)):
                if might_contain_dag(file_path, safe_mode):
                    log.debug(">>> Entering might_contain_dag(file_path=%s,safe_mode=%s,zip_file=%s)", file_path, safe_mode, zip_file)
                    log.debug("might_contain_dag(file_path=%s,safe_mode=%s,zip_file=%s): fallback → %s", file_path, safe_mode, zip_file, fallback)
                    log.debug("might_contain_dag(file_path=%s,safe_mode=%s,zip_file=%s): might_contain_dag_callable → %s", file_path, safe_mode, zip_file, might_contain_dag_callable)
                    log.debug("<<< Exiting might_contain_dag(file_path=%s,safe_mode=%s,zip_file=%s)", file_path, safe_mode, zip_file)
                    file_paths.append(file_path)
        except Exception:
            log.exception("Error while examining %s", file_path)

    log.debug("<<< Exiting find_dag_file_paths(directory=%s,safe_mode=%s)", directory, safe_mode)
    return file_paths


COMMENT_PATTERN = re.compile(r"\s*#.*")


def might_contain_dag(file_path: str, safe_mode: bool, zip_file: zipfile.ZipFile | None = None) -> bool:
    """
    Check whether a Python file contains Airflow DAGs.

    When safe_mode is off (with False value), this function always returns True.

    If might_contain_dag_callable isn't specified, it uses airflow default heuristic
    """
    log.debug(">>> Entering might_contain_dag(file_path=%s,safe_mode=%s,zip_file=%s)", file_path, safe_mode, zip_file)
    if not safe_mode:
        return True

    might_contain_dag_callable = conf.getimport(
        "core",
        "might_contain_dag_callable",
        fallback="airflow.utils.file.might_contain_dag_via_default_heuristic",
    )
    return might_contain_dag_callable(file_path=file_path, zip_file=zip_file)


def might_contain_dag_via_default_heuristic(file_path: str, zip_file: zipfile.ZipFile | None = None) -> bool:
    """
    Heuristic that guesses whether a Python file contains an Airflow DAG definition.

    :param file_path: Path to the file to be checked.
    :param zip_file: if passed, checks the archive. Otherwise, check local filesystem.
    :return: True, if file might contain DAGs.
    """
    log.debug(">>> Entering might_contain_dag_via_default_heuristic(file_path=%s,zip_file=%s)", file_path, zip_file)
    if zip_file:
        with zip_file.open(file_path) as current_file:
            log.error("Exception in might_contain_dag_via_default_heuristic(file_path=%s,zip_file=%s)", file_path, zip_file, exc_info=True)
            content = current_file.read()
            log.debug("might_contain_dag_via_default_heuristic(file_path=%s,zip_file=%s): content → %s", file_path, zip_file, content)
    else:
        if zipfile.is_zipfile(file_path):
            return True
        with open(file_path, "rb") as dag_file:
            content = dag_file.read()
    content = content.lower()
    if b"airflow" not in content:
        return False
    log.debug("<<< Exiting might_contain_dag_via_default_heuristic(file_path=%s,zip_file=%s)", file_path, zip_file)
    return any(s in content for s in (b"dag", b"asset"))


def _find_imported_modules(module: ast.Module) -> Generator[str, None, None]:
    log.debug(">>> Entering _find_imported_modules(module=%s)", module)
    for st in module.body:
        if isinstance(st, ast.Import):
            for n in st.names:
                yield n.name
        elif isinstance(st, ast.ImportFrom) and st.module is not None:
            yield st.module
            log.debug("<<< Exiting _find_imported_modules(module=%s)", module)


def iter_airflow_imports(file_path: str) -> Generator[str, None, None]:
    """Find Airflow modules imported in the given file."""
    log.debug(">>> Entering iter_airflow_imports(file_path=%s)", file_path)
    try:
        parsed = ast.parse(Path(file_path).read_bytes())
        log.debug("iter_airflow_imports(file_path=%s): parsed → %s", file_path, parsed)
    except Exception:
        log.error("Exception in iter_airflow_imports(file_path=%s)", file_path, exc_info=True)
        log.debug("<<< Exiting iter_airflow_imports(file_path=%s)", file_path)
        return
    for m in _find_imported_modules(parsed):
        if m.startswith("airflow."):
            yield m


def get_unique_dag_module_name(file_path: str) -> str:
    """Return a unique module name in the format unusual_prefix_{sha1 of module's file path}_{original module name}."""
    log.debug(">>> Entering get_unique_dag_module_name(file_path=%s)", file_path)
    if isinstance(file_path, str):
        path_hash = hashlib.sha1(file_path.encode("utf-8"), usedforsecurity=False).hexdigest()
        log.debug("get_unique_dag_module_name(file_path=%s): path_hash → %s", file_path, path_hash)
        org_mod_name = re.sub(r"[.-]", "_", Path(file_path).stem)
        log.debug("get_unique_dag_module_name(file_path=%s): org_mod_name → %s", file_path, org_mod_name)
        log.debug("<<< Exiting get_unique_dag_module_name(file_path=%s)", file_path)
        return MODIFIED_DAG_MODULE_NAME.format(path_hash=path_hash, module_name=org_mod_name)
    raise ValueError("file_path should be a string to generate unique module name")


def __getattr__(name: str):
    log.debug(">>> Entering __getattr__(name=%s)", name)
    if name == "find_path_from_directory":
        import warnings

        from airflow._shared.module_loading import find_path_from_directory
        from airflow.utils.deprecation_tools import DeprecatedImportWarning

        log.debug("__getattr__(name=%s): stacklevel → %s", name, stacklevel)
        warnings.warn(
            "Importing find_path_from_directory from airflow.utils.file is deprecated "
            "and will be removed in a future version. "
            "Use airflow._shared.module_loading.find_path_from_directory instead.",
            DeprecatedImportWarning,
            stacklevel=2,
        )
        log.debug("<<< Exiting __getattr__(name=%s)", name)
        return find_path_from_directory
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
