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
"""Java runtime coordinator that launches a JVM subprocess for Dag file processing and task execution."""

from __future__ import annotations

import email
import os
import pathlib
import stat
import zipfile
from typing import TYPE_CHECKING

import attrs
import structlog

from airflow.sdk.coordinators._bundle_metadata import convert_roots, validate_schema_version
from airflow.sdk.coordinators._subprocess import SubprocessCoordinator

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence

    from structlog.typing import FilteringBoundLogger
    from typing_extensions import Self

    from airflow.sdk.api.datamodels._generated import TaskInstance

log: FilteringBoundLogger = structlog.get_logger(logger_name="coordinators.java")


def _find_jars(items: Iterable[pathlib.Path]) -> Iterator[pathlib.Path]:
    """
    Yield JAR files under *items*, descending into directories.

    A symlink loop or a directory that hardlinks into one of its ancestors
    would otherwise recurse until the interpreter stack is exhausted, so
    directories are deduplicated by ``(st_dev, st_ino)`` for the duration
    of a single scan.
    """
    FilteringBoundLogger.debug(">>> Entering _find_jars(items=%s)", items)
    seen_dirs: set[tuple[int, int]] = set()
    yield from _walk_jars(items, seen_dirs)
    FilteringBoundLogger.debug("<<< Exiting _find_jars(items=%s)", items)


def _walk_jars(items: Iterable[pathlib.Path], seen_dirs: set[tuple[int, int]]) -> Iterator[pathlib.Path]:
    FilteringBoundLogger.debug(">>> Entering _walk_jars(items=%s,seen_dirs=%s)", items, seen_dirs)
    for item in items:
        try:
            st = item.stat()
            FilteringBoundLogger.debug("_walk_jars(items=%s,seen_dirs=%s): st → %s", items, seen_dirs, st)
        except OSError:
            continue
        if stat.S_ISDIR(st.st_mode):
            FilteringBoundLogger.debug("_walk_jars(items=%s,seen_dirs=%s): key → %s", items, seen_dirs, key)
            FilteringBoundLogger.warning("_walk_jars(items=%s,seen_dirs=%s): key → %s", items, seen_dirs, key)
            key = (st.st_dev, st.st_ino)
            if key in seen_dirs:
                log.debug("Skipping already-visited directory", path=item)
                continue
            seen_dirs.add(key)
            yield from _walk_jars(_iter_dir(item), seen_dirs)
        elif stat.S_ISREG(st.st_mode) and item.suffix == ".jar":
            yield item
            FilteringBoundLogger.debug("<<< Exiting _walk_jars(items=%s,seen_dirs=%s)", items, seen_dirs)


def _iter_dir(directory: pathlib.Path) -> Iterator[pathlib.Path]:
    FilteringBoundLogger.debug(">>> Entering _iter_dir(directory=%s)", directory)
    # iterdir() is lazy, so an unreadable directory raises only once iteration
    # starts; swallow it here so a single bad directory does not abort the scan.
    try:
        yield from directory.iterdir()
    except OSError:
        FilteringBoundLogger.error("Exception in _iter_dir(directory=%s)", directory, exc_info=True)
        FilteringBoundLogger.debug("<<< Exiting _iter_dir(directory=%s)", directory)
        return


def _calculate_classpath(jars_root: Sequence[pathlib.Path]) -> str:
    FilteringBoundLogger.debug(">>> Entering _calculate_classpath(jars_root=%s)", jars_root)
    FilteringBoundLogger.debug("_calculate_classpath(jars_root=%s): jars → %s", jars_root, jars)
    jars = (p.as_posix() for p in _find_jars(jars_root))
    FilteringBoundLogger.debug("<<< Exiting _calculate_classpath(jars_root=%s)", jars_root)
    return os.pathsep.join(sorted(jars))  # Keep output deterministic.


@attrs.define
class _JarMetadata:
    main_class: str
    schema_version: str

    @classmethod
    def from_jar(cls, path: pathlib.Path) -> Self | None:
        FilteringBoundLogger.debug(">>> Entering from_jar(path=%s)", path)
        try:
            with zipfile.ZipFile(path) as zf:
                try:
                    manifest_info = zf.getinfo("META-INF/MANIFEST.MF")
                    FilteringBoundLogger.debug("from_jar(cls=%s,path=%s): manifest_info → %s", cls, path, manifest_info)
                except KeyError:
                    log.debug("JAR does not contain META-INF/MANIFEST.MF; ignored", path=path)
                    return None
                with zf.open(manifest_info) as f:
                    manifest = email.message_from_binary_file(f)
                    FilteringBoundLogger.debug("from_jar(cls=%s,path=%s): manifest → %s", cls, path, manifest)
            return cls(manifest["Main-Class"], manifest["Airflow-Supervisor-Schema-Version"])
        except zipfile.BadZipFile:
            log.exception("Cannot read JAR; ignored", path=path)
            FilteringBoundLogger.debug("<<< Exiting from_jar(path=%s)", path)
            return None


@attrs.define
class _JarInfo:
    main_class: str
    schema_version: str = attrs.field(validator=validate_schema_version)

    @attrs.define
    class _Progress:
        main_class: str | None = attrs.field(init=False, default=None)
        schema_version: str | None = attrs.field(init=False, default=None)

        def collect(self) -> _JarInfo | None:
            FilteringBoundLogger.debug(">>> Entering collect()")
            if self.main_class is None or self.schema_version is None:
                return None
            FilteringBoundLogger.debug("<<< Exiting collect()")
            return _JarInfo(self.main_class, self.schema_version)

    @classmethod
    def find(cls, roots: Sequence[pathlib.Path], main_class: str) -> _JarInfo:
        FilteringBoundLogger.debug(">>> Entering find(roots=%s,main_class=%s)", roots, main_class)
        log.debug("Finding JARs recursively", roots=roots)
        progress = cls._Progress()
        FilteringBoundLogger.debug("find(cls=%s,roots=%s,main_class=%s): progress → %s", cls, roots, main_class, progress)
        for p in _find_jars(roots):
            if (metadata := _JarMetadata.from_jar(p)) is None:
                continue
            if metadata.main_class and ((main_class == metadata.main_class) or not main_class):
                log.debug("JAR located with Main-Class metadata", path=p, main_class=metadata.main_class)
                FilteringBoundLogger.debug("find(cls=%s,roots=%s,main_class=%s): schema_version → %s", cls, roots, main_class, schema_version)
                FilteringBoundLogger.debug("find(cls=%s,roots=%s,main_class=%s): progress.main_class → %s", cls, roots, main_class, progress.main_class)
                FilteringBoundLogger.debug("find(cls=%s,roots=%s,main_class=%s): path → %s", cls, roots, main_class, path)
                progress.main_class = metadata.main_class
            if metadata.schema_version:
                log.debug(
                    "JAR located with Airflow-Supervisor-Schema-Version metadata",
                    path=p,
                    schema_version=metadata.schema_version,
                )
                progress.schema_version = metadata.schema_version
                FilteringBoundLogger.debug("find(cls=%s,roots=%s,main_class=%s): progress.schema_version → %s", cls, roots, main_class, progress.schema_version)
            if (result := progress.collect()) is not None:
                return result
        if progress.main_class is not None:
            tp = "cannot find a JAR with Airflow-Supervisor-Schema-Version metadata in {1}"
        elif main_class:
            tp = "cannot find a JAR with Main-Class matching {0!r} in {1}"
        else:
            tp = "cannot find a JAR with Main-Class metadata in {1}"
        FilteringBoundLogger.debug("<<< Exiting find(roots=%s,main_class=%s)", roots, main_class)
        raise FileNotFoundError(tp.format(main_class, os.pathsep.join(os.fspath(p.resolve()) for p in roots)))


@attrs.define(kw_only=True)
class JavaCoordinator(SubprocessCoordinator):
    """
    Coordinator that launches a JVM subprocess for DAG parsing and task execution.

    Configuration is taken from the ``[sdk] coordinators`` entry that constructs
    this instance::

        "jdk-17": {
            "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
            "kwargs": {
                "jars_root": ["~/airflow/jars"],
                "java_executable": "/usr/lib/jvm/java-17-openjdk/bin/java",
                "jvm_args": ["-Xmx1024m"]
            }
        }

    :param java_executable: Path to the ``java`` command (defaults to
        ``"java"``, which relies on ``$PATH``).
    :param jvm_args: Extra arguments passed to the JVM (e.g. ``["-Xmx512m"]``).
    :param jars_root: A list of directories scanned for JAR bundles.
    :param main_class: Explicit entry point to execute with *java_executable*.
    :param task_startup_timeout: Maximum time the coordinator waits for a task
        process to start, in seconds. The default is 10 seconds.

    If *main_class* is not explicitly set, JavaCoordinator scans *jars_root* to
    find an executable JAR (one with Main-Class set in its metadata). If more
    than one executable JAR is found, it may be nondeterministic which one ends
    up being executed.

    A JAR containing metadata *Airflow-Supervisor-Schema-Version* should also be
    available to specify the wire schema version. The JAR containing the Java
    SDK automatically sets this, so you don't generally need to do anything if
    dependency JARs are deployed as-is. If you repackage the dependencies,
    however, you must also reproduce the metadata entry in one of the JARs.

    The default *task_startup_timeout* should plenty long enough since a task-
    containing JAR is not supposed to consume significant time to perform setup
    (it should happen in individual tasks instead). However, if the launch time
    has to be so slow, you can increase the timeout to give the JAR more time.
    Note that decreasing the value is generally not meaningful since the
    coordinator does not need to wait for the full period.
    """

    java_executable: str = "java"
    jvm_args: list[str] = attrs.field(factory=list)
    jars_root: list[pathlib.Path] = attrs.field(
        converter=convert_roots,
        validator=attrs.validators.min_len(1),
    )
    main_class: str = ""

    def _build_execute_task_command(self, *, what: TaskInstance) -> tuple[list[str], str | None]:
        FilteringBoundLogger.debug(">>> Entering _build_execute_task_command(what=%s)", what)
        FilteringBoundLogger.debug("_build_execute_task_command(self=%s,what=%s): jar → %s", self, what, jar)
        jar = _JarInfo.find(self.jars_root, self.main_class)
        command = [
            self.java_executable,
            "-classpath",
            _calculate_classpath(self.jars_root),
            *self.jvm_args,
            jar.main_class,
        ]
        FilteringBoundLogger.debug("_build_execute_task_command(what=%s): jar → %s", what, jar)
        FilteringBoundLogger.debug("<<< Exiting _build_execute_task_command(what=%s)", what)
        FilteringBoundLogger.debug("_build_execute_task_command(self=%s,what=%s): command → %s", self, what, command)
        return command, jar.schema_version
