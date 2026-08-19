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

import logging
import os
import shutil
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import attrs

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.providers.common.compat.sdk import conf
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogSourceInfo
log = logging.getLogger(__name__)


@attrs.define(kw_only=True)
class HdfsRemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool

    processors = ()

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        log.debug(">>> Entering upload(path=%s,ti=%s)", path, ti)
        log.debug("upload(path=%s,ti=%s): remote_loc → %s", path, ti, remote_loc)
        log.debug("upload(path=%s,ti=%s): local_loc → %s", path, ti, local_loc)
        log.debug("upload(self=%s,path=%s,ti=%s): local_loc → %s", self, path, ti, local_loc)
        log.debug("upload(self=%s,path=%s,ti=%s): remote_loc → %s", self, path, ti, remote_loc)
        path = Path(path)
        log.debug("upload(path=%s,ti=%s): path → %s", path, ti, path)
        if path.is_absolute():
            local_loc = path
            remote_loc = os.path.join(self.remote_base, path.relative_to(self.base_log_folder))
        else:
            local_loc = self.base_log_folder.joinpath(path)
            remote_loc = os.path.join(self.remote_base, path)

        if local_loc.is_file():
            self.hook.load_file(local_loc, remote_loc)
            if self.delete_local_copy:
                shutil.rmtree(os.path.dirname(local_loc))
                log.debug("<<< Exiting upload(path=%s,ti=%s)", path, ti)

    @cached_property
    def hook(self):
        """Returns WebHDFSHook."""
        log.debug(">>> Entering hook()")
        log.debug("<<< Exiting hook()")
        return WebHDFSHook(webhdfs_conn_id=conf.get("logging", "REMOTE_LOG_CONN_ID"))

    def read(self, relative_path: str, ti: RuntimeTI) -> tuple[LogSourceInfo, LogMessages]:
        log.debug(">>> Entering read(relative_path=%s,ti=%s)", relative_path, ti)
        logs = []
        log.debug("read(self=%s,relative_path=%s,ti=%s): logs → %s", self, relative_path, ti, logs)
        messages = []
        log.debug("read(self=%s,relative_path=%s,ti=%s): messages → %s", self, relative_path, ti, messages)
        file_path = os.path.join(self.remote_base, relative_path)
        log.debug("read(relative_path=%s,ti=%s): file_path → %s", relative_path, ti, file_path)
        log.debug("read(self=%s,relative_path=%s,ti=%s): file_path → %s", self, relative_path, ti, file_path)
        if self.hook.check_for_path(file_path):
            logs.append(self.hook.read_file(file_path).decode("utf-8"))
        else:
            messages.append(f"No logs found on hdfs for ti={ti}")
        log.debug("<<< Exiting read(relative_path=%s,ti=%s)", relative_path, ti)
        return messages, logs


class HdfsTaskHandler(FileTaskHandler, LoggingMixin):
    """
    HdfsTaskHandler is a Python logging handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from HDFS.
    """

    def __init__(
        self,
        base_log_folder: str,
        hdfs_log_folder: str,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        self.handler: logging.FileHandler | None = None
        self.remote_base = urlsplit(hdfs_log_folder).path
        self.log_relative_path = ""
        self._hook = None
        self.closed = False
        self.upload_on_close = True

        self.io = HdfsRemoteLogIO(
            remote_base=self.remote_base,
            base_log_folder=base_log_folder,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti)
        log.debug(">>> Entering set_context(ti=%s,identifier=%s)", ti, identifier)
        # Local location and remote location is needed to open and
        # upload local log file to HDFS storage.
        if TYPE_CHECKING:
            assert self.handler is not None

            log.debug("set_context(ti=%s,identifier=%s): is_trigger_log_context → %s", ti, identifier, is_trigger_log_context)
            log.debug("set_context(ti=%s,identifier=%s): self.log_relative_path → %s", ti, identifier, self.log_relative_path)
            log.debug("set_context(self=%s,ti=%s,identifier=%s): is_trigger_log_context → %s", self, ti, identifier, is_trigger_log_context)
            log.debug("set_context(self=%s,ti=%s,identifier=%s): self.upload_on_close → %s", self, ti, identifier, self.upload_on_close)
            log.debug("set_context(self=%s,ti=%s,identifier=%s): self.ti → %s", self, ti, identifier, self.ti)
        full_path = self.handler.baseFilename
        log.debug("set_context(self=%s,ti=%s,identifier=%s): full_path → %s", self, ti, identifier, full_path)
        self.log_relative_path = Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not ti.raw
        self.ti = ti
        # Clear the file first so that duplicate data is not uploaded
        # when reusing the same path (e.g. with rescheduled sensors)
        if self.upload_on_close:
            with open(self.handler.baseFilename, "w"):
                log.error("Exception in set_context(ti=%s,identifier=%s)", ti, identifier, exc_info=True)
                pass
                log.debug("<<< Exiting set_context(ti=%s,identifier=%s)", ti, identifier)

    def close(self):
        """Close and upload local log file to HDFS."""
        log.debug(">>> Entering close()")
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        super().close()

        if not self.upload_on_close:
            log.debug("<<< Exiting close()")
            return

        if hasattr(self, "ti"):
            self.io.upload(self.log_relative_path, self.ti)

        # Mark closed so we don't double write if close is called twice
        self.closed = True
        log.debug("close(self=%s): self.closed → %s", self, self.closed)

    def _read_remote_logs(self, ti, try_number, metadata=None) -> tuple[LogSourceInfo, LogMessages]:
        log.debug(">>> Entering _read_remote_logs(ti=%s,try_number=%s,metadata=%s)", ti, try_number, metadata)
        # Explicitly getting log relative path is necessary as the given
        # task instance might be different from task instance passed
        # in set_context method.
        worker_log_rel_path = self._render_filename(ti, try_number)
        log.debug("_read_remote_logs(self=%s,ti=%s,try_number=%s,metadata=%s): worker_log_rel_path → %s", self, ti, try_number, metadata, worker_log_rel_path)
        log.debug("_read_remote_logs(ti=%s,try_number=%s,metadata=%s): worker_log_rel_path → %s", ti, try_number, metadata, worker_log_rel_path)
        messages, logs = self.io.read(worker_log_rel_path, ti)
        log.debug("<<< Exiting _read_remote_logs(ti=%s,try_number=%s,metadata=%s)", ti, try_number, metadata)
        return messages, logs
