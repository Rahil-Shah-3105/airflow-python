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
import shutil
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit, urlunsplit

import attrs
from azure.core.exceptions import HttpResponseError

from airflow.providers.common.compat.sdk import conf
from airflow.providers.microsoft.azure.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    import logging

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogSourceInfo
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


@attrs.define
class WasbRemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool

    wasb_container: str

    processors = ()

    def upload(self, path: str | os.PathLike, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        logger.debug(">>> Entering upload(path=%s,ti=%s)", path, ti)
        logger.debug("upload(path=%s,ti=%s): remote_loc → %s", path, ti, remote_loc)
        logger.debug("upload(path=%s,ti=%s): local_loc → %s", path, ti, local_loc)
        logger.debug("upload(self=%s,path=%s,ti=%s): local_loc → %s", self, path, ti, local_loc)
        logger.debug("upload(self=%s,path=%s,ti=%s): remote_loc → %s", self, path, ti, remote_loc)
        path = Path(path)
        logger.debug("upload(path=%s,ti=%s): path → %s", path, ti, path)
        if path.is_absolute():
            local_loc = path
            remote_loc = os.path.join(self.remote_base, path.relative_to(self.base_log_folder))
        else:
            local_loc = self.base_log_folder.joinpath(path)
            remote_loc = os.path.join(self.remote_base, path)

        if local_loc.is_file():
            logger.debug("upload(path=%s,ti=%s): has_uploaded → %s", path, ti, has_uploaded)
            logger.debug("upload(path=%s,ti=%s): log → %s", path, ti, log)
            logger.debug("upload(self=%s,path=%s,ti=%s): log → %s", self, path, ti, log)
            logger.debug("upload(self=%s,path=%s,ti=%s): has_uploaded → %s", self, path, ti, has_uploaded)
            # read log and remove old logs to get just the latest additions
            log = local_loc.read_text()
            has_uploaded = self.write(log, remote_loc)
            if has_uploaded and self.delete_local_copy:
                shutil.rmtree(os.path.dirname(local_loc))
                logger.debug("<<< Exiting upload(path=%s,ti=%s)", path, ti)

    @cached_property
    def hook(self):
        """Return WasbHook."""
        logger.debug(">>> Entering hook()")
        remote_conn_id = conf.get("logging", "REMOTE_LOG_CONN_ID")
        logger.debug("hook(self=%s): remote_conn_id → %s", self, remote_conn_id)
        logger.debug("hook(): remote_conn_id → %s", remote_conn_id)
        try:
            from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

            return WasbHook(remote_conn_id)
        except Exception:
            self.log.exception(
                "Could not create a WasbHook with connection id '%s'. "
                "Do you have apache-airflow[azure] installed? "
                "Does connection the connection exist, and is it "
                "configured properly?",
                remote_conn_id,
            )
            logger.debug("<<< Exiting hook()")
            return None

    def _build_legacy_url(self, blob_name: str) -> str:
        logger.debug(">>> Entering _build_legacy_url(blob_name=%s)", blob_name)
        logger.debug("<<< Exiting _build_legacy_url(blob_name=%s)", blob_name)
        return f"https://{self.wasb_container}.blob.core.windows.net/{blob_name}"

    def _build_log_source_url(self, blob_name: str) -> str:
        logger.debug(">>> Entering _build_log_source_url(blob_name=%s)", blob_name)
        if not self.hook:
            return self._build_legacy_url(blob_name)

        blob_service_client = self.hook.blob_service_client
        logger.debug("_build_log_source_url(self=%s,blob_name=%s): blob_service_client → %s", self, blob_name, blob_service_client)
        account_name = getattr(blob_service_client, "account_name", None)
        logger.debug("_build_log_source_url(self=%s,blob_name=%s): account_name → %s", self, blob_name, account_name)
        endpoint = getattr(blob_service_client, "primary_endpoint", None)
        logger.info("_build_log_source_url(self=%s,blob_name=%s): endpoint → %s", self, blob_name, endpoint)
        if isinstance(endpoint, str) and endpoint:
            parsed = urlsplit(endpoint)
            logger.debug("_build_log_source_url(self=%s,blob_name=%s): parsed → %s", self, blob_name, parsed)
            if parsed.scheme and parsed.netloc:
                endpoint_path = parsed.path.rstrip("/")
                logger.debug("_build_log_source_url(self=%s,blob_name=%s): endpoint_path → %s", self, blob_name, endpoint_path)
                # Azurite keeps the account name in the path; WASB SAS-token auth can put a token there.
                if endpoint_path:
                    first_path_segment = endpoint_path.strip("/").split("/", maxsplit=1)[0]
                    if not (isinstance(account_name, str) and first_path_segment == account_name):
                        endpoint_path = ""
                account_url = urlunsplit((parsed.scheme, parsed.netloc, endpoint_path, "", ""))
                logger.debug("_build_log_source_url(self=%s,blob_name=%s): account_url → %s", self, blob_name, account_url)
                return f"{account_url}/{self.wasb_container}/{blob_name}"

        # Best-effort fallback for clients without primary_endpoint; custom endpoints use the branch above.
        if isinstance(account_name, str) and account_name:
            return f"https://{account_name}.blob.core.windows.net/{self.wasb_container}/{blob_name}"

        logger.debug("<<< Exiting _build_log_source_url(blob_name=%s)", blob_name)
        return self._build_legacy_url(blob_name)

    def read(self, relative_path, ti: RuntimeTI) -> tuple[LogSourceInfo, LogMessages | None]:
        logger.debug(">>> Entering read(relative_path=%s,ti=%s)", relative_path, ti)
        messages = []
        logger.debug("read(relative_path=%s,ti=%s): messages → %s", relative_path, ti, messages)
        logger.debug("read(self=%s,relative_path=%s,ti=%s): messages → %s", self, relative_path, ti, messages)
        logs = []
        logger.debug("read(self=%s,relative_path=%s,ti=%s): logs → %s", self, relative_path, ti, logs)
        # TODO: fix this - "relative path" i.e currently REMOTE_BASE_LOG_FOLDER should start with "wasb"
        # unlike others with shceme in URL itself to identify the correct handler.
        # This puts limitations on ways users can name the base_path.
        prefix = os.path.join(self.remote_base, relative_path)
        logger.debug("read(relative_path=%s,ti=%s): prefix → %s", relative_path, ti, prefix)
        blob_names = []
        logger.debug("read(self=%s,relative_path=%s,ti=%s): blob_names → %s", self, relative_path, ti, blob_names)
        logger.debug("read(relative_path=%s,ti=%s): blob_names → %s", relative_path, ti, blob_names)
        try:
            blob_names = self.hook.get_blobs_list(container_name=self.wasb_container, prefix=prefix)
        except HttpResponseError as e:
            messages.append(f"tried listing blobs with prefix={prefix} and container={self.wasb_container}")
            messages.append(f"could not list blobs {e}")
            self.log.exception("can't list blobs")

        if blob_names:
            uris = (self._build_log_source_url(b) for b in blob_names)
            logger.debug("read(self=%s,relative_path=%s,ti=%s): uris → %s", self, relative_path, ti, uris)
            logger.debug("read(relative_path=%s,ti=%s): uris → %s", relative_path, ti, uris)
            if AIRFLOW_V_3_0_PLUS:
                messages = list(uris)
            else:
                messages.extend(["Found remote logs:", *[f"  * {x}" for x in sorted(uris)]])
        else:
            return messages, None

        for name in sorted(blob_names):
            remote_log = ""
            logger.debug("read(self=%s,relative_path=%s,ti=%s): remote_log → %s", self, relative_path, ti, remote_log)
            try:
                remote_log = self.hook.read_file(self.wasb_container, name)
                if remote_log:
                    logs.append(remote_log)
            except Exception as e:
                messages.append(
                    f"Unable to read remote blob '{name}' in container '{self.wasb_container}'\n{e}"
                )
                self.log.exception("Could not read blob")
        logger.debug("<<< Exiting read(relative_path=%s,ti=%s)", relative_path, ti)
        return messages, logs

    def wasb_log_exists(self, remote_log_location: str) -> bool:
        """
        Check if remote_log_location exists in remote storage.

        :param remote_log_location: log's location in remote storage
        :return: True if location exists else False
        """
        logger.debug(">>> Entering wasb_log_exists(remote_log_location=%s)", remote_log_location)
        try:
            return self.hook.check_for_blob(self.wasb_container, remote_log_location)

        except Exception as e:
            self.log.debug('Exception when trying to check remote location: "%s"', e)
        logger.debug("<<< Exiting wasb_log_exists(remote_log_location=%s)", remote_log_location)
        return False

    def wasb_read(self, remote_log_location: str, return_error: bool = False):
        """
        Return the log found at the remote_log_location. Returns '' if no logs are found or there is an error.

        :param remote_log_location: the log's location in remote storage
        :param return_error: if True, returns a string error message if an
            error occurs. Otherwise returns '' when an error occurs.
        """
        logger.debug(">>> Entering wasb_read(remote_log_location=%s,return_error=%s)", remote_log_location, return_error)
        try:
            return self.hook.read_file(self.wasb_container, remote_log_location)
        except Exception:
            msg = f"Could not read logs from {remote_log_location}"
            logger.debug("wasb_read(self=%s,remote_log_location=%s,return_error=%s): msg → %s", self, remote_log_location, return_error, msg)
            self.log.exception(msg)
            # return error if needed
            if return_error:
                return msg
            logger.debug("<<< Exiting wasb_read(remote_log_location=%s,return_error=%s)", remote_log_location, return_error)
            return ""

    def write(self, log: str, remote_log_location: str, append: bool = True) -> bool:
        """
        Write the log to the remote_log_location. Fails silently if no hook was created.

        :param log: the log to write to the remote_log_location
        :param remote_log_location: the log's location in remote storage
        :param append: if False, any existing log file is overwritten. If True,
            the new log is appended to any existing logs.
        """
        logger.debug(">>> Entering write(log=%s,remote_log_location=%s,append=%s)", log, remote_log_location, append)
        logger.debug("write(log=%s,remote_log_location=%s,append=%s): old_log → %s", log, remote_log_location, append, old_log)
        logger.debug("write(self=%s,log=%s,remote_log_location=%s,append=%s): old_log → %s", self, log, remote_log_location, append, old_log)
        logger.debug("write(log=%s,remote_log_location=%s,append=%s): log → %s", log, remote_log_location, append, log)
        if append and self.wasb_log_exists(remote_log_location):
            old_log = self.wasb_read(remote_log_location)
            log = f"{old_log}\n{log}" if old_log else log

        try:
            self.hook.load_string(log, self.wasb_container, remote_log_location, overwrite=True)
        except Exception:
            self.log.exception("Could not write logs to %s", remote_log_location)
            return False
        logger.debug("<<< Exiting write(log=%s,remote_log_location=%s,append=%s)", log, remote_log_location, append)
        return True


class WasbTaskHandler(FileTaskHandler, LoggingMixin):
    """
    WasbTaskHandler is a python log handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from Wasb remote storage.
    """

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        wasb_log_folder: str,
        wasb_container: str,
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
        self.log_relative_path = ""
        self.closed = False
        self.upload_on_close = True
        self.io = WasbRemoteLogIO(
            base_log_folder=base_log_folder,
            remote_base=wasb_log_folder,
            wasb_container=wasb_container,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti, identifier=identifier)
        logger.debug(">>> Entering set_context(ti=%s,identifier=%s)", ti, identifier)
        # Local location and remote location is needed to open and
        # upload local log file to Wasb remote storage.
        if TYPE_CHECKING:
            assert self.handler is not None
            logger.debug("<<< Exiting set_context(ti=%s,identifier=%s)", ti, identifier)
            logger.debug("set_context(ti=%s,identifier=%s): is_trigger_log_context → %s", ti, identifier, is_trigger_log_context)
            logger.debug("set_context(self=%s,ti=%s,identifier=%s): full_path → %s", self, ti, identifier, full_path)
            logger.debug("set_context(ti=%s,identifier=%s): self.log_relative_path → %s", ti, identifier, self.log_relative_path)
            logger.debug("set_context(self=%s,ti=%s,identifier=%s): is_trigger_log_context → %s", self, ti, identifier, is_trigger_log_context)
            logger.debug("set_context(ti=%s,identifier=%s): self.upload_on_close → %s", ti, identifier, self.upload_on_close)

        self.ti = ti
        logger.debug("set_context(self=%s,ti=%s,identifier=%s): self.ti → %s", self, ti, identifier, self.ti)
        full_path = self.handler.baseFilename
        self.log_relative_path = Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not getattr(ti, "raw", None)

    def close(self) -> None:
        """Close and upload local log file to remote storage Wasb."""
        logger.debug(">>> Entering close()")
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        super().close()

        if not self.upload_on_close:
            logger.debug("<<< Exiting close()")
            return

        if hasattr(self, "ti"):
            self.io.upload(self.log_relative_path, self.ti)

        # Mark closed so we don't double write if close is called twice
        self.closed = True
        logger.debug("close(self=%s): self.closed → %s", self, self.closed)

    def _read_remote_logs(self, ti, try_number, metadata=None) -> tuple[LogSourceInfo, LogMessages]:
        logger.debug(">>> Entering _read_remote_logs(ti=%s,try_number=%s,metadata=%s)", ti, try_number, metadata)
        # Explicitly getting log relative path is necessary as the given
        # task instance might be different than task instance passed in
        # in set_context method.
        worker_log_rel_path = self._render_filename(ti, try_number)
        logger.debug("_read_remote_logs(self=%s,ti=%s,try_number=%s,metadata=%s): worker_log_rel_path → %s", self, ti, try_number, metadata, worker_log_rel_path)
        logger.debug("_read_remote_logs(ti=%s,try_number=%s,metadata=%s): worker_log_rel_path → %s", ti, try_number, metadata, worker_log_rel_path)

        messages, logs = self.io.read(worker_log_rel_path, ti)

        if logs is None:
            logs = []
            logger.debug("_read_remote_logs(self=%s,ti=%s,try_number=%s,metadata=%s): logs → %s", self, ti, try_number, metadata, logs)
            if not AIRFLOW_V_3_0_PLUS:
                messages.append(f"No logs found in WASB; ti={ti}")

        logger.debug("<<< Exiting _read_remote_logs(ti=%s,try_number=%s,metadata=%s)", ti, try_number, metadata)
        return messages, logs
