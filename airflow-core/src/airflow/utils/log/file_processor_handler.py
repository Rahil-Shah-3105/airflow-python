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
from datetime import datetime
from pathlib import Path

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.utils.helpers import parse_template_string
from airflow.utils.log.logging_mixin import SetContextPropagate
from airflow.utils.log.non_caching_file_handler import NonCachingFileHandler

logger = logging.getLogger(__name__)


class FileProcessorHandler(logging.Handler):
    """
    FileProcessorHandler is a python log handler that handles dag processor logs.

    It creates and delegates log handling to `logging.FileHandler`
    after receiving dag processor context.

    :param base_log_folder: Base log folder to place logs.
    :param filename_template: template filename string
    """

    def __init__(self, base_log_folder, filename_template):
        super().__init__()
        logger.debug(">>> Entering __init__(base_log_folder=%s,filename_template=%s)", base_log_folder, filename_template)
        self.handler = None
        logger.debug("__init__(self=%s,base_log_folder=%s,filename_template=%s): self.handler → %s", self, base_log_folder, filename_template, self.handler)
        self.base_log_folder = base_log_folder
        logger.debug("__init__(self=%s,base_log_folder=%s,filename_template=%s): self.base_log_folder → %s", self, base_log_folder, filename_template, self.base_log_folder)
        self.dag_dir = str(Path(settings.DAGS_FOLDER).expanduser())
        logger.debug("__init__(base_log_folder=%s,filename_template=%s): self.dag_dir → %s", base_log_folder, filename_template, self.dag_dir)
        self.filename_template, self.filename_jinja_template = parse_template_string(filename_template)

        self._cur_date = datetime.today()
        logger.debug("__init__(base_log_folder=%s,filename_template=%s): self._cur_date → %s", base_log_folder, filename_template, self._cur_date)
        Path(self._get_log_directory()).mkdir(parents=True, exist_ok=True)

        self._symlink_latest_log_directory()
        logger.debug("<<< Exiting __init__(base_log_folder=%s,filename_template=%s)", base_log_folder, filename_template)

    def set_context(self, filename):
        """
        Provide filename context to airflow task handler.

        :param filename: filename in which the dag is located
        """
        logger.debug(">>> Entering set_context(filename=%s)", filename)
        logger.debug("set_context(self=%s,filename=%s): handler → %s", self, filename, handler)
        local_loc = self._init_file(filename)
        logger.debug("set_context(self=%s,filename=%s): local_loc → %s", self, filename, local_loc)
        logger.debug("set_context(filename=%s): local_loc → %s", filename, local_loc)
        self.handler = NonCachingFileHandler(local_loc)
        logger.debug("set_context(filename=%s): self.handler → %s", filename, self.handler)
        self.handler.setFormatter(self.formatter)
        self.handler.setLevel(self.level)

        if self._cur_date < datetime.today():
            self._symlink_latest_log_directory()
            self._cur_date = datetime.today()
            logger.debug("set_context(filename=%s): self._cur_date → %s", filename, self._cur_date)

        logger.debug("<<< Exiting set_context(filename=%s)", filename)
        return SetContextPropagate.DISABLE_PROPAGATE

    def emit(self, record):
        logger.debug(">>> Entering emit(record=%s)", record)
        if self.handler is not None:
            self.handler.emit(record)
            logger.debug("<<< Exiting emit(record=%s)", record)

    def flush(self):
        logger.debug(">>> Entering flush()")
        import time; __log_start = time.time()
        if self.handler is not None:
            logger.debug("<<< Exiting flush()")
            logger.info("flush()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
            self.handler.flush()

    def close(self):
        logger.debug(">>> Entering close()")
        if self.handler is not None:
            self.handler.close()
            logger.debug("<<< Exiting close()")

    def _render_filename(self, filename):
        logger.debug(">>> Entering _render_filename(filename=%s)", filename)
        # Airflow log path used to be generated by `os.path.relpath(filename, self.dag_dir)`, however all DAGs
        # in airflow source code are not located in the DAG dir as other DAGs.
        # That will create a log filepath which is not under control since it could be outside
        # of the log dir. The change here is to make sure the log path for DAGs in airflow code
        # is always inside the log dir as other DAGs. To be differentiate with regular DAGs,
        # their logs will be in the `log_dir/native_dags`.
        import airflow

        airflow_directory = airflow.__path__[0]
        logger.debug("_render_filename(self=%s,filename=%s): airflow_directory → %s", self, filename, airflow_directory)
        if filename.startswith(airflow_directory):
            filename = str(Path("native_dags") / Path(filename).relative_to(airflow_directory))
            logger.debug("_render_filename(filename=%s): filename → %s", filename, filename)
            logger.debug("_render_filename(filename=%s): ctx → %s", filename, ctx)
        else:
            filename = str(Path(filename).relative_to(self.dag_dir))
        ctx = {"filename": filename}
        logger.debug("_render_filename(self=%s,filename=%s): ctx → %s", self, filename, ctx)

        if self.filename_jinja_template:
            return self.filename_jinja_template.render(**ctx)

        logger.debug("<<< Exiting _render_filename(filename=%s)", filename)
        return self.filename_template.format(filename=ctx["filename"])

    def _get_log_directory(self):
        logger.debug(">>> Entering _get_log_directory()")
        logger.debug("<<< Exiting _get_log_directory()")
        return str(Path(self.base_log_folder) / timezone.utcnow().strftime("%Y-%m-%d"))

    def _symlink_latest_log_directory(self):
        """
        Create symbolic link to the current day's log directory.

        Allows easy access to the latest scheduler log files.

        :return: None
        """
        logger.debug(">>> Entering _symlink_latest_log_directory()")
        logger.debug("_symlink_latest_log_directory(): rel_link_target → %s", rel_link_target)
        logger.debug("_symlink_latest_log_directory(self=%s): rel_link_target → %s", self, rel_link_target)
        log_directory = Path(self._get_log_directory())
        logger.debug("_symlink_latest_log_directory(self=%s): log_directory → %s", self, log_directory)
        logger.debug("_symlink_latest_log_directory(): log_directory → %s", log_directory)
        latest_log_directory_path = Path(self.base_log_folder) / "latest"
        logger.debug("_symlink_latest_log_directory(self=%s): latest_log_directory_path → %s", self, latest_log_directory_path)
        logger.debug("_symlink_latest_log_directory(): latest_log_directory_path → %s", latest_log_directory_path)
        if log_directory.is_dir():
            rel_link_target = log_directory.relative_to(latest_log_directory_path.parent)
            try:
                # if symlink exists but is stale, update it
                if latest_log_directory_path.is_symlink():
                    if latest_log_directory_path.resolve() != log_directory.resolve():
                        os.unlink(latest_log_directory_path)
                        os.symlink(rel_link_target, latest_log_directory_path)
                elif latest_log_directory_path.is_dir() or latest_log_directory_path.is_file():
                    logger.warning(
                        "%s already exists as a dir/file. Skip creating symlink.", latest_log_directory_path
                    )
                else:
                    os.symlink(rel_link_target, latest_log_directory_path)
            except OSError:
                logger.warning("OSError while attempting to symlink the latest log directory")
                logger.debug("<<< Exiting _symlink_latest_log_directory()")

    def _init_file(self, filename):
        """
        Create log file and directory if required.

        :param filename: task instance object
        :return: relative log path of the given task instance
        """
        logger.debug(">>> Entering _init_file(filename=%s)", filename)
        relative_log_file_path = Path(self._get_log_directory()) / self._render_filename(filename)
        logger.debug("_init_file(self=%s,filename=%s): relative_log_file_path → %s", self, filename, relative_log_file_path)
        logger.debug("_init_file(filename=%s): relative_log_file_path → %s", filename, relative_log_file_path)
        log_file_path = relative_log_file_path.absolute()
        logger.debug("_init_file(self=%s,filename=%s): log_file_path → %s", self, filename, log_file_path)
        logger.debug("_init_file(filename=%s): log_file_path → %s", filename, log_file_path)
        directory = log_file_path.parent
        logger.debug("_init_file(self=%s,filename=%s): directory → %s", self, filename, directory)

        directory.mkdir(parents=True, exist_ok=True)

        if not log_file_path.exists():
            open(log_file_path, "a").close()

        logger.debug("<<< Exiting _init_file(filename=%s)", filename)
        return str(log_file_path)
