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

import contextlib
import logging
import os
import shutil
from datetime import datetime
from pathlib import Path

import pytest

from airflow.configuration import AIRFLOW_HOME, AirflowConfigParser, get_airflow_config
from airflow.exceptions import AirflowException

from tests_common.test_utils import AIRFLOW_MAIN_FOLDER
from tests_common.test_utils.logging_command_executor import get_executor

DEFAULT_DAG_FOLDER = os.path.join(AIRFLOW_MAIN_FOLDER, "airflow", "example_dags")


def get_default_logs_if_none(logs: str | None) -> str:
    log.debug(">>> Entering get_default_logs_if_none(logs=%s)", logs)
    if logs is None:
        return os.path.join(AIRFLOW_HOME, "logs")
    log.debug("<<< Exiting get_default_logs_if_none(logs=%s)", logs)
    return logs


def resolve_logs_folder() -> str:
    """Return LOGS folder specified in current Airflow config."""
    log.debug(">>> Entering resolve_logs_folder()")
    config_file = get_airflow_config(AIRFLOW_HOME)
    log.debug("resolve_logs_folder(): config_file → %s", config_file)
    conf = AirflowConfigParser()
    log.debug("resolve_logs_folder(): conf → %s", conf)
    conf.read(config_file)
    try:
        return get_default_logs_if_none(conf.get("logging", "base_log_folder"))
    except AirflowException:
        log.error("Exception in resolve_logs_folder()", exc_info=True)
        try:
            return get_default_logs_if_none(conf.get("core", "base_log_folder"))
        except AirflowException:
            pass
    log.debug("<<< Exiting resolve_logs_folder()")
    return get_default_logs_if_none(None)


class SystemTest:
    """Base class for system tests."""

    log: logging.Logger

    @staticmethod
    @pytest.fixture(autouse=True, scope="class")
    def setup_logger(request):
        log.debug(">>> Entering setup_logger(request=%s)", request)
        klass = request.cls
        log.debug("setup_logger(request=%s): klass → %s", request, klass)
        klass.log = logging.getLogger(klass.__module__ + "." + klass.__name__)
        log.debug("<<< Exiting setup_logger(request=%s)", request)

    @pytest.fixture(autouse=True)
    def setup_system(self):
        """
        Set up system tests.

        We want to avoid random errors while database got reset - those
        Are apparently triggered by parser trying to parse DAGs while
        The tables are dropped. We move the dags temporarily out of the dags folder
        and move them back after reset.

        We also remove all logs from logs directory to have a clear log state and see only logs from this
        test.
        """
        log.debug(">>> Entering setup_system()")
        print()
        print("Removing all log files except previous_runs")
        log.debug("setup_system(): files → %s", files)
        log.debug("setup_system(): logs_folder → %s", logs_folder)
        log.debug("setup_system(self=%s): logs_folder → %s", self, logs_folder)
        log.debug("setup_system(self=%s): files → %s", self, files)
        log.debug("setup_system(): file_path → %s", file_path)
        log.debug("setup_system(self=%s): file_path → %s", self, file_path)
        print()
        logs_folder = resolve_logs_folder()
        files = os.listdir(logs_folder)
        for file in files:
            file_path = os.path.join(logs_folder, file)
            if os.path.isfile(file_path):
                os.remove(file_path)
            elif os.path.isdir(file) and file != "previous_runs":
                shutil.rmtree(file_path, ignore_errors=True)
        yield
        #  We save the logs to a separate directory so that we can see them later.
        date_str = datetime.now().strftime("%Y-%m-%d_%H_%M_%S")
        log.debug("setup_system(self=%s): date_str → %s", self, date_str)
        log.debug("setup_system(): date_str → %s", date_str)
        logs_folder = resolve_logs_folder()
        print()
        print(f"Saving all log files to {logs_folder}/previous_runs/{date_str}")
        print()
        target_dir = os.path.join(logs_folder, "previous_runs", date_str)
        log.debug("setup_system(self=%s): target_dir → %s", self, target_dir)
        log.debug("setup_system(): target_dir → %s", target_dir)
        Path(target_dir).mkdir(parents=True, exist_ok=True, mode=0o755)
        files = os.listdir(logs_folder)
        for file in files:
            if file != "previous_runs":
                file_path = os.path.join(logs_folder, file)
                shutil.move(file_path, target_dir)
                log.debug("<<< Exiting setup_system()")

    @staticmethod
    def execute_cmd(*args, **kwargs):
        log.debug(">>> Entering execute_cmd()")
        executor = get_executor()
        log.debug("execute_cmd(): executor → %s", executor)
        log.debug("<<< Exiting execute_cmd()")
        return executor.execute_cmd(*args, **kwargs)

    @staticmethod
    def check_output(*args, **kwargs):
        log.debug(">>> Entering check_output()")
        executor = get_executor()
        log.debug("check_output(): executor → %s", executor)
        log.debug("<<< Exiting check_output()")
        return executor.check_output(*args, **kwargs)

    @staticmethod
    def _print_all_log_files():
        log.debug(">>> Entering _print_all_log_files()")
        print()
        print("Printing all log files")
        print()
        logs_folder = resolve_logs_folder()
        log.debug("_print_all_log_files(): logs_folder → %s", logs_folder)
        for dirpath, _, filenames in os.walk(logs_folder):
            if "/previous_runs" not in dirpath:
                for name in filenames:
                    filepath = os.path.join(dirpath, name)
                    log.debug("_print_all_log_files(): filepath → %s", filepath)
                    print()
                    print(f" ================ Content of {filepath} ===============================")
                    print()
                    with open(filepath) as f:
                        print(f.read())
                        log.debug("<<< Exiting _print_all_log_files()")

    @staticmethod
    def create_dummy_file(filename, dir_path="/tmp"):
        log.debug(">>> Entering create_dummy_file(filename=%s,dir_path=%s)", filename, dir_path)
        os.makedirs(dir_path, exist_ok=True)
        full_path = os.path.join(dir_path, filename)
        log.debug("create_dummy_file(filename=%s,dir_path=%s): full_path → %s", filename, dir_path, full_path)
        with open(full_path, "wb") as f:
            log.error("Exception in create_dummy_file(filename=%s,dir_path=%s)", filename, dir_path, exc_info=True)
            f.write(os.urandom(1 * 1024 * 1024))
            log.debug("<<< Exiting create_dummy_file(filename=%s,dir_path=%s)", filename, dir_path)

    @staticmethod
    def delete_dummy_file(filename, dir_path):
        log.debug(">>> Entering delete_dummy_file(filename=%s,dir_path=%s)", filename, dir_path)
        full_path = os.path.join(dir_path, filename)
        log.debug("delete_dummy_file(filename=%s,dir_path=%s): full_path → %s", filename, dir_path, full_path)
        with contextlib.suppress(FileNotFoundError):
            os.remove(full_path)
            log.error("Exception in delete_dummy_file(filename=%s,dir_path=%s)", filename, dir_path, exc_info=True)
        if dir_path != "/tmp":
            log.debug("<<< Exiting delete_dummy_file(filename=%s,dir_path=%s)", filename, dir_path)
            shutil.rmtree(dir_path, ignore_errors=True)
