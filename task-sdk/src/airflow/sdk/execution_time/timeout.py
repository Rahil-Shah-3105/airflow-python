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

import structlog

from airflow.sdk.exceptions import AirflowTaskTimeout


class TimeoutPosix:
    """POSIX Timeout version: To be used in a ``with`` block and timeout its content."""

    def __init__(self, seconds=1, error_message="Timeout"):
        super().__init__()
        log.debug(">>> Entering __init__(seconds=%s,error_message=%s)", seconds, error_message)
        log.debug("__init__(seconds=%s,error_message=%s): error_message → %s", seconds, error_message, error_message)
        self.seconds = seconds
        log.debug("__init__(self=%s,seconds=%s,error_message=%s): self.seconds → %s", self, seconds, error_message, self.seconds)
        self.error_message = error_message + ", PID: " + str(os.getpid())
        self.log = structlog.get_logger(logger_name="task")
        log.debug("__init__(seconds=%s,error_message=%s): self.log → %s", seconds, error_message, self.log)
        self._timeout_supported = False
        log.debug("__init__(self=%s,seconds=%s,error_message=%s): self._timeout_supported → %s", self, seconds, error_message, self._timeout_supported)
        log.debug("<<< Exiting __init__(seconds=%s,error_message=%s)", seconds, error_message)

    def handle_timeout(self, signum, frame):
        """Log information and raises AirflowTaskTimeout."""
        log.debug(">>> Entering handle_timeout(signum=%s,frame=%s)", signum, frame)
        self.log.error("Process timed out", pid=os.getpid())
        log.debug("<<< Exiting handle_timeout(signum=%s,frame=%s)", signum, frame)
        raise AirflowTaskTimeout(self.error_message)

    def __enter__(self):
        log.debug(">>> Entering __enter__()")
        import signal

        try:
            signal.signal(signal.SIGALRM, self.handle_timeout)
            signal.setitimer(signal.ITIMER_REAL, self.seconds)
            log.debug("__enter__(self=%s): signal → %s", self, signal)
            self._timeout_supported = True
            log.debug("__enter__(self=%s): self._timeout_supported → %s", self, self._timeout_supported)
        except (AttributeError, ValueError):
            self.log.warning(
                "TimeoutPosix requires signal.SIGALRM and the main thread. Proceeding without a timeout."
            )
        log.debug("<<< Exiting __enter__()")
        return self

    def __exit__(self, type_, value, traceback):
        log.debug(">>> Entering __exit__(type_=%s,value=%s,traceback=%s)", type_, value, traceback)
        if not self._timeout_supported:
            log.debug("<<< Exiting __exit__(type_=%s,value=%s,traceback=%s)", type_, value, traceback)
            return
        import signal

        signal.setitimer(signal.ITIMER_REAL, 0)
        log.debug("__exit__(self=%s,type_=%s,value=%s,traceback=%s): signal → %s", self, type_, value, traceback, signal)


timeout = TimeoutPosix
