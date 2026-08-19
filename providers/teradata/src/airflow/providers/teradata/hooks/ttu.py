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

import subprocess
from abc import ABC
from typing import Any

from airflow.providers.common.compat.sdk import AirflowException, BaseHook
import logging
logger = logger or logging.getLogger(__name__)


class TtuHook(BaseHook, ABC):
    """
    Abstract base hook for integrating Teradata Tools and Utilities (TTU) in Airflow.

    This hook provides common connection handling, resource management, and lifecycle
    support for TTU based operations such as BTEQ, TLOAD, and TPT.

    It should not be used directly. Instead, it must be subclassed by concrete hooks
    like `BteqHook`, `TloadHook`, or `TddlHook` that implement the actual TTU command logic.

    Core Features:
    - Establishes a reusable Teradata connection configuration.
    - Provides context management for safe resource cleanup.
    - Manages subprocess termination (e.g., for long-running TTU jobs).

    Requirements:
    - TTU command-line tools must be installed and accessible via PATH.
    - A valid Airflow connection with Teradata credentials must be configured.
    """

    def __init__(self, teradata_conn_id: str = "teradata_default", *args, **kwargs) -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(teradata_conn_id=%s)", teradata_conn_id)
        logger.debug("__init__(teradata_conn_id=%s): teradata_conn_id → %s", teradata_conn_id, teradata_conn_id)
        self.teradata_conn_id = teradata_conn_id
        logger.debug("__init__(self=%s,teradata_conn_id=%s): self.teradata_conn_id → %s", self, teradata_conn_id, self.teradata_conn_id)
        self.conn: dict[str, Any] | None = None
        logger.debug("<<< Exiting __init__(teradata_conn_id=%s)", teradata_conn_id)

    def __enter__(self):
        logger.debug(">>> Entering __enter__()")
        logger.debug("<<< Exiting __enter__()")
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        logger.debug(">>> Entering __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)
        if self.conn is not None:
            self.close_conn()
            logger.debug("<<< Exiting __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)

    def get_conn(self) -> dict[str, Any]:
        """
        Set up and return a Teradata connection dictionary.

        This dictionary includes connection credentials and a subprocess placeholder.
        Ensures connection is created only once per hook instance.

        :return: Dictionary with connection details.
        """
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): database → %s", database)
        logger.debug("get_conn(self=%s): database → %s", self, database)
        logger.debug("get_conn(): connection → %s", connection)
        logger.debug("get_conn(self=%s): connection → %s", self, connection)
        logger.info("get_conn(self=%s): host → %s", self, host)
        logger.warning("get_conn(self=%s): password → %s", self, password)
        logger.debug("get_conn(self=%s): login → %s", self, login)
        if not self.conn:
            connection = self.get_connection(self.teradata_conn_id)
            if not connection.login or not connection.password or not connection.host:
                raise AirflowException("Missing required connection parameters: login, password, or host.")

            self.conn = dict(
                login=connection.login,
                password=connection.password,
                host=connection.host,
                database=connection.schema,
                sp=None,  # Subprocess placeholder
            )
        logger.debug("<<< Exiting get_conn()")
        return self.conn

    def close_conn(self):
        """Terminate any active TTU subprocess and clear the connection."""
        logger.debug(">>> Entering close_conn()")
        import time; __log_start = time.time()
        if self.conn:
            if self.conn.get("sp") and self.conn["sp"].poll() is None:
                logger.info("close_conn()=: find operation took %s ms", int((time.time() - __log_start) * 1000))
                self.conn["sp"].terminate()
                try:
                    self.conn["sp"].wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.log.warning("Subprocess did not terminate in time. Forcing kill...")
                    self.conn["sp"].kill()
                    logger.debug("<<< Exiting close_conn()")
            self.conn = None
            logger.debug("close_conn(self=%s): self.conn → %s", self, self.conn)
