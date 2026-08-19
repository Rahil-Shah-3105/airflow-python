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
from typing import TYPE_CHECKING, Any

from airflow.sdk.definitions._internal.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from airflow.sdk.definitions.connection import Connection

log = logging.getLogger(__name__)


class BaseHook(LoggingMixin):
    """
    Abstract base class for hooks.

    Hooks are meant as an interface to
    interact with external systems. MySqlHook, HiveHook, PigHook return
    object that can handle the connection and interaction to specific
    instances of these systems, and expose consistent methods to interact
    with them.

    :param logger_name: Name of the logger used by the Hook to emit logs.
        If set to `None` (default), the logger name will fall back to
        `airflow.task.hooks.{class.__module__}.{class.__name__}` (e.g. DbApiHook will have
        *airflow.task.hooks.airflow.providers.common.sql.hooks.sql.DbApiHook* as logger).
    """

    def __init__(self, logger_name: str | None = None):
        super().__init__()
        log.debug(">>> Entering __init__(logger_name=%s)", logger_name)
        self._log_config_logger_name = "airflow.task.hooks"
        log.debug("__init__(self=%s,logger_name=%s): self._log_config_logger_name → %s", self, logger_name, self._log_config_logger_name)
        log.debug("__init__(logger_name=%s): self._log_config_logger_name → %s", logger_name, self._log_config_logger_name)
        self._logger_name = logger_name
        log.debug("__init__(self=%s,logger_name=%s): self._logger_name → %s", self, logger_name, self._logger_name)
        log.debug("<<< Exiting __init__(logger_name=%s)", logger_name)

    @classmethod
    def get_connection(cls, conn_id: str) -> Connection:
        """
        Get connection, given connection id.

        :param conn_id: connection id
        :return: connection
        """
        log.debug(">>> Entering get_connection(conn_id=%s)", conn_id)
        import time; __log_start = time.time()
        from airflow.sdk.definitions.connection import Connection

        log.info("get_connection(conn_id)=%s: find operation took %s ms", conn_id, int((time.time() - __log_start) * 1000))
        conn = Connection.get(conn_id)
        log.debug("get_connection(cls=%s,conn_id=%s): conn → %s", cls, conn_id, conn)
        log.debug("Connection Retrieved '%s' (via task-sdk)", conn.conn_id)
        log.debug("<<< Exiting get_connection(conn_id=%s)", conn_id)
        return conn

    @classmethod
    async def aget_connection(cls, conn_id: str) -> Connection:
        """
        Get connection (async), given connection id.

        :param conn_id: connection id
        :return: connection
        """
        log.debug(">>> Entering aget_connection(conn_id=%s)", conn_id)
        from airflow.sdk.definitions.connection import Connection

        conn = await Connection.async_get(conn_id)
        log.debug("aget_connection(cls=%s,conn_id=%s): conn → %s", cls, conn_id, conn)
        log.debug("Connection Retrieved '%s' (via task-sdk)", conn.conn_id)
        log.debug("<<< Exiting aget_connection(conn_id=%s)", conn_id)
        return conn

    @classmethod
    def get_hook(cls, conn_id: str, hook_params: dict | None = None):
        """
        Return default hook for this connection id.

        :param conn_id: connection id
        :param hook_params: hook parameters
        :return: default hook for this connection
        """
        log.debug(">>> Entering get_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        connection = cls.get_connection(conn_id)
        log.debug("get_hook(cls=%s,conn_id=%s,hook_params=%s): connection → %s", cls, conn_id, hook_params, connection)
        log.debug("get_hook(conn_id=%s,hook_params=%s): connection → %s", conn_id, hook_params, connection)
        log.debug("<<< Exiting get_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        return connection.get_hook(hook_params=hook_params)

    @classmethod
    async def aget_hook(cls, conn_id: str, hook_params: dict | None = None):
        """
        Return default hook for this connection id (async version).

        Use this instead of :meth:`get_hook` when calling from an async context
        (e.g. inside ``aexecute``).  Calling the sync :meth:`get_hook` from the
        event loop thread blocks the loop and can cause a deadlock when another
        coroutine is concurrently communicating with the supervisor.

        :param conn_id: connection id
        :param hook_params: hook parameters
        :return: default hook for this connection
        """
        log.debug(">>> Entering aget_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        connection = await cls.aget_connection(conn_id)
        log.debug("aget_hook(cls=%s,conn_id=%s,hook_params=%s): connection → %s", cls, conn_id, hook_params, connection)
        log.debug("aget_hook(conn_id=%s,hook_params=%s): connection → %s", conn_id, hook_params, connection)
        log.debug("<<< Exiting aget_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        return connection.get_hook(hook_params=hook_params)

    def get_conn(self) -> Any:
        """Return connection for the hook."""
        log.debug(">>> Entering get_conn()")
        log.debug("<<< Exiting get_conn()")
        raise NotImplementedError()

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        log.debug(">>> Entering get_connection_form_widgets()")
        log.debug("<<< Exiting get_connection_form_widgets()")
        return {}

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        log.debug(">>> Entering get_ui_field_behaviour()")
        log.debug("<<< Exiting get_ui_field_behaviour()")
        return {}
