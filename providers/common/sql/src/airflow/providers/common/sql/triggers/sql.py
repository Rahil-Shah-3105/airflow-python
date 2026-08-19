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

from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_2_PLUS
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from typing import Any
    import logging
log = logging.getLogger(__name__)


class SQLExecuteQueryTrigger(BaseTrigger):
    """
    A trigger that executes SQL code in async mode.

    :param sql: the sql statement to be executed (str) or a list of sql statements to execute
    :param conn_id: the connection ID used to connect to the database
    :param hook_params: hook parameters
    """

    def __init__(
        self,
        sql: str | list[str],
        conn_id: str,
        hook_params: dict | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.sql = sql
        self.conn_id = conn_id
        self.hook_params = hook_params

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the SQLExecuteQueryTrigger arguments and classpath."""
        log.debug(">>> Entering serialize()")
        return (
            f"{self.__class__.__module__}.{self.__class__.__name__}",
            {
                "sql": self.sql,
                "conn_id": self.conn_id,
                "hook_params": self.hook_params,
            },
        )
        log.debug("<<< Exiting serialize()")

    def get_hook(self) -> DbApiHook:
        """
        Return DbApiHook.

        :return: DbApiHook for this connection
        """
        log.debug(">>> Entering get_hook()")
        connection = BaseHook.get_connection(self.conn_id)
        log.debug("get_hook(self=%s): connection → %s", self, connection)
        log.debug("get_hook(): connection → %s", connection)
        hook = connection.get_hook(hook_params=self.hook_params)
        log.debug("get_hook(self=%s): hook → %s", self, hook)
        log.debug("get_hook(): hook → %s", hook)
        if not isinstance(hook, DbApiHook):
            raise AirflowException(
                f"You are trying to use `common-sql` with {hook.__class__.__name__},"
                " but its provider does not support it. Please upgrade the provider to a version that"
                " supports `common-sql`. The hook class should be a subclass of"
                f" `{hook.__class__.__module__}.{hook.__class__.__name__}`."
                f" Got {hook.__class__.__name__} hook with class hierarchy: {hook.__class__.mro()}"
            )
        log.debug("<<< Exiting get_hook()")
        return hook

    async def _get_records(self) -> Any:
        log.debug(">>> Entering _get_records()")
        from asgiref.sync import sync_to_async

        hook = self.get_hook()
        log.debug("_get_records(self=%s): hook → %s", self, hook)
        log.debug("_get_records(): hook → %s", hook)

        if AIRFLOW_V_3_2_PLUS:
            # This is only supported from Airflow 3.2 or higher due to added async support in CommsDecoder
            return await sync_to_async(hook.get_records)(self.sql)
        log.debug("<<< Exiting _get_records()")
        return hook.get_records(self.sql)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        log.debug(">>> Entering run()")
        try:
            self.log.info("Extracting data from %s", self.conn_id)
            self.log.info("Executing: \n %s", self.sql)
            self.log.info("Reading records from %s", self.conn_id)

            results = await self._get_records()
            log.debug("run(self=%s): results → %s", self, results)

            self.log.info("Reading records from %s done!", self.conn_id)
            self.log.debug("results: %s", results)
            yield TriggerEvent({"status": "success", "results": results})
        except Exception as e:
            self.log.exception("An error occurred: %s", e)
            log.debug("<<< Exiting run()")
            yield TriggerEvent({"status": "failure", "message": str(e)})
