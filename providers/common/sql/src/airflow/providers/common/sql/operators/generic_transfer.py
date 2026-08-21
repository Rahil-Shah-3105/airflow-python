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

from collections.abc import Callable, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import AirflowException, BaseHook, BaseOperator, conf
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.common.sql.triggers.sql import SQLExecuteQueryTrigger

if TYPE_CHECKING:
    import jinja2

    from airflow.providers.common.compat.sdk import Context
    import logging
log = logging.getLogger(__name__)


class GenericTransfer(BaseOperator):
    """
    Moves data from a connection to another.

    Assuming that they both provide the required methods in their respective hooks.
    The source hook needs to expose a `get_records` method, and the destination a
    `insert_rows` method.

    This is meant to be used on small-ish datasets that fit in memory.

    :param sql: SQL query to execute against the source database. (templated)
    :param destination_table: target table. (templated)
    :param source_conn_id: source connection. (templated)
    :param source_hook_params: source hook parameters.
    :param destination_conn_id: destination connection. (templated)
    :param destination_hook_params: destination hook parameters.
    :param rows_processor: (optional) A callable applied once per batch of rows before insertion.
        It receives the full list of rows and the task context, and must return a list of rows compatible with
        the underlying hook's.
    :param preoperator: sql statement or list of statements to be
        executed prior to loading the data. (templated)
    :param insert_args: extra params for `insert_rows` method.
    :param page_size: number of records to be read in paginated mode (optional).
    :param paginated_sql_statement_clause: SQL statement clause to be used for pagination (optional).
    :param deferrable: Run operator in deferrable mode (only effective in paginated mode, i.e.
        when `page_size` is set and `sql` is a string).
    """

    template_fields: Sequence[str] = (
        "source_conn_id",
        "destination_conn_id",
        "sql",
        "destination_table",
        "preoperator",
        "insert_args",
        "page_size",
        "paginated_sql_statement_clause",
    )
    template_ext: Sequence[str] = (
        ".sql",
        ".hql",
    )
    template_fields_renderers = {"preoperator": "sql"}
    ui_color = "#b0f07c"

    def __init__(
        self,
        *,
        sql: str | list[str],
        destination_table: str,
        source_conn_id: str,
        source_hook_params: dict | None = None,
        destination_conn_id: str,
        destination_hook_params: dict | None = None,
        rows_processor: Callable[..., list[Any]] | None = None,
        # rows_processor is called as rows_processor(rows, **context);
        # context keys vary, so Callable[..., list[Any]] is intentional.
        preoperator: str | list[str] | None = None,
        insert_args: dict | None = None,
        page_size: int | None = None,
        paginated_sql_statement_clause: str | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.sql = sql
        self.destination_table = destination_table
        self.source_conn_id = source_conn_id
        self.source_hook_params = source_hook_params
        self.destination_conn_id = destination_conn_id
        self.destination_hook_params = destination_hook_params
        self._rows_processor = rows_processor
        self.preoperator = preoperator
        self.insert_args = insert_args or {}
        self.page_size = page_size
        self.paginated_sql_statement_clause = paginated_sql_statement_clause or "{} LIMIT {} OFFSET {}"
        self.deferrable = deferrable

    @classmethod
    def get_hook(cls, conn_id: str, hook_params: dict | None = None) -> DbApiHook:
        """
        Return DbApiHook for this connection id.

        :param conn_id: connection id
        :param hook_params: hook parameters
        :return: DbApiHook for this connection
        """
        log.debug(">>> Entering get_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        connection = BaseHook.get_connection(conn_id)
        log.debug("get_hook(cls=%s,conn_id=%s,hook_params=%s): connection → %s", cls, conn_id, hook_params, connection)
        log.debug("get_hook(conn_id=%s,hook_params=%s): connection → %s", conn_id, hook_params, connection)
        hook = connection.get_hook(hook_params=hook_params)
        log.debug("get_hook(cls=%s,conn_id=%s,hook_params=%s): hook → %s", cls, conn_id, hook_params, hook)
        log.debug("get_hook(conn_id=%s,hook_params=%s): hook → %s", conn_id, hook_params, hook)
        if not isinstance(hook, DbApiHook):
            raise RuntimeError(f"Hook for connection {conn_id!r} must be of type {DbApiHook.__name__}")
        log.debug("<<< Exiting get_hook(conn_id=%s,hook_params=%s)", conn_id, hook_params)
        return hook

    @cached_property
    def source_hook(self) -> DbApiHook:
        log.debug(">>> Entering source_hook()")
        log.debug("<<< Exiting source_hook()")
        return self.get_hook(conn_id=self.source_conn_id, hook_params=self.source_hook_params)

    @cached_property
    def destination_hook(self) -> DbApiHook:
        log.debug(">>> Entering destination_hook()")
        log.debug("<<< Exiting destination_hook()")
        return self.get_hook(conn_id=self.destination_conn_id, hook_params=self.destination_hook_params)

    def get_paginated_sql(self, offset: int) -> str:
        """Format the paginated SQL statement using the current format."""
        log.debug(">>> Entering get_paginated_sql(offset=%s)", offset)
        log.debug("<<< Exiting get_paginated_sql(offset=%s)", offset)
        return self.paginated_sql_statement_clause.format(self.sql, self.page_size, offset)

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        super().render_template_fields(context=context, jinja_env=jinja_env)

        # Make sure string are converted to integers
        if isinstance(self.page_size, str):
            self.page_size = int(self.page_size)
        commit_every = self.insert_args.get("commit_every")
        if isinstance(commit_every, str):
            self.insert_args["commit_every"] = int(commit_every)

    def _insert_rows(self, rows: list[Any], context: Context):
        log.debug(">>> Entering _insert_rows(rows=%s,context=%s)", rows, context)
        if self._rows_processor:
            rows = self._rows_processor(rows, **context)
            log.debug("_insert_rows(rows=%s,context=%s): rows → %s", rows, context, rows)

        self.destination_hook.insert_rows(table=self.destination_table, rows=rows, **self.insert_args)
        log.debug("<<< Exiting _insert_rows(rows=%s,context=%s)", rows, context)

    def execute(self, context: Context):
        log.debug(">>> Entering execute(context=%s)", context)
        if self.preoperator:
            self.log.info("Running preoperator")
            self.log.info(self.preoperator)
            log.debug("execute(self=%s,context=%s): method_name → %s", self, context, method_name)
            log.debug("execute(self=%s,context=%s): sql → %s", self, context, sql)
            log.debug("execute(self=%s,context=%s): hook_params → %s", self, context, hook_params)
            log.debug("execute(self=%s,context=%s): conn_id → %s", self, context, conn_id)
            log.debug("execute(self=%s,context=%s): trigger → %s", self, context, trigger)
            self.destination_hook.run(self.preoperator)

        if self.page_size and isinstance(self.sql, str):
            if self.deferrable:
                self.defer(
                    trigger=SQLExecuteQueryTrigger(
                        conn_id=self.source_conn_id,
                        hook_params=self.source_hook_params,
                        sql=self.get_paginated_sql(0),
                    ),
                    method_name=self.execute_complete.__name__,
                )
            else:
                offset = 0
                log.debug("execute(self=%s,context=%s): offset → %s", self, context, offset)
                while True:
                    paginated_sql = self.get_paginated_sql(offset)
                    log.debug("execute(self=%s,context=%s): paginated_sql → %s", self, context, paginated_sql)
                    self.log.info("Executing: \n %s", paginated_sql)
                    if rows := self.source_hook.get_records(paginated_sql):
                        self._insert_rows(rows=rows, context=context)
                        if len(rows) < self.page_size:
                            break
                        offset += self.page_size
                        self.log.info("Offset increased to %d", offset)
                    else:
                        self.log.info(
                            "No more rows to fetch into %s; ending transfer.",
                            self.destination_table,
                        )
                        break
        else:
            if isinstance(self.sql, str):
                self.sql = [self.sql]
                log.debug("execute(self=%s,context=%s): self.sql → %s", self, context, self.sql)

            self.log.info("Extracting data from %s", self.source_conn_id)
            for sql in self.sql:
                self.log.info("Executing: \n %s", sql)

                rows = self.source_hook.get_records(sql)
                log.debug("execute(self=%s,context=%s): rows → %s", self, context, rows)
                self._insert_rows(rows=rows, context=context)
                log.debug("<<< Exiting execute(context=%s)", context)

    def execute_complete(
        self,
        context: Context,
        event: dict[Any, Any] | None = None,
    ) -> Any:
        if event:
            if event.get("status") == "failure":
                raise AirflowException(event.get("message"))

            rows = event.get("results")

            if rows:
                map_index = context["ti"].map_index
                offset = (
                    context["ti"].xcom_pull(
                        key="offset",
                        task_ids=self.task_id,
                        dag_id=self.dag_id,
                        map_indexes=map_index,
                        default=0,
                    )
                    + self.page_size
                )

                self.log.info("Offset increased to %d", offset)
                context["ti"].xcom_push(key="offset", value=offset)

                self._insert_rows(rows=rows, context=context)

                self.defer(
                    trigger=SQLExecuteQueryTrigger(
                        conn_id=self.source_conn_id,
                        hook_params=self.source_hook_params,
                        sql=self.get_paginated_sql(offset),
                    ),
                    method_name=self.execute_complete.__name__,
                )
            else:
                self.log.info(
                    "No more rows to fetch into %s; ending transfer.",
                    self.destination_table,
                )
