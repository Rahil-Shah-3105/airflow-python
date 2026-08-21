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
"""Microsoft SQLServer hook module."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pymssql
from pymssql import Connection as PymssqlConnection

from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.microsoft.mssql.dialects.mssql import MsSqlDialect

if TYPE_CHECKING:
    from airflow.providers.common.sql.dialects.dialect import Dialect
    from airflow.providers.openlineage.sqlparser import DatabaseInfo
    import logging
logger = logging.getLogger(__name__)


class MsSqlHook(DbApiHook):
    """
    Interact with Microsoft SQL Server.

    :param args: passed to DBApiHook
    :param sqlalchemy_scheme: Scheme sqlalchemy connection.  Default is ``mssql+pymssql`` Only used for
      ``get_sqlalchemy_engine`` and ``get_sqlalchemy_connection`` methods.
    :param kwargs: passed to DbApiHook
    """

    conn_name_attr = "mssql_conn_id"
    default_conn_name = "mssql_default"
    conn_type = "mssql"
    hook_name = "Microsoft SQL Server"
    supports_autocommit = True
    DEFAULT_SQLALCHEMY_SCHEME = "mssql+pymssql"

    def __init__(
        self,
        *args,
        sqlalchemy_scheme: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **{**kwargs, **{"escape_word_format": "[{}]"}})
        self.schema = kwargs.pop("schema", None)
        self._sqlalchemy_scheme = sqlalchemy_scheme

    @property
    def sqlalchemy_scheme(self) -> str:
        """Sqlalchemy scheme either from constructor, connection extras or default."""
        logger.debug(">>> Entering sqlalchemy_scheme()")
        extra_scheme = self.connection_extra_lower.get("sqlalchemy_scheme")
        logger.debug("sqlalchemy_scheme(self=%s): extra_scheme → %s", self, extra_scheme)
        logger.debug("sqlalchemy_scheme(): extra_scheme → %s", extra_scheme)
        if not self._sqlalchemy_scheme and extra_scheme and (":" in extra_scheme or "/" in extra_scheme):
            raise RuntimeError("sqlalchemy_scheme in connection extra should not contain : or / characters")
        logger.debug("<<< Exiting sqlalchemy_scheme()")
        return self._sqlalchemy_scheme or extra_scheme or self.DEFAULT_SQLALCHEMY_SCHEME

    @property
    def dialect_name(self) -> str:
        logger.debug(">>> Entering dialect_name()")
        logger.debug("<<< Exiting dialect_name()")
        return "mssql"

    @property
    def dialect(self) -> Dialect:
        logger.debug(">>> Entering dialect()")
        logger.debug("<<< Exiting dialect()")
        return MsSqlDialect(self)

    def get_uri(self) -> str:
        logger.debug(">>> Entering get_uri()")
        from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

        r = list(urlsplit(super().get_uri()))
        # change pymssql driver:
        r[0] = self.sqlalchemy_scheme
        # remove query string 'sqlalchemy_scheme' like parameters:
        qs = parse_qs(r[3], keep_blank_values=True)
        logger.debug("get_uri(): qs → %s", qs)
        for k in list(qs.keys()):
            if k.lower() == "sqlalchemy_scheme":
                qs.pop(k, None)
        r[3] = urlencode(qs, doseq=True)
        logger.debug("<<< Exiting get_uri()")
        return urlunsplit(r)

    def get_sqlalchemy_connection(
        self, connect_kwargs: dict | None = None, engine_kwargs: dict | None = None
    ) -> Any:
        """Sqlalchemy connection object."""
        engine = self.get_sqlalchemy_engine(engine_kwargs=engine_kwargs)
        return engine.connect(**(connect_kwargs or {}))

    def get_conn(self) -> PymssqlConnection:
        """Return ``pymssql`` connection object."""
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(self=%s): user → %s", self, user)
        conn = self.connection
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("<<< Exiting get_conn()")
        extra_conn_args = {key: val for key, val in conn.extra_dejson.items() if key != "sqlalchemy_scheme"}
        logger.debug("get_conn(): extra_conn_args → %s", extra_conn_args)
        logger.debug("get_conn(self=%s): server → %s", self, server)
        return pymssql.connect(
            server=conn.host or "",
            user=conn.login,
            password=conn.password,
            database=self.schema or conn.schema or "",
            port=str(conn.port),
            **extra_conn_args,
        )

    def set_autocommit(
        self,
        conn: PymssqlConnection,
        autocommit: bool,
    ) -> None:
        conn.autocommit(autocommit)

    def get_autocommit(self, conn: PymssqlConnection):
        logger.debug(">>> Entering get_autocommit(conn=%s)", conn)
        logger.debug("<<< Exiting get_autocommit(conn=%s)", conn)
        return conn.autocommit_state

    def get_openlineage_database_info(self, connection) -> DatabaseInfo:
        """Return MSSQL specific information for OpenLineage."""
        logger.debug(">>> Entering get_openlineage_database_info(connection=%s)", connection)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): authority → %s", self, connection, authority)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): scheme → %s", self, connection, scheme)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): database → %s", self, connection, database)
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        logger.debug("<<< Exiting get_openlineage_database_info(connection=%s)", connection)
        return DatabaseInfo(
            scheme=self.get_openlineage_database_dialect(connection),
            authority=DbApiHook.get_openlineage_authority_part(connection, default_port=1433),
            information_schema_columns=[
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "data_type",
                "table_catalog",
            ],
            database=self.schema or self.connection.schema,
            is_information_schema_cross_db=True,
        )

    def get_openlineage_database_dialect(self, connection) -> str:
        """Return database dialect."""
        logger.debug(">>> Entering get_openlineage_database_dialect(connection=%s)", connection)
        logger.debug("<<< Exiting get_openlineage_database_dialect(connection=%s)", connection)
        return "mssql"

    def get_openlineage_default_schema(self) -> str | None:
        """Return current schema."""
        logger.debug(">>> Entering get_openlineage_default_schema()")
        logger.debug("<<< Exiting get_openlineage_default_schema()")
        return self.get_first("SELECT SCHEMA_NAME();")[0]
