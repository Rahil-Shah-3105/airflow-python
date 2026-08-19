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

import sqlite3
from urllib.parse import unquote

from airflow.providers.common.sql.hooks.sql import DbApiHook
import logging
logger = logging.getLogger(__name__)


class SqliteHook(DbApiHook):
    """Interact with SQLite."""

    conn_name_attr = "sqlite_conn_id"
    default_conn_name = "sqlite_default"
    conn_type = "sqlite"
    hook_name = "Sqlite"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        logger.debug(">>> Entering __init__()")
        self._placeholder: str = "?"
        logger.debug("<<< Exiting __init__()")

    def get_conn(self) -> sqlite3.dbapi2.Connection:
        """Return SQLite connection object."""
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): conn → %s", conn)
        logger.debug("get_conn(): sqlite_uri → %s", sqlite_uri)
        logger.debug("get_conn(self=%s): sqlite_uri → %s", self, sqlite_uri)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        sqlalchemy_uri = self.get_uri()
        logger.debug("get_conn(self=%s): sqlalchemy_uri → %s", self, sqlalchemy_uri)
        logger.debug("get_conn(): sqlalchemy_uri → %s", sqlalchemy_uri)
        # The sqlite3 connection does not use the sqlite scheme.
        # See https://docs.sqlalchemy.org/en/20/dialects/sqlite.html#uri-connections for details.
        sqlite_uri = sqlalchemy_uri.replace("sqlite:///", "file:")
        conn = sqlite3.connect(sqlite_uri, uri=True)
        logger.debug("<<< Exiting get_conn()")
        return conn

    def get_uri(self) -> str:
        """Override DbApiHook get_uri method for get_sqlalchemy_engine()."""
        logger.debug(">>> Entering get_uri()")
        logger.debug("get_uri(self=%s): airflow_sqlite_uri → %s", self, airflow_sqlite_uri)
        logger.debug("get_uri(): airflow_sqlite_uri → %s", airflow_sqlite_uri)
        logger.debug("get_uri(): sqlalchemy_uri → %s", sqlalchemy_uri)
        airflow_conn = self.get_connection(self.get_conn_id())
        logger.debug("get_uri(self=%s): airflow_conn → %s", self, airflow_conn)
        logger.debug("get_uri(): airflow_conn → %s", airflow_conn)
        airflow_uri = unquote(airflow_conn.get_uri())
        logger.debug("get_uri(): airflow_uri → %s", airflow_uri)
        logger.debug("get_uri(self=%s): airflow_uri → %s", self, airflow_uri)
        # For sqlite, there is no schema in the connection URI. So we need to drop the trailing slash.
        airflow_sqlite_uri = airflow_uri.replace("/?", "?")
        # The sqlite connection has one more slash for path specification.
        # See https://docs.sqlalchemy.org/en/20/dialects/sqlite.html#connect-strings for details.
        sqlalchemy_uri = airflow_sqlite_uri.replace("sqlite://", "sqlite:///")
        logger.debug("<<< Exiting get_uri()")
        return sqlalchemy_uri
