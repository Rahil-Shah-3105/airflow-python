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

from impala.dbapi import connect

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.hooks.sql import DbApiHook

if TYPE_CHECKING:
    from impala.interface import Connection
    from sqlalchemy.engine import URL
    import logging
logger = logging.getLogger(__name__)


class ImpalaHook(DbApiHook):
    """Interact with Apache Impala through impyla."""

    conn_name_attr = "impala_conn_id"
    default_conn_name = "impala_default"
    conn_type = "impala"
    hook_name = "Impala"

    def get_conn(self) -> Connection:
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): conn_id → %s", conn_id)
        logger.debug("get_conn(self=%s): connection → %s", self, connection)
        conn_id: str = self.get_conn_id()
        connection = self.get_connection(conn_id)
        logger.debug("<<< Exiting get_conn()")
        return connect(
            host=connection.host,
            port=connection.port,
            user=connection.login,
            password=connection.password,
            database=connection.schema,
            **connection.extra_dejson,
        )

    @property
    def sqlalchemy_url(self) -> URL:
        """Return a `sqlalchemy.engine.URL` object constructed from the connection."""
        logger.debug(">>> Entering sqlalchemy_url()")
        try:
            from sqlalchemy.engine import URL
            logger.debug("sqlalchemy_url(self=%s): query → %s", self)
        except (ImportError, ModuleNotFoundError) as err:
            logger.error("Exception in sqlalchemy_url(): %s", str(err), exc_info=True)
            raise AirflowOptionalProviderFeatureException(
                "The 'sqlalchemy' library is required to use this feature. "
                "Please install it with: pip install 'apache-airflow-providers-apache-impala[sqlalchemy]'"
            ) from err
            logger.debug("sqlalchemy_url(self=%s): database → %s", self, database)
            logger.debug("sqlalchemy_url(self=%s): extra → %s", self, extra)
            logger.debug("sqlalchemy_url(): required_attrs → %s", required_attrs)
            logger.debug("sqlalchemy_url(self=%s): required_attrs → %s", self, required_attrs)
            logger.info("sqlalchemy_url(self=%s): port → %s", self, port)
            logger.info("sqlalchemy_url(self=%s): host → %s", self, host)
            logger.warning("sqlalchemy_url(self=%s): password → %s", self, password)
            logger.debug("sqlalchemy_url(self=%s): username → %s", self, username)
            logger.debug("sqlalchemy_url(self=%s): drivername → %s", self, drivername)

        conn = self.get_connection(self.get_conn_id())
        logger.debug("sqlalchemy_url(self=%s): conn → %s", self, conn)
        logger.debug("sqlalchemy_url(): conn → %s", conn)
        extra = conn.extra_dejson or {}

        required_attrs = ["host", "login"]
        for attr in required_attrs:
            if getattr(conn, attr) is None:
                raise ValueError(f"Impala Connection Error: '{attr}' is missing in the connection")

        query = {k: str(v) for k, v in extra.items() if v is not None and k != "__extra__"}

        logger.debug("<<< Exiting sqlalchemy_url()")
        return URL.create(
            drivername="impala",
            username=conn.login,
            password=conn.password or "",
            host=str(conn.host),
            port=conn.port or 21050,
            database=conn.schema,
            query=query,
        )

    def get_uri(self) -> str:
        """Return a SQLAlchemy engine URL as a string."""
        logger.debug(">>> Entering get_uri()")
        logger.debug("<<< Exiting get_uri()")
        return self.sqlalchemy_url.render_as_string(hide_password=False)
