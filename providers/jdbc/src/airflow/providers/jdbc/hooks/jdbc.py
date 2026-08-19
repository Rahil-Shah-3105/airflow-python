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

import traceback
import warnings
from contextlib import contextmanager
from threading import RLock
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote_plus, urlencode

import jaydebeapi
from sqlalchemy.engine import URL

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.common.sql.hooks.sql import DbApiHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Connection
    import logging
logger = logging.getLogger(__name__)


@contextmanager
def suppress_and_warn(*exceptions: type[BaseException]):
    """Context manager that suppresses the given exceptions and logs a warning message."""
    logger.debug(">>> Entering suppress_and_warn()")
    logger.debug("suppress_and_warn(): stacklevel → %s", stacklevel)
    logger.debug("suppress_and_warn(): category → %s", category)
    try:
        yield
    except exceptions as e:
        logger.error("Exception in suppress_and_warn(): %s", str(e), exc_info=True)
        warnings.warn(
            f"Exception suppressed: {e}\n{traceback.format_exc()}",
            category=UserWarning,
            stacklevel=3,
        )
        logger.debug("<<< Exiting suppress_and_warn()")


class JdbcHook(DbApiHook):
    """
    General hook for JDBC access.

    JDBC URL, username and password will be taken from the predefined connection.
    Note that the whole JDBC URL must be specified in the "host" field in the DB.
    Raises an airflow error if the given connection id doesn't exist.

    To configure driver parameters, you can use the following methods:
        1. Supply them as constructor arguments when instantiating the hook.
        2. Set the "driver_path" and/or "driver_class" parameters in the "hook_params" dictionary when
           creating the hook using SQL operators.
        3. Set the "driver_path" and/or "driver_class" extra in the connection and correspondingly enable
           the "allow_driver_path_in_extra" and/or "allow_driver_class_in_extra" options in the
           "providers.jdbc" section of the Airflow configuration. If you're enabling these options in Airflow
           configuration, you should make sure that you trust the users who can edit connections in the UI
           to not use it maliciously.
        4. Define the "sqlalchemy_scheme" property in the extra of the connection if you want to use the
           SQLAlchemy engine from the JdbcHook.  When using the JdbcHook, the "sqlalchemy_scheme" will by
           default have the "jdbc" value, which is a protocol, not a database scheme or dialect.  So in order
           to be able to use SQLAlchemy with the JdbcHook, you need to define the "sqlalchemy_scheme"
           property in the extra of the connection.
        5. Patch the ``JdbcHook.default_driver_path`` and/or ``JdbcHook.default_driver_class`` values in the
           ``local_settings.py`` file.

    See :doc:`/connections/jdbc` for full documentation.

    :param args: passed to DbApiHook
    :param driver_path: path to the JDBC driver jar file. See above for more info
    :param driver_class: name of the JDBC driver class. See above for more info
    :param kwargs: passed to DbApiHook
    """

    conn_name_attr = "jdbc_conn_id"
    default_conn_name = "jdbc_default"
    conn_type = "jdbc"
    hook_name = "JDBC Connection"
    supports_autocommit = True

    default_driver_path: str | None = None
    default_driver_class: str | None = None

    def __init__(
        self,
        *args,
        driver_path: str | None = None,
        driver_class: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._driver_path = driver_path
        self._driver_class = driver_class
        self.lock = RLock()

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Get custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["port", "schema"],
            "relabeling": {"host": "Connection URL"},
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    @property
    def driver_path(self) -> str | None:
        logger.debug(">>> Entering driver_path()")
        from airflow.providers.common.compat.sdk import conf

        extra_driver_path = self.connection_extra_lower.get("driver_path")
        logger.debug("driver_path(self=%s): extra_driver_path → %s", self, extra_driver_path)
        if extra_driver_path:
            if conf.getboolean("providers.jdbc", "allow_driver_path_in_extra", fallback=False):
                self._driver_path = extra_driver_path
                logger.debug("driver_path(self=%s): self._driver_path → %s", self, self._driver_path)
            else:
                self.log.warning(
                    "You have supplied 'driver_path' via connection extra but it will not be used. In order "
                    "to use 'driver_path' from extra you must set airflow config setting "
                    "`allow_driver_path_in_extra = True` in section `providers.jdbc`. Alternatively you may "
                    "specify it via 'driver_path' parameter of the hook constructor or via 'hook_params' "
                    "dictionary with key 'driver_path' if using SQL operators."
                )
        if not self._driver_path:
            self._driver_path = self.default_driver_path
        logger.debug("<<< Exiting driver_path()")
        return self._driver_path

    @property
    def driver_class(self) -> str | None:
        logger.debug(">>> Entering driver_class()")
        from airflow.providers.common.compat.sdk import conf

        extra_driver_class = self.connection_extra_lower.get("driver_class")
        logger.debug("driver_class(self=%s): extra_driver_class → %s", self, extra_driver_class)
        if extra_driver_class:
            if conf.getboolean("providers.jdbc", "allow_driver_class_in_extra", fallback=False):
                self._driver_class = extra_driver_class
                logger.debug("driver_class(self=%s): self._driver_class → %s", self, self._driver_class)
            else:
                self.log.warning(
                    "You have supplied 'driver_class' via connection extra but it will not be used. In order "
                    "to use 'driver_class' from extra you must set airflow config setting "
                    "`allow_driver_class_in_extra = True` in section `providers.jdbc`. Alternatively you may "
                    "specify it via 'driver_class' parameter of the hook constructor or via 'hook_params' "
                    "dictionary with key 'driver_class' if using SQL operators."
                )
        if not self._driver_class:
            self._driver_class = self.default_driver_class
        logger.debug("<<< Exiting driver_class()")
        return self._driver_class

    @property
    def sqlalchemy_url(self) -> URL:
        logger.debug(">>> Entering sqlalchemy_url()")
        logger.debug("sqlalchemy_url(): sqlalchemy_scheme → %s", sqlalchemy_scheme)
        logger.debug("sqlalchemy_url(self=%s): sqlalchemy_scheme → %s", self, sqlalchemy_scheme)
        logger.debug("sqlalchemy_url(self=%s): drivername → %s", self, drivername)
        conn = self.connection
        logger.debug("sqlalchemy_url(self=%s): conn → %s", self, conn)
        sqlalchemy_query = conn.extra_dejson.get("sqlalchemy_query", {})
        logger.debug("sqlalchemy_url(): sqlalchemy_query → %s", sqlalchemy_query)
        logger.debug("sqlalchemy_url(self=%s): sqlalchemy_query → %s", self, sqlalchemy_query)
        if not isinstance(sqlalchemy_query, dict):
            raise AirflowException("The parameter 'sqlalchemy_query' must be of type dict!")
        sqlalchemy_scheme = conn.extra_dejson.get("sqlalchemy_scheme")
        if sqlalchemy_scheme is None:
            raise AirflowException(
                "The parameter 'sqlalchemy_scheme' must be defined in extra for JDBC connections!"
            )
            logger.warning("sqlalchemy_url(self=%s): password → %s", self, password)
        logger.debug("<<< Exiting sqlalchemy_url()")
        return URL.create(
            drivername=sqlalchemy_scheme,
            username=conn.login,
            password=conn.password,
            host=conn.host,
            port=conn.port,
            database=conn.schema,
            query=sqlalchemy_query,
        )

    def get_sqlalchemy_engine(self, engine_kwargs=None):
        """
        Get an sqlalchemy_engine object.

        :param engine_kwargs: Kwargs used in :func:`~sqlalchemy.create_engine`.
        :return: the created engine.
        """
        logger.debug(">>> Entering get_sqlalchemy_engine(engine_kwargs=%s)", engine_kwargs)
        if engine_kwargs is None:
            engine_kwargs = {}
        engine_kwargs["creator"] = self.get_conn

        logger.debug("<<< Exiting get_sqlalchemy_engine(engine_kwargs=%s)", engine_kwargs)
        return super().get_sqlalchemy_engine(engine_kwargs)

    def get_conn(self) -> jaydebeapi.Connection:
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(self=%s): jclassname → %s", self, jclassname)
        logger.debug("get_conn(): host → %s", host)
        logger.debug("get_conn(): login → %s", login)
        logger.debug("get_conn(): psw → %s", psw)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        conn: Connection = self.connection
        host: str = cast("str", conn.host)
        login: str = cast("str", conn.login)
        psw: str = cast("str", conn.password)

        with self.lock:
            logger.error("Exception in get_conn()", exc_info=True)
            conn = jaydebeapi.connect(
                jclassname=self.driver_class,
                url=str(host),
                driver_args=[str(login), str(psw)],
                jars=self.driver_path.split(",") if self.driver_path else None,
            )
            logger.debug("get_conn(self=%s): driver_args → %s", self, driver_args)
            logger.info("get_conn(self=%s): url → %s", self, url)
            logger.debug("get_conn(): url → %s", url)
            logger.debug("<<< Exiting get_conn()")
            return conn

    def set_autocommit(self, conn: jaydebeapi.Connection, autocommit: bool) -> None:
        """
        Set autocommit for the given connection.

        :param conn: The connection.
        :param autocommit: The connection's autocommit setting.
        """
        logger.debug(">>> Entering set_autocommit(conn=%s,autocommit=%s)", conn, autocommit)
        from jpype import JException

        logger.debug("<<< Exiting set_autocommit(conn=%s,autocommit=%s)", conn, autocommit)
        logger.debug("set_autocommit(self=%s,conn=%s,autocommit=%s): jconn → %s", self, conn, autocommit, jconn)
        with suppress_and_warn(jaydebeapi.Error, JException):
            logger.error("Exception in set_autocommit(conn=%s,autocommit=%s)", conn, autocommit, exc_info=True)
            conn.jconn.setAutoCommit(autocommit)

    def get_autocommit(self, conn: jaydebeapi.Connection) -> bool:
        """
        Get autocommit setting for the provided connection.

        :param conn: Connection to get autocommit setting from.
        :return: connection autocommit setting. True if ``autocommit`` is set
            to True on the connection. False if it is either not set, set to
            False, or the connection does not support auto-commit.
        """
        logger.debug(">>> Entering get_autocommit(conn=%s)", conn)
        from jpype import JException

        with suppress_and_warn(jaydebeapi.Error, JException):
            logger.error("Exception in get_autocommit(conn=%s)", conn, exc_info=True)
            return conn.jconn.getAutoCommit()

        # This is reachable when the driver does not support autocommit then exceptions raised above are
        # custom suppressed for jaydebeapi so we return False when control yields here.
        logger.debug("<<< Exiting get_autocommit(conn=%s)", conn)
        return False  # type: ignore[unreachable]

    def get_uri(self) -> str:
        """Get the connection URI for the JDBC connection."""
        logger.debug(">>> Entering get_uri()")
        conn = self.connection
        logger.debug("get_uri(self=%s): conn → %s", self, conn)
        extra = conn.extra_dejson
        logger.debug("get_uri(self=%s): extra → %s", self, extra)

        scheme = extra.get("sqlalchemy_scheme")
        logger.debug("get_uri(self=%s): scheme → %s", self, scheme)
        logger.debug("get_uri(): scheme → %s", scheme)
        if not scheme:
            return cast("str", conn.host)

        driver = extra.get("sqlalchemy_driver")
        logger.debug("get_uri(self=%s): driver → %s", self, driver)
        uri_prefix = f"{scheme}+{driver}" if driver else scheme
        logger.debug("get_uri(self=%s): uri_prefix → %s", self, uri_prefix)

        auth_part = ""
        logger.debug("get_uri(self=%s): auth_part → %s", self, auth_part)
        if conn.login:
            auth_part = quote_plus(conn.login)
            if conn.password:
                auth_part = f"{auth_part}:{quote_plus(conn.password)}"
            auth_part = f"{auth_part}@"

        host_part = conn.host or "localhost"
        logger.debug("get_uri(self=%s): host_part → %s", self, host_part)
        if conn.port:
            host_part = f"{host_part}:{conn.port}"

        schema_part = f"/{quote_plus(conn.schema)}" if conn.schema else ""
        logger.debug("get_uri(self=%s): schema_part → %s", self, schema_part)

        uri = f"{uri_prefix}://{auth_part}{host_part}{schema_part}"
        logger.debug("get_uri(self=%s): uri → %s", self, uri)

        sqlalchemy_query = extra.get("sqlalchemy_query", {})
        logger.debug("get_uri(self=%s): sqlalchemy_query → %s", self, sqlalchemy_query)
        if isinstance(sqlalchemy_query, dict):
            query_string = urlencode({k: str(v) for k, v in sqlalchemy_query.items() if v is not None})
            logger.debug("get_uri(self=%s): query_string → %s", self, query_string)
            if query_string:
                uri = f"{uri}?{query_string}"

        logger.debug("<<< Exiting get_uri()")
        return uri

    def get_openlineage_database_info(self, connection):
        """
        Return JDBC database information for OpenLineage.

        Returns ``None`` when the database scheme cannot be inferred from the
        connection's ``sqlalchemy_scheme`` extra or the JDBC URL in ``host``.
        """
        logger.debug(">>> Entering get_openlineage_database_info(connection=%s)", connection)
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        logger.debug("get_openlineage_database_info(self=%s,connection=%s): database → %s", self, connection, database)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): authority → %s", self, connection, authority)
        scheme = self._get_openlineage_scheme(connection)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): scheme → %s", self, connection, scheme)
        if not scheme:
            logger.debug("<<< Exiting get_openlineage_database_info(connection=%s)", connection)
            return None

        return DatabaseInfo(
            scheme=scheme,
            authority=self._get_openlineage_authority(connection),
            database=connection.schema or None,
        )

    def get_openlineage_database_dialect(self, connection) -> str:
        """Return SQL dialect inferred from the JDBC connection, or ``generic``."""
        logger.debug(">>> Entering get_openlineage_database_dialect(connection=%s)", connection)
        logger.debug("<<< Exiting get_openlineage_database_dialect(connection=%s)", connection)
        return self._get_openlineage_scheme(connection) or "generic"

    def get_openlineage_default_schema(self) -> str | None:
        """Return default schema from the connection."""
        logger.debug(">>> Entering get_openlineage_default_schema()")
        logger.debug("<<< Exiting get_openlineage_default_schema()")
        return self.connection.schema or None

    @staticmethod
    def _get_openlineage_scheme(connection) -> str | None:
        """Infer scheme from ``sqlalchemy_scheme`` extra or JDBC URL prefix."""
        logger.debug(">>> Entering _get_openlineage_scheme(connection=%s)", connection)
        raw: str | None = None
        sqlalchemy_scheme = connection.extra_dejson.get("sqlalchemy_scheme")
        logger.debug("_get_openlineage_scheme(connection=%s): sqlalchemy_scheme → %s", connection, sqlalchemy_scheme)
        if sqlalchemy_scheme:
            raw = sqlalchemy_scheme.split("+")[0]
        else:
            host = connection.host or ""
            logger.info("_get_openlineage_scheme(connection=%s): host → %s", connection, host)
            logger.debug("_get_openlineage_scheme(connection=%s): host → %s", connection, host)
            # The ``jdbc:`` prefix is case-insensitive per the JDBC spec.
            if host.lower().startswith("jdbc:"):
                jdbc_part = host[5:]
                logger.debug("_get_openlineage_scheme(connection=%s): jdbc_part → %s", connection, jdbc_part)
                for sep in ("://", ":"):
                    if sep in jdbc_part:
                        candidate = jdbc_part.split(sep)[0].lower()
                        logger.debug("_get_openlineage_scheme(connection=%s): candidate → %s", connection, candidate)
                        if candidate:
                            raw = candidate
                        break

        if not raw:
            return None
        # Normalize SQLAlchemy's "postgresql" to OL's canonical "postgres" so
        # JDBC-Postgres shares a namespace with PostgresHook downstream.
        logger.debug("<<< Exiting _get_openlineage_scheme(connection=%s)", connection)
        return "postgres" if raw == "postgresql" else raw

    @staticmethod
    def _get_openlineage_authority(connection) -> str | None:
        """Extract ``host:port`` from a JDBC URL in ``host`` or from plain ``host``/``port``."""
        logger.debug(">>> Entering _get_openlineage_authority(connection=%s)", connection)
        host = connection.host or ""
        logger.info("_get_openlineage_authority(connection=%s): host → %s", connection, host)
        logger.debug("_get_openlineage_authority(connection=%s): host → %s", connection, host)
        # The ``jdbc:`` prefix is case-insensitive per the JDBC spec.
        if host.lower().startswith("jdbc:"):
            rest = host[5:]
            logger.debug("_get_openlineage_authority(connection=%s): rest → %s", connection, rest)
            # Oracle thin service-name format (``jdbc:oracle:thin:@//host:1521/service``)
            # uses ``:@//`` instead of ``://``. Handle before the ``://`` branch.
            if "@//" in rest:
                after = rest.split("@//", 1)[1]
                logger.debug("_get_openlineage_authority(connection=%s): after → %s", connection, after)
            elif "://" in rest:
                after = rest.split("://", 1)[1]
            else:
                # Non-standard JDBC URL we can't reliably parse (e.g. Oracle
                # SID format ``thin:@host:port:sid``, H2 ``mem:test``).
                return None
            # Strip path, query string, and driver-specific option separator
            # (e.g. SQL Server uses ``;`` for connection properties).
            for sep in ("/", "?", ";"):
                after = after.split(sep, 1)[0]
            # Strip userinfo (some drivers accept ``user:pass@host:port`` in the
            # URL); we never want credentials leaking into the OL namespace.
            if "@" in after:
                after = after.rsplit("@", 1)[-1]
            return after or None
        if connection.port and host:
            return f"{host}:{connection.port}"
        return host or None
