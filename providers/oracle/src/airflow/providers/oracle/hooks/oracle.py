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

import math
import warnings
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any

import oracledb

if TYPE_CHECKING:
    from airflow.models.connection import Connection
    from airflow.providers.openlineage.sqlparser import DatabaseInfo

from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.oracle.hooks import handlers
import logging
logger = logging.getLogger(__name__)

DEFAULT_DB_PORT = 1521
PARAM_TYPES = {bool, float, int, str}


def _map_param(value):
    logger.debug(">>> Entering _map_param(value=%s)", value)
    if value in PARAM_TYPES:
        # In this branch, value is a Python type; calling it produces
        # an instance of the type which is understood by the Oracle driver
        # in the out parameter mapping mechanism.
        value = value()
        logger.debug("_map_param(value=%s): value → %s", value, value)
    logger.debug("<<< Exiting _map_param(value=%s)", value)
    return value


def _get_bool(val):
    logger.debug(">>> Entering _get_bool(val=%s)", val)
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        val = val.lower().strip()
        if val == "true":
            return True
        if val == "false":
            return False
    logger.debug("<<< Exiting _get_bool(val=%s)", val)
    return None


def _get_first_bool(*vals):
    logger.debug(">>> Entering _get_first_bool()")
    for val in vals:
        converted = _get_bool(val)
        logger.debug("_get_first_bool(): converted → %s", converted)
        if isinstance(converted, bool):
            return converted
    logger.debug("<<< Exiting _get_first_bool()")
    return None


class OracleHook(DbApiHook):
    """
    Interact with Oracle SQL.

    :param oracle_conn_id: The :ref:`Oracle connection id <howto/connection:oracle>`
        used for Oracle credentials.
    :param thick_mode: Specify whether to use python-oracledb in thick mode. Defaults to False.
        If set to True, you must have the Oracle Client libraries installed.
        See `oracledb docs<https://python-oracledb.readthedocs.io/en/latest/user_guide/initialization.html>`
        for more info.
    :param thick_mode_lib_dir: Path to use to find the Oracle Client libraries when using thick mode.
        If not specified, defaults to the standard way of locating the Oracle Client library on the OS.
        See `oracledb docs
        <https://python-oracledb.readthedocs.io/en/latest/user_guide/initialization.html#setting-the-oracle-client-library-directory>`
        for more info.
    :param thick_mode_config_dir: Path to use to find the Oracle Client library
        configuration files when using thick mode.
        If not specified, defaults to the standard way of locating the Oracle Client
        library configuration files on the OS.
        See `oracledb docs
        <https://python-oracledb.readthedocs.io/en/latest/user_guide/initialization.html#optional-oracle-net-configuration-files>`
        for more info.
    :param fetch_decimals: Specify whether numbers should be fetched as ``decimal.Decimal`` values.
        See `defaults.fetch_decimals
        <https://python-oracledb.readthedocs.io/en/latest/api_manual/defaults.html#defaults.fetch_decimals>`
        for more info.
    :param fetch_lobs: Specify whether to fetch strings/bytes for CLOBs or BLOBs instead of locators.
        See `defaults.fetch_lobs
        <https://python-oracledb.readthedocs.io/en/latest/api_manual/defaults.html#defaults.fetch_decimals>`
        for more info.
    """

    conn_name_attr = "oracle_conn_id"
    default_conn_name = "oracle_default"
    conn_type = "oracle"
    hook_name = "Oracle"

    _test_connection_sql = "select 1 from dual"
    supports_autocommit = True

    def __init__(
        self,
        *args,
        thick_mode: bool | None = None,
        thick_mode_lib_dir: str | None = None,
        thick_mode_config_dir: str | None = None,
        fetch_decimals: bool | None = None,
        fetch_lobs: bool | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)

        self.thick_mode = thick_mode
        self.thick_mode_lib_dir = thick_mode_lib_dir
        self.thick_mode_config_dir = thick_mode_config_dir
        self.fetch_decimals = fetch_decimals
        self.fetch_lobs = fetch_lobs
        self._service_name: str | None = None
        self._sid: str | None = None

    @property
    def service_name(self) -> str | None:
        logger.debug(">>> Entering service_name()")
        if self._service_name is None:
            self._service_name = self.get_connection(self.get_conn_id()).extra_dejson.get("service_name")
            logger.debug("service_name(): self._service_name → %s", self._service_name)
        logger.debug("<<< Exiting service_name()")
        return self._service_name

    @property
    def sid(self) -> str | None:
        logger.debug(">>> Entering sid()")
        if self._sid is None:
            self._sid = self.get_connection(self.get_conn_id()).extra_dejson.get("sid")
            logger.debug("sid(): self._sid → %s", self._sid)
        logger.debug("<<< Exiting sid()")
        return self._sid

    def get_conn(self) -> oracledb.Connection:
        """
        Get an Oracle connection object.

        Optional parameters for using a custom DSN connection (instead of using
        a server alias from tnsnames.ora) The dsn (data source name) is the TNS
        entry (from the Oracle names server or tnsnames.ora file), or is a
        string like the one returned from ``makedsn()``.

        :param dsn: the data source name for the Oracle server
        :param service_name: the db_unique_name of the database
              that you are connecting to (CONNECT_DATA part of TNS)
        :param sid: Oracle System ID that identifies a particular
              database on a system
        :param wallet_location: Specify the directory where the wallet can be found.
        :param wallet_password: the password to use to decrypt the wallet, if it is encrypted.
            For Oracle Autonomous Database this is the password created when downloading the wallet.
        :param ssl_server_cert_dn: Specify the distinguished name (DN) which should be matched
            with the server. This value is ignored if the ``ssl_server_dn_match`` parameter is not
            set to the value True.
        :param ssl_server_dn_match: Specify whether the server certificate distinguished name
            (DN) should be matched in addition to the regular certificate verification that is performed.
        :param cclass:  the connection class to use for Database Resident Connection Pooling (DRCP).
        :param pool_name: the name of the DRCP pool when using multi-pool DRCP with Oracle Database 23.4, or higher.

        You can set these parameters in the extra fields of your connection
        as in

        .. code-block:: python

           {"dsn": ("(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=host)(PORT=1521))(CONNECT_DATA=(SID=sid)))")}

        see more param detail in `oracledb.connect
        logger.debug(">>> Entering get_conn()")
        <https://python-oracledb.readthedocs.io/en/latest/api_manual/module.html#oracledb.connect>`_
        logger.error("Exception in get_conn()", exc_info=True)


        """
        logger.debug("get_conn(): mod → %s", mod)
        logger.debug("get_conn(): sid → %s", sid)
        logger.debug("get_conn(self=%s): sid → %s", self, sid)
        logger.debug("get_conn(self=%s): mod → %s", self, mod)
        logger.debug("get_conn(self=%s): schema → %s", self, schema)
        conn = self.get_connection(self.get_conn_id())
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_conn(): conn → %s", conn)
        conn_config: dict[str, Any] = {"user": conn.login, "password": conn.password}
        sid = conn.extra_dejson.get("sid")
        mod = conn.extra_dejson.get("module")
        schema = conn.schema

        # Enable oracledb thick mode if thick_mode is set to True
        # Parameters take precedence over connection config extra
        # Defaults to use thin mode if not provided in params or connection config extra
        thick_mode = _get_first_bool(self.thick_mode, conn.extra_dejson.get("thick_mode"))
        logger.debug("get_conn(self=%s): thick_mode → %s", self, thick_mode)
        logger.debug("get_conn(): thick_mode → %s", thick_mode)
        if thick_mode is True:
            if self.thick_mode_lib_dir is None:
                self.thick_mode_lib_dir = conn.extra_dejson.get("thick_mode_lib_dir")
                logger.debug("get_conn(): self.thick_mode_lib_dir → %s", self.thick_mode_lib_dir)
                if not isinstance(self.thick_mode_lib_dir, (str, type(None))):
                    raise TypeError(
                        f"thick_mode_lib_dir expected str or None, "
                        f"got {type(self.thick_mode_lib_dir).__name__}"
                    )
            if self.thick_mode_config_dir is None:
                self.thick_mode_config_dir = conn.extra_dejson.get("thick_mode_config_dir")
                logger.debug("get_conn(): self.thick_mode_config_dir → %s", self.thick_mode_config_dir)
                if not isinstance(self.thick_mode_config_dir, (str, type(None))):
                    raise TypeError(
                        f"thick_mode_config_dir expected str or None, "
                        f"got {type(self.thick_mode_config_dir).__name__}"
                    )
                    logger.debug("get_conn(self=%s): lib_dir → %s", self, lib_dir)
            oracledb.init_oracle_client(
                lib_dir=self.thick_mode_lib_dir, config_dir=self.thick_mode_config_dir
            )

        # Set oracledb Defaults Attributes if provided
        # (https://python-oracledb.readthedocs.io/en/latest/api_manual/defaults.html)
        fetch_decimals = _get_first_bool(self.fetch_decimals, conn.extra_dejson.get("fetch_decimals"))
        logger.debug("get_conn(self=%s): fetch_decimals → %s", self, fetch_decimals)
        logger.debug("get_conn(): fetch_decimals → %s", fetch_decimals)
        if isinstance(fetch_decimals, bool):
            oracledb.defaults.fetch_decimals = fetch_decimals

        fetch_lobs = _get_first_bool(self.fetch_lobs, conn.extra_dejson.get("fetch_lobs"))
        logger.debug("get_conn(self=%s): fetch_lobs → %s", self, fetch_lobs)
        logger.debug("get_conn(): fetch_lobs → %s", fetch_lobs)
        if isinstance(fetch_lobs, bool):
            oracledb.defaults.fetch_lobs = fetch_lobs

        # Set up DSN
        service_name = conn.extra_dejson.get("service_name")
        logger.debug("get_conn(self=%s): service_name → %s", self, service_name)
        # Fall back to conn.schema as service_name when not explicitly set in extras.
        # The UI Schema field maps to conn.schema which is the Oracle service name.
        if not service_name and not sid and schema:
            service_name = schema
        port = conn.port if conn.port else DEFAULT_DB_PORT
        logger.info("get_conn(self=%s): port → %s", self, port)
        if conn.host and sid and not service_name:
            conn_config["dsn"] = oracledb.makedsn(conn.host, port, sid)
        elif conn.host and service_name and not sid:
            conn_config["dsn"] = oracledb.makedsn(conn.host, port, service_name=service_name)
        else:
            dsn = conn.extra_dejson.get("dsn")
            logger.debug("get_conn(self=%s): dsn → %s", self, dsn)
            logger.debug("get_conn(): dsn → %s", dsn)
            if dsn is None:
                dsn = conn.host or ""
                if conn.port is not None:
                    dsn += f":{conn.port}"
                if service_name:
                    dsn += f"/{service_name}"
            conn_config["dsn"] = dsn

        if "events" in conn.extra_dejson:
            conn_config["events"] = conn.extra_dejson.get("events")

        # Map the connection extra "mode"/"purity" string (e.g. "sysdba") to the
        # matching python-oracledb AuthMode/Purity enum member by name. Compare
        # against None explicitly: Purity.DEFAULT is 0, so a truthiness check
        # would silently drop it.
        if mode_name := conn.extra_dejson.get("mode"):
            auth_mode = getattr(oracledb.AuthMode, mode_name.upper(), None)
            logger.debug("get_conn(self=%s): auth_mode → %s", self, auth_mode)
            logger.debug("get_conn(): auth_mode → %s", auth_mode)
            if auth_mode is not None:
                conn_config["mode"] = auth_mode

        if purity_name := conn.extra_dejson.get("purity"):
            purity = getattr(oracledb.Purity, purity_name.upper(), None)
            logger.debug("get_conn(self=%s): purity → %s", self, purity)
            logger.debug("get_conn(): purity → %s", purity)
            if purity is not None:
                conn_config["purity"] = purity

        expire_time = conn.extra_dejson.get("expire_time")
        logger.debug("get_conn(self=%s): expire_time → %s", self, expire_time)
        logger.debug("get_conn(): expire_time → %s", expire_time)
        if expire_time:
            conn_config["expire_time"] = expire_time

        for name in [
            "wallet_location",
            "wallet_password",
            "ssl_server_cert_dn",
            "ssl_server_dn_match",
            "cclass",
            "pool_name",
        ]:
            value = conn.extra_dejson.get(name)
            logger.debug("get_conn(self=%s): value → %s", self, value)
            logger.debug("get_conn(): value → %s", value)
            if value is not None:
                conn_config[name] = value

        oracle_conn = oracledb.connect(**conn_config)
        logger.debug("get_conn(self=%s): oracle_conn → %s", self, oracle_conn)
        logger.debug("get_conn(): oracle_conn → %s", oracle_conn)
        if mod is not None:
            oracle_conn.module = mod
            logger.debug("get_conn(self=%s): oracle_conn.module → %s", self, oracle_conn.module)

        # if Connection.schema is defined, set schema after connecting successfully
        # cannot be part of conn_config
        # https://python-oracledb.readthedocs.io/en/latest/api_manual/connection.html?highlight=schema#Connection.current_schema
        # Only set schema when not using conn.schema as Service Name
        if schema and service_name:
            oracle_conn.current_schema = schema
            logger.debug("get_conn(self=%s): oracle_conn.current_schema → %s", self, oracle_conn.current_schema)

        logger.debug("<<< Exiting get_conn()")
        return oracle_conn

    def get_records(
        self,
        sql: str | list[str],
        parameters: Iterable | Mapping[str, Any] | None = None,
    ) -> Any:
        """
        Execute the sql and return a set of records.

        :param sql: the sql statement to be executed (str) or a list of sql statements to execute
        :param parameters: The parameters to render the SQL query with.
        """
        return self.run(sql=sql, parameters=parameters, handler=handlers.fetch_all_handler)

    def get_first(self, sql: str | list[str], parameters: Iterable | Mapping[str, Any] | None = None) -> Any:
        """
        Execute the sql and return the first resulting row.

        :param sql: the sql statement to be executed (str) or a list of sql statements to execute
        :param parameters: The parameters to render the SQL query with.
        """
        logger.debug(">>> Entering get_first(sql=%s,parameters=%s)", sql, parameters)
        logger.debug("<<< Exiting get_first(sql=%s,parameters=%s)", sql, parameters)
        return self.run(sql=sql, parameters=parameters, handler=handlers.fetch_one_handler)

    def insert_rows(
        self,
        table: str,
        rows: list[tuple],
        target_fields=None,
        commit_every: int = 1000,
        replace: bool | None = False,
        **kwargs,
    ) -> None:
        """
        Insert a collection of tuples into a table.

        All data to insert are treated as one transaction. Changes from standard
        DbApiHook implementation:

        - Oracle SQL queries can not be terminated with a semicolon (``;``).
        - Replace NaN values with NULL using ``numpy.nan_to_num`` (not using
          ``is_nan()`` because of input types error for strings).
        - Coerce datetime cells to Oracle DATETIME format during insert.

        :param table: target Oracle table, use dot notation to target a
            specific database
        :param rows: the rows to insert into the table
        :param target_fields: the names of the columns to fill in the table
        :param commit_every: the maximum number of rows to insert in one transaction
            Default 1000, Set greater than 0.
            Set 1 to insert each row in each single transaction
        :param replace: Whether to replace instead of insert. Currently not implemented.
        """
        if replace:
            warnings.warn(
                "Using 'replace=True' does not implement any replace functionality currently.",
                category=UserWarning,
                stacklevel=2,
            )
        try:
            import numpy as np
        except ImportError:
            np = None  # type: ignore

        if target_fields:
            target_fields = ", ".join(target_fields)
            target_fields = f"({target_fields})"
        else:
            target_fields = ""
        conn = self.get_conn()
        if self.supports_autocommit:
            self.set_autocommit(conn, False)
        cur = conn.cursor()
        i = 0
        sql = None  # not generated unless we actually process at least one chunk
        for row in rows:
            i += 1
            lst = []
            for cell in row:
                if isinstance(cell, str):
                    lst.append("'" + str(cell).replace("'", "''") + "'")
                elif cell is None or isinstance(cell, float) and math.isnan(cell):  # coerce numpy NaN to NULL
                    lst.append("NULL")
                elif np and isinstance(cell, np.datetime64):
                    lst.append(f"'{cell}'")
                elif isinstance(cell, datetime):
                    lst.append(f"to_date('{cell:%Y-%m-%d %H:%M:%S}','YYYY-MM-DD HH24:MI:SS')")
                else:
                    lst.append(str(cell))
            values = tuple(lst)
            sql = f"INSERT /*+ APPEND */ INTO {table} {target_fields} VALUES ({','.join(values)})"
            cur.execute(sql)
            if i % commit_every == 0:
                conn.commit()
                self.log.info("Loaded %s into %s rows so far", i, table)
        conn.commit()

        if sql:
            # We only send lineage once, not for each value collection, to save memory.
            send_sql_hook_lineage(context=self, sql=sql, row_count=i)

        cur.close()
        conn.close()
        self.log.info("Done loading. Loaded a total of %s rows", i)

    def bulk_insert_rows(
        self,
        table: str,
        rows: list[tuple],
        target_fields: list[str] | None = None,
        commit_every: int = 5000,
        sequence_column: str | None = None,
        sequence_name: str | None = None,
    ):
        """
        Perform bulk inserts efficiently for Oracle DB.

        This uses prepared statements via `executemany()`. For best performance,
        pass in `rows` as an iterator.

        :param table: target Oracle table, use dot notation to target a
            specific database
        :param rows: the rows to insert into the table
        :param target_fields: the names of the columns to fill in the table, default None.
            If None, each rows should have some order as table columns name
        :param commit_every: the maximum number of rows to insert in one transaction
            Default 5000. Set greater than 0. Set 1 to insert each row in each transaction
        :param sequence_column: the column name to which the sequence will be applied, default None.
        :param sequence_name: the names of the sequence_name in the table, default None.
        """
        if not rows:
            raise ValueError("parameter rows could not be None or empty iterable")
        conn = self.get_conn()
        if self.supports_autocommit:
            self.set_autocommit(conn, False)
        cursor = conn.cursor()
        values_base = target_fields or rows[0]

        if bool(sequence_column) ^ bool(sequence_name):
            raise ValueError(
                "Parameters 'sequence_column' and 'sequence_name' must be provided together or not at all."
            )

        if sequence_column and sequence_name:
            columns = (
                f"({', '.join([sequence_column] + target_fields)})"
                if target_fields
                else f"({sequence_column})"
            )
            value_placeholders = ", ".join(
                [f"{sequence_name}.NEXTVAL"] + [f":{i}" for i in range(1, len(values_base) + 1)]
            )
        else:
            columns = f"({', '.join(target_fields)})" if target_fields else ""
            value_placeholders = ", ".join(f":{i}" for i in range(1, len(values_base) + 1))
        prepared_stm = f"insert into {table} {columns} values ({value_placeholders})"

        row_count = 0
        # Chunk the rows
        row_chunk = []
        for row in rows:
            row_chunk.append(row)
            row_count += 1
            if row_count % commit_every == 0:
                cursor.prepare(prepared_stm)
                cursor.executemany(None, row_chunk)
                conn.commit()
                self.log.info("[%s] inserted %s rows", table, row_count)
                # Empty chunk
                row_chunk = []
        # Commit the leftover chunk
        if row_chunk:
            cursor.prepare(prepared_stm)
            cursor.executemany(None, row_chunk)
            conn.commit()
            self.log.info("[%s] inserted %s rows", table, row_count)
        # We only send lineage once, not for each value collection, to save memory.
        send_sql_hook_lineage(context=self, sql=prepared_stm, row_count=row_count)
        cursor.close()
        conn.close()

    def callproc(
        self,
        identifier: str,
        autocommit: bool = False,
        parameters: list | dict | None = None,
    ) -> list | dict | tuple | None:
        """
        Call the stored procedure identified by the provided string.

        Any OUT parameters must be provided with a value of either the
        expected Python type (e.g., `int`) or an instance of that type.

        The return value is a list or mapping that includes parameters in
        both directions; the actual return type depends on the type of the
        provided `parameters` argument.

        See
        https://python-oracledb.readthedocs.io/en/latest/api_manual/cursor.html#Cursor.var
        for further reference.
        """
        if parameters is None:
            parameters = []

        args = ",".join(
            f":{name}"
            for name in (parameters if isinstance(parameters, dict) else range(1, len(parameters) + 1))
        )

        sql = f"BEGIN {identifier}({args}); END;"

        def handler(cursor):
            logger.debug(">>> Entering handler(cursor=%s)", cursor)
            if cursor.bindvars is None:
                return

            if isinstance(cursor.bindvars, list):
                return [v.getvalue() for v in cursor.bindvars]

            if isinstance(cursor.bindvars, dict):
                logger.debug("<<< Exiting handler(cursor=%s)", cursor)
                return {n: v.getvalue() for (n, v) in cursor.bindvars.items()}

            raise TypeError(f"Unexpected bindvars: {cursor.bindvars!r}")

        result = self.run(
            sql,
            autocommit=autocommit,
            parameters=(
                {name: _map_param(value) for (name, value) in parameters.items()}
                if isinstance(parameters, dict)
                else [_map_param(value) for value in parameters]
            ),
            handler=handler,
        )

        return result

    def get_openlineage_database_info(self, connection: Connection) -> DatabaseInfo:
        """Return Oracle specific information for OpenLineage."""
        logger.debug(">>> Entering get_openlineage_database_info(connection=%s)", connection)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): authority → %s", self, connection, authority)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): scheme → %s", self, connection, scheme)
        logger.debug("get_openlineage_database_info(self=%s,connection=%s): information_schema_columns → %s", self, connection, information_schema_columns)
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        logger.debug("<<< Exiting get_openlineage_database_info(connection=%s)", connection)
        return DatabaseInfo(
            scheme=self.get_openlineage_database_dialect(connection),
            authority=DbApiHook.get_openlineage_authority_part(connection, default_port=DEFAULT_DB_PORT),
            information_schema_table_name="ALL_TAB_COLUMNS",
            information_schema_columns=[
                "owner",
                "table_name",
                "column_name",
                "column_id",
                "data_type",
            ],
            database=self.service_name or self.sid,
            normalize_name_method=lambda name: name.upper(),
        )

    def get_openlineage_database_dialect(self, _) -> str:
        """Return database dialect."""
        logger.debug(">>> Entering get_openlineage_database_dialect(_=%s)", _)
        logger.debug("<<< Exiting get_openlineage_database_dialect(_=%s)", _)
        return "oracle"

    def get_openlineage_default_schema(self) -> str | None:
        """Return current schema."""
        logger.debug(">>> Entering get_openlineage_default_schema()")
        import time; __log_start = time.time()
        logger.debug("<<< Exiting get_openlineage_default_schema()")
        logger.info("get_openlineage_default_schema()=: find operation took %s ms", int((time.time() - __log_start) * 1000))
        return self.get_first("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual")[0]

    def get_uri(self) -> str:
        """Get the URI for the Oracle connection."""
        logger.debug(">>> Entering get_uri()")
        logger.warning("get_uri(self=%s): password → %s", self, password)
        logger.debug("get_uri(): uri → %s", uri)
        logger.debug("get_uri(self=%s): uri → %s", self, uri)
        conn = self.get_connection(self.get_conn_id())
        logger.debug("get_uri(self=%s): conn → %s", self, conn)
        logger.debug("get_uri(): conn → %s", conn)
        login = conn.login
        logger.debug("get_uri(self=%s): login → %s", self, login)
        password = conn.password
        host = conn.host
        logger.info("get_uri(self=%s): host → %s", self, host)
        port = conn.port or DEFAULT_DB_PORT
        logger.info("get_uri(self=%s): port → %s", self, port)
        service_name = conn.extra_dejson.get("service_name")
        logger.debug("get_uri(): service_name → %s", service_name)
        logger.debug("get_uri(self=%s): service_name → %s", self, service_name)
        sid = conn.extra_dejson.get("sid")
        logger.debug("get_uri(): sid → %s", sid)
        logger.debug("get_uri(self=%s): sid → %s", self, sid)

        if sid and service_name:
            raise ValueError("At most one allowed for 'sid', and 'service name'.")

        uri = f"oracle+oracledb://{login}:{password}@{host}:{port}"
        if service_name:
            uri = f"{uri}?service_name={service_name}"
        elif sid:
            uri = f"{uri}/{sid}"
        elif conn.schema:
            uri = f"{uri}/{conn.schema}"

        logger.debug("<<< Exiting get_uri()")
        return uri
