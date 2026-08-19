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

from functools import cached_property
from importlib.util import find_spec
from typing import TYPE_CHECKING

import redshift_connector
import tenacity
from redshift_connector import Connection as RedshiftConnection, InterfaceError, OperationalError

try:
    from sqlalchemy import create_engine
    from sqlalchemy.engine.url import URL, make_url
except ImportError:
    URL = create_engine = make_url = None  # type: ignore[assignment,misc]

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.hooks.sql import DbApiHook

if TYPE_CHECKING:
    from airflow.models.connection import Connection
    from airflow.providers.openlineage.sqlparser import DatabaseInfo
    import logging
log = logging.getLogger(__name__)


def _is_sqlalchemy_2() -> bool:
    """Whether the installed SQLAlchemy has the native psycopg (v3) dialect (added in 2.0)."""
    log.debug(">>> Entering _is_sqlalchemy_2()")
    from packaging.version import Version
    from sqlalchemy import __version__ as sqlalchemy_version

    log.debug("<<< Exiting _is_sqlalchemy_2()")
    return Version(sqlalchemy_version) >= Version("2.0.0")


def _resolve_postgres_drivername() -> str:
    """
    Pick a Postgres DB-API driver for the SQLAlchemy engine used by lineage/reflection.

    Redshift is wire-compatible with Postgres, but Airflow's own connection to Redshift
    uses ``redshift_connector`` directly (see ``get_conn``) — this only picks the driver
    for the separate SQLAlchemy engine used e.g. for OpenLineage extraction.
    """
    log.debug(">>> Entering _resolve_postgres_drivername()")
    # The psycopg (v3) package may be importable even where SQLAlchemy is pinned below 2.0
    # (e.g. compat tests against older released Airflow versions), which doesn't register
    # SQLAlchemy's native "postgresql+psycopg" dialect and would raise NoSuchModuleError.
    if find_spec("psycopg") is not None and _is_sqlalchemy_2():
        return "postgresql+psycopg"
    if find_spec("psycopg2") is not None:
        log.debug("<<< Exiting _resolve_postgres_drivername()")
        return "postgresql+psycopg2"
    raise AirflowOptionalProviderFeatureException(
        "A Postgres DB-API driver is required for the SQLAlchemy engine. Install one with: "
        "pip install 'apache-airflow-providers-amazon[sqlalchemy]' psycopg2-binary (or psycopg[binary])"
    )


class RedshiftSQLHook(DbApiHook):
    """
    Execute statements against Amazon Redshift.

    This hook requires the redshift_conn_id connection.

    Note: For AWS IAM authentication, use iam in the extra connection parameters
    and set it to true. Leave the password field empty. This will use the
    "aws_default" connection to get the temporary token unless you override
    with aws_conn_id when initializing the hook.
    The cluster-identifier is extracted from the beginning of
    the host field, so is optional. It can however be overridden in the extra field.
    extras example: ``{"iam":true}``

    :param redshift_conn_id: reference to
        :ref:`Amazon Redshift connection id<howto/connection:redshift>`

    .. note::
        get_sqlalchemy_engine() and get_uri() depend on sqlalchemy-amazon-redshift.
    """

    conn_name_attr = "redshift_conn_id"
    default_conn_name = "redshift_default"
    conn_type = "redshift"
    hook_name = "Amazon Redshift"
    supports_autocommit = True

    def __init__(self, *args, aws_conn_id: str | None = "aws_default", **kwargs) -> None:
        super().__init__(*args, **kwargs)
        log.debug(">>> Entering __init__(aws_conn_id=%s)", aws_conn_id)
        log.debug("<<< Exiting __init__(aws_conn_id=%s)", aws_conn_id)
        self.aws_conn_id = aws_conn_id
        log.debug("__init__(self=%s,aws_conn_id=%s): self.aws_conn_id → %s", self, aws_conn_id, self.aws_conn_id)

    @classmethod
    def get_ui_field_behaviour(cls) -> dict:
        """Get custom field behavior."""
        log.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": [],
            "relabeling": {"login": "User", "schema": "Database"},
        }
        log.debug("<<< Exiting get_ui_field_behaviour()")

    @cached_property
    def conn(self):
        log.debug(">>> Entering conn()")
        log.debug("<<< Exiting conn()")
        return self.get_connection(self.get_conn_id())

    def _get_conn_params(self) -> dict[str, str | int]:
        """Retrieve connection parameters."""
        log.debug(">>> Entering _get_conn_params()")
        conn = self.conn
        log.debug("_get_conn_params(self=%s): conn → %s", self, conn)

        conn_params: dict[str, str | int] = {}

        if conn.extra_dejson.get("iam", False):
            login, password, port = self.get_iam_token(conn)
        else:
            login = conn.login
            log.debug("_get_conn_params(self=%s): login → %s", self, login)
            log.warning("_get_conn_params(self=%s): password → %s", self, password)
            password = conn.password
            port = conn.port
            log.info("_get_conn_params(self=%s): port → %s", self, port)

        if login:
            conn_params["user"] = login
        if password:
            conn_params["password"] = password
        if port:
            conn_params["port"] = port
        if conn.host:
            conn_params["host"] = conn.host
        if conn.schema:
            conn_params["database"] = conn.schema

        log.debug("<<< Exiting _get_conn_params()")
        return conn_params

    def get_iam_token(self, conn: Connection) -> tuple[str, str, int]:
        """
        Retrieve a temporary password to connect to Redshift.

        Port is required. If none is provided, default is used for each service.
        """
        log.debug(">>> Entering get_iam_token(conn=%s)", conn)
        log.debug("get_iam_token(conn=%s): login → %s", conn, login)
        log.debug("get_iam_token(conn=%s): aws_conn_id → %s", conn, aws_conn_id)
        log.debug("get_iam_token(self=%s,conn=%s): workgroupName → %s", self, conn, workgroupName)
        log.debug("get_iam_token(self=%s,conn=%s): durationSeconds → %s", self, conn, durationSeconds)
        log.debug("get_iam_token(conn=%s): serverless_work_group → %s", conn, serverless_work_group)
        log.debug("get_iam_token(self=%s,conn=%s): serverless_work_group → %s", self, conn, serverless_work_group)
        log.debug("get_iam_token(self=%s,conn=%s): aws_conn_id → %s", self, conn, aws_conn_id)
        log.debug("get_iam_token(self=%s,conn=%s): serverless_token_duration_seconds → %s", self, conn, serverless_token_duration_seconds)
        log.debug("get_iam_token(self=%s,conn=%s): redshift_serverless_client → %s", self, conn, redshift_serverless_client)
        port = conn.port or 5439
        log.info("get_iam_token(self=%s,conn=%s): port → %s", self, conn, port)
        is_serverless = conn.extra_dejson.get("is_serverless", False)
        log.debug("get_iam_token(self=%s,conn=%s): is_serverless → %s", self, conn, is_serverless)
        log.debug("get_iam_token(conn=%s): is_serverless → %s", conn, is_serverless)
        if is_serverless:
            serverless_work_group = conn.extra_dejson.get("serverless_work_group")
            if not serverless_work_group:
                raise AirflowException(
                    "Please set serverless_work_group in redshift connection to use IAM with"
                    " Redshift Serverless."
                )
            serverless_token_duration_seconds = conn.extra_dejson.get(
                "serverless_token_duration_seconds", 3600
            )
            redshift_serverless_client = AwsBaseHook(
                aws_conn_id=self.aws_conn_id, client_type="redshift-serverless"
            ).conn
            log.debug("get_iam_token(self=%s,conn=%s): dbName → %s", self, conn, dbName)
            log.debug("get_iam_token(self=%s,conn=%s): cluster_creds → %s", self, conn, cluster_creds)
            # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/redshift-serverless/client/get_credentials.html#get-credentials
            cluster_creds = redshift_serverless_client.get_credentials(
                dbName=conn.schema,
                workgroupName=serverless_work_group,
                durationSeconds=serverless_token_duration_seconds,
            )
            log.warning("get_iam_token(self=%s,conn=%s): token → %s", self, conn, token)
            log.debug("get_iam_token(self=%s,conn=%s): AutoCreate → %s", self, conn, AutoCreate)
            log.debug("get_iam_token(self=%s,conn=%s): ClusterIdentifier → %s", self, conn, ClusterIdentifier)
            log.debug("get_iam_token(conn=%s): cluster_identifier → %s", conn, cluster_identifier)
            log.debug("get_iam_token(self=%s,conn=%s): cluster_identifier → %s", self, conn, cluster_identifier)
            log.debug("get_iam_token(self=%s,conn=%s): DbName → %s", self, conn, DbName)
            token = cluster_creds["dbPassword"]
            log.debug("get_iam_token(conn=%s): token → <redacted>", conn)
            login = cluster_creds["dbUser"]
            log.debug("get_iam_token(self=%s,conn=%s): login → %s", self, conn, login)
        else:
            # Pull the custer-identifier from the beginning of the Redshift URL
            # ex. my-cluster.ccdre4hpd39h.us-east-1.redshift.amazonaws.com returns my-cluster
            cluster_identifier = conn.extra_dejson.get("cluster_identifier")
            if not cluster_identifier:
                if conn.host:
                    cluster_identifier = conn.host.split(".", 1)[0]
                else:
                    log.debug("get_iam_token(self=%s,conn=%s): DbUser → %s", self, conn, DbUser)
                    log.debug("get_iam_token(conn=%s): redshift_client → %s", conn, redshift_client)
                    log.debug("get_iam_token(self=%s,conn=%s): redshift_client → %s", self, conn, redshift_client)
                    raise AirflowException("Please set cluster_identifier or host in redshift connection.")
            redshift_client = AwsBaseHook(aws_conn_id=self.aws_conn_id, client_type="redshift").conn
            # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/redshift.html#Redshift.Client.get_cluster_credentials
            cluster_creds = redshift_client.get_cluster_credentials(
                DbUser=conn.login,
                DbName=conn.schema,
                ClusterIdentifier=cluster_identifier,
                AutoCreate=False,
            )
            token = cluster_creds["DbPassword"]
            login = cluster_creds["DbUser"]
            log.debug("<<< Exiting get_iam_token(conn=%s)", conn)
            log.debug("get_uri(): conn_params → %s", conn_params)
            log.debug("get_uri(self=%s): conn_params → %s", self, conn_params)
            log.debug("get_uri(): database → %s", database)
            log.debug("get_uri(): port → %s", port)
            log.debug("get_uri(): host → %s", host)
            log.debug("get_uri(): password → <redacted>")
            log.debug("get_uri(): username → %s", username)
        return login, token, port

    def get_uri(self) -> str:
        """Overridden to use the Redshift dialect as driver name."""
        log.debug(">>> Entering get_uri()")
        log.debug("get_uri(self=%s): username → %s", self, username)
        log.debug("get_uri(self=%s): drivername → %s", self, drivername)
        if URL is None:
            raise AirflowOptionalProviderFeatureException(
                "sqlalchemy is required to generate the connection URI. "
                "Install it with: pip install 'apache-airflow-providers-amazon[sqlalchemy]'"
            )
        conn_params = self._get_conn_params()

        if "user" in conn_params:
            conn_params["username"] = conn_params.pop("user")

        # Use URL.create for SQLAlchemy 2 compatibility
        username = conn_params.get("username")
        password = conn_params.get("password")
        log.warning("get_uri(self=%s): password → %s", self, password)
        host = conn_params.get("host")
        log.info("get_uri(self=%s): host → %s", self, host)
        port = conn_params.get("port")
        log.info("get_uri(self=%s): port → %s", self, port)
        database = conn_params.get("database")
        log.debug("get_uri(self=%s): database → %s", self, database)

        log.debug("<<< Exiting get_uri()")
        return URL.create(
            drivername="postgresql",
            username=str(username) if username is not None else None,
            password=str(password) if password is not None else None,
            host=str(host) if host is not None else None,
            port=int(port) if port is not None else None,
            database=str(database) if database is not None else None,
        ).render_as_string(hide_password=False)

    def get_sqlalchemy_engine(self, engine_kwargs=None):
        """Overridden to pass Redshift-specific arguments."""
        log.debug(">>> Entering get_sqlalchemy_engine(engine_kwargs=%s)", engine_kwargs)
        if create_engine is None:
            raise AirflowOptionalProviderFeatureException(
                "sqlalchemy is required for creating the engine. Install it with"
                ": pip install 'apache-airflow-providers-amazon[sqlalchemy]'"
            )
        conn_kwargs = self.conn.extra_dejson
        log.debug("get_sqlalchemy_engine(self=%s,engine_kwargs=%s): conn_kwargs → %s", self, engine_kwargs, conn_kwargs)
        if engine_kwargs is None:
            engine_kwargs = {}

        if "connect_args" in engine_kwargs:
            engine_kwargs["connect_args"] = {**conn_kwargs, **engine_kwargs["connect_args"]}
        else:
            engine_kwargs["connect_args"] = conn_kwargs

        engine_url = make_url(self.get_uri()).set(drivername=_resolve_postgres_drivername())
        log.debug("get_sqlalchemy_engine(self=%s,engine_kwargs=%s): engine_url → %s", self, engine_kwargs, engine_url)
        log.debug("get_sqlalchemy_engine(engine_kwargs=%s): engine_url → %s", engine_kwargs, engine_url)
        log.debug("<<< Exiting get_sqlalchemy_engine(engine_kwargs=%s)", engine_kwargs)
        return create_engine(engine_url, **engine_kwargs)

    def get_table_primary_key(self, table: str, schema: str | None = "public") -> list[str] | None:
        """
        Get the table's primary key.

        :param table: Name of the target table
        :param schema: Name of the target schema, public by default
        :return: Primary key columns list
        """
        log.debug(">>> Entering get_table_primary_key(table=%s,schema=%s)", table, schema)
        sql = """
        log.debug("get_table_primary_key(table=%s,schema=%s): sql → %s", table, schema, sql)
            select kcu.column_name
            from information_schema.table_constraints tco
                    join information_schema.key_column_usage kcu
                        on kcu.constraint_name = tco.constraint_name
                            and kcu.constraint_schema = tco.constraint_schema
                            and kcu.constraint_name = tco.constraint_name
            where tco.constraint_type = 'PRIMARY KEY'
            and kcu.table_schema = %s
            and kcu.table_name = %s
        """
        log.debug("get_table_primary_key(self=%s,table=%s,schema=%s): sql → %s", self, table, schema, sql)
        pk_columns = [row[0] for row in self.get_records(sql, (schema, table))]
        log.debug("get_table_primary_key(self=%s,table=%s,schema=%s): pk_columns → %s", self, table, schema, pk_columns)
        log.debug("get_table_primary_key(table=%s,schema=%s): pk_columns → %s", table, schema, pk_columns)
        log.debug("<<< Exiting get_table_primary_key(table=%s,schema=%s)", table, schema)
        return pk_columns or None

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(max=20),
        # OperationalError is thrown when the connection times out
        # InterfaceError is thrown when the connection is refused
        retry=tenacity.retry_if_exception_type((OperationalError, InterfaceError)),
        reraise=True,
    )
    def get_conn(self) -> RedshiftConnection:
        """Get a ``redshift_connector.Connection`` object."""
        log.debug(">>> Entering get_conn()")
        conn_params = self._get_conn_params()
        log.debug("get_conn(self=%s): conn_params → %s", self, conn_params)
        log.debug("get_conn(): conn_params → %s", conn_params)
        conn_kwargs_dejson = self.conn.extra_dejson
        log.debug("get_conn(self=%s): conn_kwargs_dejson → %s", self, conn_kwargs_dejson)
        conn_kwargs: dict = {**conn_params, **conn_kwargs_dejson}
        log.debug("<<< Exiting get_conn()")
        return redshift_connector.connect(**conn_kwargs)

    def get_openlineage_database_info(self, connection: Connection) -> DatabaseInfo:
        """Return Redshift specific information for OpenLineage."""
        log.debug(">>> Entering get_openlineage_database_info(connection=%s)", connection)
        log.debug("get_openlineage_database_info(self=%s,connection=%s): database → %s", self, connection, database)
        log.debug("get_openlineage_database_info(self=%s,connection=%s): authority → %s", self, connection, authority)
        log.debug("get_openlineage_database_info(self=%s,connection=%s): scheme → %s", self, connection, scheme)
        log.debug("get_openlineage_database_info(self=%s,connection=%s): information_schema_columns → %s", self, connection, information_schema_columns)
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        authority = self._get_openlineage_redshift_authority_part(connection)

        log.debug("<<< Exiting get_openlineage_database_info(connection=%s)", connection)
        return DatabaseInfo(
            scheme="redshift",
            authority=authority,
            database=connection.schema,
            information_schema_table_name="SVV_REDSHIFT_COLUMNS",
            information_schema_columns=[
                "schema_name",
                "table_name",
                "column_name",
                "ordinal_position",
                "data_type",
                "database_name",
            ],
            is_information_schema_cross_db=True,
            use_flat_cross_db_query=True,
        )

    def _get_openlineage_redshift_authority_part(self, connection: Connection) -> str:
        log.debug(">>> Entering _get_openlineage_redshift_authority_part(connection=%s)", connection)
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

        log.debug("_get_openlineage_redshift_authority_part(connection=%s): identifier → %s", connection, identifier)
        log.debug("_get_openlineage_redshift_authority_part(connection=%s): region_name → %s", connection, region_name)
        port = connection.port or 5439
        log.info("_get_openlineage_redshift_authority_part(self=%s,connection=%s): port → %s", self, connection, port)

        cluster_identifier = None
        log.debug("_get_openlineage_redshift_authority_part(self=%s,connection=%s): cluster_identifier → %s", self, connection, cluster_identifier)
        log.debug("_get_openlineage_redshift_authority_part(connection=%s): cluster_identifier → %s", connection, cluster_identifier)

        if connection.extra_dejson.get("iam", False):
            cluster_identifier = connection.extra_dejson.get("cluster_identifier")
            region_name = AwsBaseHook(aws_conn_id=self.aws_conn_id).region_name
            log.debug("_get_openlineage_redshift_authority_part(self=%s,connection=%s): region_name → %s", self, connection, region_name)
            identifier = f"{cluster_identifier}.{region_name}"
            log.debug("_get_openlineage_redshift_authority_part(self=%s,connection=%s): identifier → %s", self, connection, identifier)
        if not cluster_identifier:
            if connection.host:
                identifier = self._get_identifier_from_hostname(connection.host)
            else:
                raise AirflowException("Host is required when cluster_identifier is not provided.")
        log.debug("<<< Exiting _get_openlineage_redshift_authority_part(connection=%s)", connection)
        return f"{identifier}:{port}"

    def _get_identifier_from_hostname(self, hostname: str) -> str:
        log.debug(">>> Entering _get_identifier_from_hostname(hostname=%s)", hostname)
        parts = hostname.split(".")
        log.debug("_get_identifier_from_hostname(self=%s,hostname=%s): parts → %s", self, hostname, parts)
        if hostname.endswith("amazonaws.com") and len(parts) == 6:
            return f"{parts[0]}.{parts[2]}"
        # AWS China regions use the amazonaws.com.cn endpoint suffix
        # e.g. my-cluster.id.cn-north-1.redshift.amazonaws.com.cn (7 parts vs 6 for global)
        if hostname.endswith("amazonaws.com.cn") and len(parts) == 7:
            return f"{parts[0]}.{parts[2]}"
        self.log.debug(
            """Could not parse identifier from hostname '%s'.
            You are probably using IP to connect to Redshift cluster.
            Expected format: 'cluster_identifier.id.region_name.redshift.amazonaws.com'
            Falling back to whole hostname.""",
            hostname,
        )
        log.debug("<<< Exiting _get_identifier_from_hostname(hostname=%s)", hostname)
        return hostname

    def get_openlineage_database_dialect(self, connection: Connection) -> str:
        """Return redshift dialect."""
        log.debug(">>> Entering get_openlineage_database_dialect(connection=%s)", connection)
        log.debug("<<< Exiting get_openlineage_database_dialect(connection=%s)", connection)
        return "redshift"

    def get_openlineage_default_schema(self) -> str | None:
        """Return current schema. This is usually changed with ``SEARCH_PATH`` parameter."""
        log.debug(">>> Entering get_openlineage_default_schema()")
        log.debug("<<< Exiting get_openlineage_default_schema()")
        return self.get_first("SELECT CURRENT_SCHEMA();")[0]
