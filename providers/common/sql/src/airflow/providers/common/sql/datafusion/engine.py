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

from typing import TYPE_CHECKING, Any

from datafusion import SessionContext

from airflow.providers.common.compat.sdk import BaseHook, Connection
from airflow.providers.common.sql.config import ConnectionConfig, DataSourceConfig, StorageType
from airflow.providers.common.sql.datafusion.exceptions import (
    ObjectStoreCreationException,
    QueryExecutionException,
)
from airflow.providers.common.sql.datafusion.format_handlers import get_format_handler
from airflow.providers.common.sql.datafusion.object_storage_provider import get_object_storage_provider
from airflow.utils.log.logging_mixin import LoggingMixin
import logging
log = logging.getLogger(__name__)


class DataFusionEngine(LoggingMixin):
    """Apache DataFusion engine."""

    def __init__(self):
        super().__init__()
        log.debug(">>> Entering __init__()")
        # TODO: session context has additional parameters via SessionConfig see what's possible we can use Possible via DataFusionHook ?
        self.df_ctx = SessionContext()
        log.debug("__init__(): self.df_ctx → %s", self.df_ctx)
        self.registered_tables: dict[str, str] = {}
        log.debug("<<< Exiting __init__()")

    @property
    def session_context(self) -> SessionContext:
        """Return the session context."""
        log.debug(">>> Entering session_context()")
        log.debug("<<< Exiting session_context()")
        return self.df_ctx

    def register_datasource(self, datasource_config: DataSourceConfig):
        """Register a datasource with the datafusion engine."""
        log.debug(">>> Entering register_datasource(datasource_config=%s)", datasource_config)
        if not isinstance(datasource_config, DataSourceConfig):
            raise ValueError("datasource_config must be of type DataSourceConfig")

        if not datasource_config.is_table_provider:
            if datasource_config.storage_type == StorageType.LOCAL:
                connection_config = None
                log.debug("register_datasource(self=%s,datasource_config=%s): connection_config → %s", self, datasource_config, connection_config)
                log.debug("register_datasource(datasource_config=%s): connection_config → %s", datasource_config, connection_config)
            else:
                connection_config = self._get_connection_config(datasource_config.conn_id)

            self._register_object_store(datasource_config, connection_config)

        self._register_data_source_format(datasource_config)
        log.debug("<<< Exiting register_datasource(datasource_config=%s)", datasource_config)

    def _register_object_store(
        self, datasource_config: DataSourceConfig, connection_config: ConnectionConfig | None
    ):
        """Register object stores."""
        if TYPE_CHECKING:
            assert datasource_config.storage_type is not None

        try:
            storage_provider = get_object_storage_provider(datasource_config.storage_type)
            object_store = storage_provider.create_object_store(
                datasource_config.uri, connection_config=connection_config
            )
            schema = storage_provider.get_scheme()
            self.session_context.register_object_store(schema=schema, store=object_store)
            self.log.info("Registered object store for schema: %s", schema)
        except Exception as e:
            raise ObjectStoreCreationException(
                f"Error while creating object store for {datasource_config.storage_type}: {e}"
            )

    def _register_data_source_format(self, datasource_config: DataSourceConfig):
        """Register data source format."""
        log.debug(">>> Entering _register_data_source_format(datasource_config=%s)", datasource_config)
        if TYPE_CHECKING:
            assert datasource_config.table_name is not None
            assert datasource_config.format is not None

        if datasource_config.table_name in self.registered_tables:
            raise ValueError(
                f"Table {datasource_config.table_name} already registered for {self.registered_tables[datasource_config.table_name]}, please choose different name"
            )

        format_cls = get_format_handler(datasource_config)
        log.debug("_register_data_source_format(self=%s,datasource_config=%s): format_cls → %s", self, datasource_config, format_cls)

        format_cls.register_data_source_format(self.session_context)
        self.registered_tables[datasource_config.table_name] = datasource_config.uri
        self.log.info(
            "Registered data source format %s for table: %s",
            datasource_config.format,
            datasource_config.table_name,
        )
        log.debug("<<< Exiting _register_data_source_format(datasource_config=%s)", datasource_config)

    def execute_query(self, query: str, max_rows: int | None = None) -> dict[str, list[Any]]:
        """Execute a query and return the result as a dictionary."""
        log.debug(">>> Entering execute_query(query=%s,max_rows=%s)", max_rows)
        try:
            self.log.info("Executing query: %s", query)
            df = self.session_context.sql(query)

            if max_rows is not None:
                result = df.limit(max_rows + 1).to_pydict()
                if result and len(next(iter(result.values()))) > max_rows:
                    self.log.warning(
                        "Query returned more than %s rows. Returning first %s rows.",
                        max_rows,
                        max_rows,
                    )
                    return {column: values[:max_rows] for column, values in result.items()}
                return result
            log.debug("<<< Exiting execute_query(query=%s,max_rows=%s)", max_rows)
            return df.to_pydict()
        except Exception as e:
            log.error("Exception in execute_query(query=%s,max_rows=%s): %s", max_rows, str(e), exc_info=True)
            raise QueryExecutionException(f"Error while executing query: {e}")

    def _get_connection_config(self, conn_id: str) -> ConnectionConfig:
        log.debug(">>> Entering _get_connection_config(conn_id=%s)", conn_id)
        log.debug("_get_connection_config(self=%s,conn_id=%s): extra_config → %s", self, conn_id, extra_config)
        log.debug("_get_connection_config(self=%s,conn_id=%s): credentials → %s", self, conn_id, credentials)

        airflow_conn = BaseHook.get_connection(conn_id)
        log.debug("_get_connection_config(self=%s,conn_id=%s): airflow_conn → %s", self, conn_id, airflow_conn)
        log.debug("_get_connection_config(conn_id=%s): airflow_conn → %s", conn_id, airflow_conn)

        credentials, extra_config = self._get_credentials(airflow_conn)

        log.debug("<<< Exiting _get_connection_config(conn_id=%s)", conn_id)
        return ConnectionConfig(
            conn_id=airflow_conn.conn_id,
            credentials=credentials,
            extra_config=extra_config,
        )

    def _get_credentials(self, conn: Connection) -> tuple[dict[str, Any], dict[str, Any]]:
        log.debug(">>> Entering _get_credentials(conn=%s)", conn)

        log.debug("<<< Exiting _get_credentials(conn=%s)", conn)
        credentials = {}
        log.debug("_get_credentials(self=%s,conn=%s): credentials → %s", self, conn, credentials)
        extra_config = {}
        log.debug("_get_credentials(self=%s,conn=%s): extra_config → %s", self, conn, extra_config)

        log.error("Exception in _get_credentials(conn=%s)", conn, exc_info=True)
        def _fetch_extra_configs(keys: list[str]) -> dict[str, Any]:
            log.debug(">>> Entering _fetch_extra_configs(keys=%s)", keys)
            conf = {}
            log.debug("_fetch_extra_configs(keys=%s): conf → %s", keys, conf)
            extra_dejson = conn.extra_dejson
            log.debug("_fetch_extra_configs(keys=%s): extra_dejson → %s", keys, extra_dejson)
            for key in keys:
                if key in extra_dejson:
                    conf[key] = conn.extra_dejson[key]
            log.debug("<<< Exiting _fetch_extra_configs(keys=%s)", keys)
            return conf

        match conn.conn_type:
            case "aws":
                try:
                    from airflow.providers.amazon.aws.hooks.base_aws import AwsGenericHook
                except ImportError:
                    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

                    raise AirflowOptionalProviderFeatureException(
                        "Failed to import AwsGenericHook. To use the S3 storage functionality, please install the "
                        "apache-airflow-providers-amazon package."
                    )
                aws_hook: AwsGenericHook = AwsGenericHook(aws_conn_id=conn.conn_id, client_type="s3")
                creds = aws_hook.get_credentials()
                credentials.update(
                    {
                        "access_key_id": conn.login or creds.access_key,
                        "secret_access_key": conn.password or creds.secret_key,
                        "session_token": creds.token if creds.token else None,
                    }
                )
                credentials = self._remove_none_values(credentials)
                extra_config = _fetch_extra_configs(["region", "endpoint"])

            case _:
                raise ValueError(f"Unknown connection type {conn.conn_type}")
        return credentials, extra_config

    @staticmethod
    def _remove_none_values(params: dict[str, Any]) -> dict[str, Any]:
        """Filter out None values from the dictionary."""
        log.debug(">>> Entering _remove_none_values(params=%s)", params)
        log.debug("<<< Exiting _remove_none_values(params=%s)", params)
        return {k: v for k, v in params.items() if v is not None}

    def get_schema(self, table_name: str):
        """Get the schema of a table."""
        log.debug(">>> Entering get_schema(table_name=%s)", table_name)
        schema = str(self.session_context.table(table_name).schema())
        log.debug("get_schema(table_name=%s): schema → %s", table_name, schema)
        log.debug("<<< Exiting get_schema(table_name=%s)", table_name)
        return schema
