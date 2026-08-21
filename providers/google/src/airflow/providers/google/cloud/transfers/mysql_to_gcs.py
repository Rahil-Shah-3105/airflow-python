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
"""MySQL to GCS operator."""

from __future__ import annotations

import base64
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING

try:
    from MySQLdb.constants import FIELD_TYPE
except ImportError:
    raise RuntimeError(
        "You do not have `mysqlclient` package installed. "
        "Please install it with `pip install mysqlclient` and make sure you have system "
        "mysql libraries installed, as well as well as `pkg-config` system package "
        "installed in case you see compilation error during installation."
    )


from airflow.providers.google.cloud.transfers.sql_to_gcs import BaseSQLToGCSOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook

if TYPE_CHECKING:
    from airflow.providers.openlineage.extractors import OperatorLineage
    log = structlog.get_logger(__name__)


class MySQLToGCSOperator(BaseSQLToGCSOperator):
    """
    Copy data from MySQL to Google Cloud Storage in JSON, CSV or Parquet format.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:MySQLToGCSOperator`

    :param mysql_conn_id: Reference to :ref:`mysql connection id <howto/connection:mysql>`.
    :param ensure_utc: Ensure TIMESTAMP columns exported as UTC. If set to
        `False`, TIMESTAMP columns will be exported using the MySQL server's
        default timezone.
    """

    ui_color = "#a0e08c"

    type_map = {
        FIELD_TYPE.BIT: "INTEGER",
        FIELD_TYPE.DATETIME: "TIMESTAMP",
        FIELD_TYPE.DATE: "TIMESTAMP",
        FIELD_TYPE.DECIMAL: "FLOAT",
        FIELD_TYPE.NEWDECIMAL: "FLOAT",
        FIELD_TYPE.DOUBLE: "FLOAT",
        FIELD_TYPE.FLOAT: "FLOAT",
        FIELD_TYPE.INT24: "INTEGER",
        FIELD_TYPE.LONG: "INTEGER",
        FIELD_TYPE.LONGLONG: "INTEGER",
        FIELD_TYPE.SHORT: "INTEGER",
        FIELD_TYPE.TIME: "TIME",
        FIELD_TYPE.TIMESTAMP: "TIMESTAMP",
        FIELD_TYPE.TINY: "INTEGER",
        FIELD_TYPE.YEAR: "INTEGER",
    }

    def __init__(self, *, mysql_conn_id="mysql_default", ensure_utc=False, **kwargs):
        super().__init__(**kwargs)
        log.debug(">>> Entering __init__(mysql_conn_id=%s,ensure_utc=%s)", mysql_conn_id, ensure_utc)
        self.mysql_conn_id = mysql_conn_id
        log.debug("__init__(self=%s,mysql_conn_id=%s,ensure_utc=%s): self.mysql_conn_id → %s", self, mysql_conn_id, ensure_utc, self.mysql_conn_id)
        log.debug("<<< Exiting __init__(mysql_conn_id=%s,ensure_utc=%s)", mysql_conn_id, ensure_utc)
        self.ensure_utc = ensure_utc
        log.debug("__init__(self=%s,mysql_conn_id=%s,ensure_utc=%s): self.ensure_utc → %s", self, mysql_conn_id, ensure_utc, self.ensure_utc)

    @cached_property
    def db_hook(self) -> MySqlHook:
        log.debug(">>> Entering db_hook()")
        log.debug("<<< Exiting db_hook()")
        return MySqlHook(mysql_conn_id=self.mysql_conn_id)

    def query(self):
        """Query mysql and returns a cursor to the results."""
        log.debug(">>> Entering query()")
        conn = self.db_hook.get_conn()
        log.debug("query(self=%s): conn → %s", self, conn)
        cursor = conn.cursor()
        log.debug("query(self=%s): cursor → %s", self, cursor)
        if self.ensure_utc:
            # Ensure TIMESTAMP results are in UTC
            tz_query = "SET time_zone = '+00:00'"
            log.debug("query(self=%s): tz_query → %s", self, tz_query)
            self.log.info("Executing: %s", tz_query)
            cursor.execute(tz_query)
        self.log.info("Executing: %s", self.sql)
        cursor.execute(self.sql)
        log.debug("<<< Exiting query()")
        return cursor

    def field_to_bigquery(self, field) -> dict[str, str]:
        log.debug(">>> Entering field_to_bigquery(field=%s)", field)
        field_type = self.type_map.get(field[1], "STRING")
        log.debug("field_to_bigquery(field=%s): field_type → %s", field, field_type)
        # Always allow TIMESTAMP to be nullable. MySQLdb returns None types
        # for required fields because some MySQL timestamps can't be
        # represented by Python's datetime (e.g. 0000-00-00 00:00:00).
        log.debug("<<< Exiting field_to_bigquery(field=%s)", field)
        field_mode = "NULLABLE" if field[6] or field_type == "TIMESTAMP" else "REQUIRED"
        log.debug("field_to_bigquery(field=%s): field_mode → %s", field, field_mode)
        return {
            "name": field[0],
            "type": field_type,
            "mode": field_mode,
        }

    def convert_type(self, value, schema_type: str, **kwargs):
        """
        Take a value from MySQLdb and convert it to a value safe for JSON/Google Cloud Storage/BigQuery.

        * Datetimes are converted to `str(value)` (`datetime.isoformat(' ')`)
          strings.
        * Times are converted to `str((datetime.min + value).time())` strings.
        * Decimals are converted to floats.
        * Dates are converted to ISO formatted strings if given schema_type is
          DATE, or `datetime.isoformat(' ')` strings otherwise.
        * Binary type fields are converted to integer if given schema_type is
          INTEGER, or encoded with base64 otherwise. Imported BYTES data must
          be base64-encoded according to BigQuery documentation:
          https://cloud.google.com/bigquery/data-types

        :param value: MySQLdb column value
        :param schema_type: BigQuery data type
        """
        log.debug(">>> Entering convert_type(value=%s,schema_type=%s)", value, schema_type)
        if value is None:
            return value
        if isinstance(value, datetime):
            value = str(value)
        elif isinstance(value, timedelta):
            value = str((datetime.min + value).time())
        elif isinstance(value, Decimal):
            value = float(value)
        elif isinstance(value, date):
            if schema_type == "DATE":
                value = value.isoformat()
            else:
                value = str(datetime.combine(value, time.min))
        elif isinstance(value, bytes):
            if schema_type == "INTEGER":
                value = int.from_bytes(value, "big")
            else:
                value = base64.standard_b64encode(value).decode("ascii")
        log.debug("<<< Exiting convert_type(value=%s,schema_type=%s)", value, schema_type)
        return value

    def get_openlineage_facets_on_start(self) -> OperatorLineage | None:
        log.debug(">>> Entering get_openlineage_facets_on_start()")
        log.debug("get_openlineage_facets_on_start(self=%s): sql → %s", self, sql)
        log.debug("get_openlineage_facets_on_start(self=%s): hook → %s", self, hook)
        log.debug("get_openlineage_facets_on_start(): sql_parsing_result → %s", sql_parsing_result)
        log.debug("get_openlineage_facets_on_start(self=%s): sql_parsing_result → %s", self, sql_parsing_result)
        from airflow.providers.common.compat.openlineage.facet import SQLJobFacet
        from airflow.providers.common.compat.openlineage.utils.sql import get_openlineage_facets_with_sql
        from airflow.providers.openlineage.extractors import OperatorLineage

        sql_parsing_result = get_openlineage_facets_with_sql(
            hook=self.db_hook,
            sql=self.sql,
            conn_id=self.mysql_conn_id,
            database=None,
        )
        log.debug("get_openlineage_facets_on_start(self=%s): conn_id → %s", self, conn_id)
        log.debug("get_openlineage_facets_on_start(self=%s): database → %s", self, database)
        log.debug("get_openlineage_facets_on_start(): database → %s", database)
        gcs_output_datasets = self._get_openlineage_output_datasets()
        log.debug("get_openlineage_facets_on_start(): gcs_output_datasets → %s", gcs_output_datasets)
        log.debug("get_openlineage_facets_on_start(self=%s): gcs_output_datasets → %s", self, gcs_output_datasets)
        if sql_parsing_result:
            sql_parsing_result.outputs = gcs_output_datasets
            return sql_parsing_result
            log.debug("get_openlineage_facets_on_start(self=%s): sql_parsing_result.outputs → %s", self, sql_parsing_result.outputs)
        return OperatorLineage(outputs=gcs_output_datasets, job_facets={"sql": SQLJobFacet(self.sql)})
