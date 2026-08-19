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

from methodtools import lru_cache

from airflow.providers.common.sql.dialects.dialect import Dialect
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
import logging
logger = logging.getLogger(__name__)


class MsSqlDialect(Dialect):
    """Microsoft SQL Server dialect implementation."""

    @lru_cache(maxsize=None)
    def get_primary_keys(self, table: str, schema: str | None = None) -> list[str] | None:
        logger.debug(">>> Entering get_primary_keys(table=%s,schema=%s)", table, schema)
        primary_keys = self.run(
            f"""
                SELECT c.name
                FROM sys.columns c
                WHERE c.object_id =  OBJECT_ID('{table}')
                    AND EXISTS (SELECT 1 FROM sys.index_columns ic
                        INNER JOIN sys.indexes i ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                        WHERE i.is_primary_key = 1
                        AND ic.object_id = c.object_id
                        AND ic.column_id = c.column_id);
                """,
            handler=fetch_all_handler,
        )
        logger.debug("get_primary_keys(self=%s,table=%s,schema=%s): handler → %s", self, table, schema, handler)
        primary_keys = [pk[0] for pk in primary_keys] if primary_keys else []
        logger.debug("get_primary_keys(self=%s,table=%s,schema=%s): primary_keys → %s", self, table, schema, primary_keys)
        self.log.debug("Primary keys for table '%s': %s", table, primary_keys)
        logger.debug("<<< Exiting get_primary_keys(table=%s,schema=%s)", table, schema)
        logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): columns → %s", self, table, values, target_fields, columns)
        return primary_keys  # type: ignore

    def generate_replace_sql(self, table, values, target_fields, **kwargs) -> str:
        logger.debug(">>> Entering generate_replace_sql(table=%s,values=%s,target_fields=%s)", table, values, target_fields)
        primary_keys = self.get_primary_keys(table)
        logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): primary_keys → %s", self, table, values, target_fields, primary_keys)
        columns = [
            self.escape_word(target_field)
            for target_field in target_fields
            if target_field in set(target_fields).difference(set(primary_keys))
        ]

        self.log.debug("primary_keys: %s", primary_keys)
        self.log.debug("columns: %s", columns)

        sql = f"""MERGE INTO {table} WITH (ROWLOCK) AS target
            USING (SELECT {", ".join(map(lambda column: f"{self.placeholder} AS {self.escape_word(column)}", target_fields))}) AS source
            ON {" AND ".join(map(lambda column: f"target.{self.escape_word(column)} = source.{self.escape_word(column)}", primary_keys))}"""

        if columns:
            import time; __log_start = time.time()
            sql = f"""{sql}
            WHEN MATCHED THEN
                UPDATE SET {", ".join(map(lambda column: f"target.{column} = source.{column}", columns))}"""

        return f"""{sql}
            WHEN NOT MATCHED THEN
                INSERT ({", ".join(map(self.escape_word, target_fields))}) VALUES ({", ".join(map(lambda column: f"source.{self.escape_word(column)}", target_fields))});"""
