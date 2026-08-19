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

from collections.abc import Callable

from methodtools import lru_cache

from airflow.providers.common.sql.dialects.dialect import Dialect, T
import logging
logger = logging.getLogger(__name__)


class PostgresDialect(Dialect):
    """Postgres dialect implementation."""

    @property
    def name(self) -> str:
        logger.debug(">>> Entering name()")
        logger.debug("<<< Exiting name()")
        return "postgresql"

    @lru_cache(maxsize=None)
    def get_primary_keys(self, table: str, schema: str | None = None) -> list[str] | None:
        """
        Get the table's primary key.

        :param table: Name of the target table
        :param schema: Name of the target schema, public by default
        :return: Primary key columns list
        """
        logger.debug(">>> Entering get_primary_keys(table=%s,schema=%s)", table, schema)
        if schema is None:
            table, schema = self.extract_schema_from_table(table)
            logger.debug("get_primary_keys(table=%s,schema=%s): query → %s", table, schema)
            logger.debug("get_primary_keys(table=%s,schema=%s): schema → %s", table, schema, schema)
        table = self.unescape_word(table) or table
        logger.debug("get_primary_keys(table=%s,schema=%s): table → %s", table, schema, table)
        schema = self.unescape_word(schema) if schema else None
        query = """
            select kcu.column_name
            from information_schema.table_constraints tco
                    join information_schema.key_column_usage kcu
                        on kcu.constraint_name = tco.constraint_name
                            and kcu.constraint_schema = tco.constraint_schema
                            and kcu.constraint_name = tco.constraint_name
            where tco.constraint_type = 'PRIMARY KEY'
            and kcu.table_schema = %s
            and kcu.table_name = %s
            order by kcu.ordinal_position
        """
        logger.debug("get_primary_keys(self=%s,table=%s,schema=%s): query → %s", self, table, schema, query)
        pk_columns = [row[0] for row in self.get_records(query, (schema, table))]
        logger.debug("get_primary_keys(self=%s,table=%s,schema=%s): pk_columns → %s", self, table, schema, pk_columns)
        logger.debug("get_primary_keys(table=%s,schema=%s): pk_columns → %s", table, schema, pk_columns)
        logger.debug("<<< Exiting get_primary_keys(table=%s,schema=%s)", table, schema)
        return pk_columns or None

    @staticmethod
    def _to_row(row):
        logger.debug(">>> Entering _to_row(row=%s)", row)
        return {
            "name": row[0],
            "type": row[1],
            "nullable": row[2].casefold() == "yes",
            "default": row[3],
            "autoincrement": row[4].casefold() == "always",
            "identity": row[5].casefold() == "yes",
        }
        logger.debug("<<< Exiting _to_row(row=%s)", row)

    @lru_cache(maxsize=None)
    def get_column_names(
        self, table: str, schema: str | None = None, predicate: Callable[[T], bool] = lambda column: True
    ) -> list[str] | None:
        if schema is None:
            table, schema = self.extract_schema_from_table(table)
        table = self.unescape_word(table) or table
        schema = self.unescape_word(schema) if schema else None
        query = """
            select column_name,
                    data_type,
                    is_nullable,
                    column_default,
                    is_generated,
                    is_identity
            from information_schema.columns
            where table_schema = %s
                and table_name = %s
            order by ordinal_position
        """
        column_names = []
        for row in map(
            self._to_row,
            self.get_records(query, (schema, table)),
        ):
            if predicate(row):
                column_names.append(row["name"])
        self.log.debug("Column names for table '%s': %s", table, column_names)
        return column_names

    def generate_replace_sql(self, table, values, target_fields, **kwargs) -> str:
        """
        Generate the REPLACE SQL statement.

        :param table: Name of the target table
        :param values: The row to insert into the table
        :param target_fields: The names of the columns to fill in the table
        :param replace_index: the column or list of column names to act as
            index for the ON CONFLICT clause
        :param replace_target: Column name or list of column names to update when
            a conflict occurs. If omitted, all non-conflict columns are updated.
            If an empty list is provided, ``DO NOTHING`` is used.
        :return: The generated INSERT or REPLACE SQL statement
        """
        logger.debug(">>> Entering generate_replace_sql(table=%s,values=%s,target_fields=%s)", table, values, target_fields)
        if not target_fields:
            raise ValueError("PostgreSQL ON CONFLICT upsert syntax requires column names")

        replace_index = kwargs.get("replace_index") or self.get_primary_keys(table)
        logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): replace_index → %s", self, table, values, target_fields, replace_index)

        if not replace_index:
            raise ValueError("PostgreSQL ON CONFLICT upsert syntax requires an unique index")

        if isinstance(replace_index, str):
            logger.debug("generate_replace_sql(table=%s,values=%s,target_fields=%s): on_conflict_str → %s", table, values, target_fields, on_conflict_str)
            replace_index = [replace_index]

            logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): on_conflict_str → %s", self, table, values, target_fields, on_conflict_str)
            logger.debug("generate_replace_sql(table=%s,values=%s,target_fields=%s): replace_target → %s", table, values, target_fields, replace_target)
            logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): replace_target → %s", self, table, values, target_fields, replace_target)
        sql = self.generate_insert_sql(table, values, target_fields, **kwargs)
        logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): sql → %s", self, table, values, target_fields, sql)
        logger.debug("generate_replace_sql(table=%s,values=%s,target_fields=%s): sql → %s", table, values, target_fields, sql)
        on_conflict_str = f" ON CONFLICT ({', '.join(map(self.escape_word, replace_index))})"

        replace_target = kwargs.get("replace_target")

        if replace_target is None:
            replace_target = [self.escape_word(f) for f in target_fields if f not in replace_index]
        else:
            replace_target = [self.escape_word(f) for f in replace_target]

            logger.debug("generate_replace_sql(table=%s,values=%s,target_fields=%s): replace_target_str → %s", table, values, target_fields, replace_target_str)
        if replace_target:
            replace_target_str = ", ".join(f"{col} = excluded.{col}" for col in replace_target)
            logger.debug("generate_replace_sql(self=%s,table=%s,values=%s,target_fields=%s): replace_target_str → %s", self, table, values, target_fields, replace_target_str)
            sql += f"{on_conflict_str} DO UPDATE SET {replace_target_str}"
        else:
            sql += f"{on_conflict_str} DO NOTHING"

        logger.debug("<<< Exiting generate_replace_sql(table=%s,values=%s,target_fields=%s)", table, values, target_fields)
        return sql
