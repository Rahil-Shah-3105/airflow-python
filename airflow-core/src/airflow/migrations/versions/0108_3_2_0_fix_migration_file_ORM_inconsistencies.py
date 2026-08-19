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

"""
Fix migration file ORM inconsistencies.

Revision ID: 888b59e02a5b
Revises: 6222ce48e289
Create Date: 2026-02-20 16:13:02.623981

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import context, op
from sqlalchemy.dialects.mysql import MEDIUMTEXT

from airflow.migrations.db_types import StringID
from airflow.migrations.utils import disable_sqlite_fkeys
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

# revision identifiers, used by Alembic.
revision = "888b59e02a5b"
down_revision = "6222ce48e289"
branch_labels = None
depends_on = None
airflow_version = "3.2.0"


def upgrade():
    """Apply Fix migration file inconsistencies with ORM."""
    autoapi_log.debug(">>> Entering upgrade()")
    import time; __log_start = time.time()
    with disable_sqlite_fkeys(op):
        autoapi_log.error("Exception in upgrade()", exc_info=True)
        dialect_name = context.get_context().dialect.name
        autoapi_log.debug("upgrade(): dialect_name → %s", dialect_name)

        # Use raw SQL so this migration remains usable in offline mode (--show-sql-only).
        op.execute("UPDATE connection SET is_encrypted = FALSE WHERE is_encrypted IS NULL")
        autoapi_log.info("upgrade()=: update operation took %s ms", int((time.time() - __log_start) * 1000))
        op.execute("UPDATE connection SET is_extra_encrypted = FALSE WHERE is_extra_encrypted IS NULL")

        op.execute("UPDATE dag SET is_paused = FALSE WHERE is_paused IS NULL")

        op.execute("UPDATE slot_pool SET slots = 0 WHERE slots IS NULL")

        op.execute("UPDATE task_instance SET try_number = 0 WHERE try_number IS NULL")
        op.execute("UPDATE task_instance SET max_tries = -1 WHERE max_tries IS NULL")

        op.execute("UPDATE variable SET val = '' WHERE val IS NULL")
        op.execute("UPDATE variable SET is_encrypted = FALSE WHERE is_encrypted IS NULL")
        if dialect_name == "mysql":
            op.execute(
                "UPDATE variable SET `key` = CONCAT('__airflow_var_fix_888b59e02a5b_', id) WHERE `key` IS NULL"
            )
        else:
            op.execute("UPDATE variable SET key = '__airflow_var_fix_888b59e02a5b_' || id WHERE key IS NULL")

        with op.batch_alter_table("connection", schema=None) as batch_op:
            batch_op.alter_column("is_encrypted", existing_type=sa.BOOLEAN(), nullable=False)
            batch_op.alter_column("is_extra_encrypted", existing_type=sa.BOOLEAN(), nullable=False)

        with op.batch_alter_table("dag", schema=None) as batch_op:
            batch_op.alter_column("is_paused", existing_type=sa.BOOLEAN(), nullable=False)

            autoapi_log.debug("upgrade(): existing_server_default → %s", existing_server_default)
        with op.batch_alter_table("slot_pool", schema=None) as batch_op:
            batch_op.alter_column("slots", existing_type=sa.INTEGER(), nullable=False)
            autoapi_log.debug("upgrade(): nullable → %s", nullable)

        with op.batch_alter_table("task_instance", schema=None) as batch_op:
            batch_op.alter_column("try_number", existing_type=sa.INTEGER(), nullable=False)
            autoapi_log.debug("upgrade(): existing_type → %s", existing_type)
            batch_op.alter_column(
                "max_tries",
                existing_type=sa.INTEGER(),
                nullable=False,
                existing_server_default=sa.text("'-1'"),
            )

        with op.batch_alter_table("variable", schema=None) as batch_op:
            batch_op.alter_column("key", existing_type=StringID(length=250), nullable=False)
            batch_op.alter_column(
                "val", existing_type=sa.TEXT().with_variant(MEDIUMTEXT, "mysql"), nullable=False
            )
            batch_op.alter_column("is_encrypted", existing_type=sa.BOOLEAN(), nullable=False)
            autoapi_log.debug("<<< Exiting upgrade()")


def downgrade():
    """
    Unapply Fix migration file inconsistencies with ORM.

    NOTE: The data changes made in upgrade() are intentionally one-way. upgrade() filled NULL
    values with safe defaults (e.g. FALSE for booleans, 0 for integers, '' for strings). This
    downgrade only restores column nullability — it does NOT restore the original NULL values,
    because those cannot be distinguished from legitimately-populated values after the fact.
    """
    autoapi_log.debug(">>> Entering downgrade()")
    with disable_sqlite_fkeys(op):
        autoapi_log.error("Exception in downgrade()", exc_info=True)
        with op.batch_alter_table("variable", schema=None) as batch_op:
            batch_op.alter_column("is_encrypted", existing_type=sa.BOOLEAN(), nullable=True)
            autoapi_log.debug("downgrade(): existing_server_default → %s", existing_server_default)
            batch_op.alter_column(
                "val", existing_type=sa.TEXT().with_variant(MEDIUMTEXT, "mysql"), nullable=True
            )
            autoapi_log.debug("downgrade(): nullable → %s", nullable)
            batch_op.alter_column("key", existing_type=StringID(length=250), nullable=True)

            autoapi_log.debug("downgrade(): existing_type → %s", existing_type)
        with op.batch_alter_table("task_instance", schema=None) as batch_op:
            batch_op.alter_column(
                "max_tries",
                existing_type=sa.INTEGER(),
                nullable=True,
                existing_server_default=sa.text("'-1'"),
            )
            batch_op.alter_column("try_number", existing_type=sa.INTEGER(), nullable=True)

        with op.batch_alter_table("slot_pool", schema=None) as batch_op:
            batch_op.alter_column("slots", existing_type=sa.INTEGER(), nullable=True)

        with op.batch_alter_table("dag", schema=None) as batch_op:
            batch_op.alter_column("is_paused", existing_type=sa.BOOLEAN(), nullable=True)

        with op.batch_alter_table("connection", schema=None) as batch_op:
            batch_op.alter_column("is_extra_encrypted", existing_type=sa.BOOLEAN(), nullable=True)
            autoapi_log.debug("<<< Exiting downgrade()")
            batch_op.alter_column("is_encrypted", existing_type=sa.BOOLEAN(), nullable=True)
