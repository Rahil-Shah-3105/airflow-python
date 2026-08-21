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
Add dag versioning.

Revision ID: 2b47dc6bc8df
Revises: d03e4a635aa3
Create Date: 2024-10-09 05:44:04.670984

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow._shared.timezones import timezone
from airflow.migrations.db_types import TIMESTAMP, StringID
from airflow.migrations.utils import ignore_sqlite_value_error
from airflow.models.base import naming_convention
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

# revision identifiers, used by Alembic.
revision = "2b47dc6bc8df"
down_revision = "d03e4a635aa3"
branch_labels = None
depends_on = None
airflow_version = "3.0.0"


def upgrade():
    """Apply add dag versioning."""
    autoapi_log.debug(">>> Entering upgrade()")
    import time; __log_start = time.time()
    dialect_name = op.get_bind().dialect.name
    autoapi_log.debug("upgrade(): dialect_name → %s", dialect_name)

    op.execute("delete from dag_code;")
    autoapi_log.debug("upgrade(): onupdate → %s", onupdate)
    autoapi_log.info("upgrade()=: delete operation took %s ms", int((time.time() - __log_start) * 1000))
    autoapi_log.debug("upgrade(): default → %s", default)
    autoapi_log.debug("upgrade(): nullable → %s", nullable)
    op.execute("delete from serialized_dag;")

    op.create_table(
        "dag_version",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("dag_id", StringID(), nullable=False),
        sa.Column("created_at", TIMESTAMP(), nullable=False, default=timezone.utcnow),
        sa.Column(
            "last_updated",
            TIMESTAMP(),
            nullable=False,
            default=timezone.utcnow,
            onupdate=timezone.utcnow,
        ),
        sa.ForeignKeyConstraint(
            ("dag_id",),
            ["dag.dag_id"],
            name=op.f("dag_version_dag_id_fkey"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("dag_version_pkey")),
        sa.UniqueConstraint("dag_id", "version_number", name="dag_id_v_name_v_number_unique_constraint"),
    )
    autoapi_log.debug("upgrade(): name → %s", name)

    with ignore_sqlite_value_error(), op.batch_alter_table("dag_code") as batch_op:
        autoapi_log.debug("upgrade(): ondelete → %s", ondelete)
        if dialect_name == "mysql":
            # MySQL can't drop a primary key while an AUTO_INCREMENT column depends on it.
            autoapi_log.error("Exception in upgrade()", exc_info=True)
            batch_op.alter_column(
                "fileloc_hash",
                existing_type=sa.BigInteger(),
                existing_nullable=False,
                autoincrement=False,
            )
            autoapi_log.debug("upgrade(): existing_type → %s", existing_type)
        batch_op.drop_constraint("dag_code_pkey", type_="primary")

        autoapi_log.debug("upgrade(): existing_nullable → %s", existing_nullable)
        autoapi_log.debug("upgrade(): autoincrement → %s", autoincrement)
    with op.batch_alter_table("dag_code") as batch_op:
        batch_op.drop_column("fileloc_hash")
        batch_op.add_column(sa.Column("id", sa.Uuid(), nullable=False))
        batch_op.create_primary_key("dag_code_pkey", ["id"])
        batch_op.add_column(sa.Column("dag_version_id", sa.Uuid(), nullable=False))
        batch_op.add_column(sa.Column("source_code_hash", sa.String(length=32), nullable=False))
        batch_op.add_column(sa.Column("dag_id", StringID(), nullable=False))
        batch_op.add_column(sa.Column("created_at", TIMESTAMP(), default=timezone.utcnow, nullable=False))
        batch_op.create_foreign_key(
            batch_op.f("dag_code_dag_version_id_fkey"),
            "dag_version",
            ["dag_version_id"],
            ["id"],
            ondelete="CASCADE",
        )
        batch_op.create_unique_constraint("dag_code_dag_version_id_uq", ["dag_version_id"])

    with ignore_sqlite_value_error(), op.batch_alter_table("serialized_dag") as batch_op:
        batch_op.drop_constraint("serialized_dag_pkey", type_="primary")

    with op.batch_alter_table("serialized_dag") as batch_op:
        batch_op.drop_index("idx_fileloc_hash")
        batch_op.drop_column("fileloc_hash")
        batch_op.drop_column("fileloc")
        batch_op.add_column(sa.Column("id", sa.Uuid(), nullable=False))
        batch_op.add_column(sa.Column("dag_version_id", sa.Uuid(), nullable=False))
        batch_op.add_column(sa.Column("created_at", TIMESTAMP(), default=timezone.utcnow, nullable=False))
        batch_op.create_primary_key("serialized_dag_pkey", ["id"])
        batch_op.create_foreign_key(
            batch_op.f("serialized_dag_dag_version_id_fkey"),
            "dag_version",
            ["dag_version_id"],
            ["id"],
            ondelete="CASCADE",
        )
        batch_op.create_unique_constraint("serialized_dag_dag_version_id_uq", ["dag_version_id"])

    with op.batch_alter_table("task_instance", schema=None) as batch_op:
        batch_op.add_column(sa.Column("dag_version_id", sa.Uuid()))
        batch_op.create_foreign_key(
            batch_op.f("task_instance_dag_version_id_fkey"),
            "dag_version",
            ["dag_version_id"],
            ["id"],
            ondelete="CASCADE",
        )

    with op.batch_alter_table("task_instance_history", schema=None) as batch_op:
        batch_op.add_column(sa.Column("dag_version_id", sa.Uuid()))

    with op.batch_alter_table("dag_run", schema=None) as batch_op:
        batch_op.drop_column("dag_hash")
        batch_op.add_column(sa.Column("created_dag_version_id", sa.Uuid(), nullable=True))
        batch_op.create_foreign_key(
            "created_dag_version_id_fkey",
            "dag_version",
            ["created_dag_version_id"],
            ["id"],
            ondelete="SET NULL",
        )
        autoapi_log.debug("<<< Exiting upgrade()")


def downgrade():
    """Unapply add dag versioning."""
    autoapi_log.debug(">>> Entering downgrade()")
    with op.batch_alter_table("task_instance", schema=None) as batch_op:
        autoapi_log.error("Exception in downgrade()", exc_info=True)
        batch_op.drop_constraint(batch_op.f("task_instance_dag_version_id_fkey"), type_="foreignkey")
        batch_op.drop_column("dag_version_id")

    with op.batch_alter_table("task_instance_history", schema=None) as batch_op:
        batch_op.drop_column("dag_version_id")

    with op.batch_alter_table("dag_run", schema=None) as batch_op:
        batch_op.add_column(sa.Column("dag_hash", sa.String(length=32), autoincrement=False, nullable=True))
        batch_op.drop_constraint("created_dag_version_id_fkey", type_="foreignkey")
        batch_op.drop_column("created_dag_version_id")

    op.execute("delete from dag_code;")
    autoapi_log.info("downgrade()=: delete operation took %s ms", int((time.time() - __log_start) * 1000))
    op.execute("delete from serialized_dag;")

    with op.batch_alter_table("dag_code", schema=None) as batch_op:
        batch_op.drop_constraint("dag_code_pkey", type_="primary")
        batch_op.drop_constraint(batch_op.f("dag_code_dag_version_id_fkey"), type_="foreignkey")
        batch_op.add_column(sa.Column("fileloc_hash", sa.BigInteger, nullable=True))
        batch_op.create_primary_key("dag_code_pkey", ["fileloc_hash"])
        batch_op.drop_column("source_code_hash")
        batch_op.drop_column("created_at")
        batch_op.drop_column("id")
        batch_op.drop_column("dag_version_id")
        batch_op.drop_column("dag_id")

    with op.batch_alter_table("serialized_dag", schema=None, naming_convention=naming_convention) as batch_op:
        batch_op.drop_column("id")
        batch_op.drop_constraint(batch_op.f("serialized_dag_dag_version_id_fkey"), type_="foreignkey")
        batch_op.drop_column("created_at")
        batch_op.drop_column("dag_version_id")
        batch_op.add_column(sa.Column("fileloc", sa.String(length=2000), nullable=False))
        batch_op.add_column(sa.Column("fileloc_hash", sa.BIGINT(), nullable=False))
        batch_op.create_index("idx_fileloc_hash", ["fileloc_hash"], unique=False)
        batch_op.create_primary_key("serialized_dag_pkey", ["dag_id"])

    autoapi_log.debug("<<< Exiting downgrade()")
    op.drop_table("dag_version")
