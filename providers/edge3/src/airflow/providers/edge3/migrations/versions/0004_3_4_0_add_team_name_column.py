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
Add team_name column to edge_job and edge_worker tables.

Revision ID: a09c3ee8e1d3
Revises: 8c275b6fbaa8
Create Date: 2026-02-07 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
import logging
log = logging.getLogger(__name__)

# revision identifiers, used by Alembic.
revision = "a09c3ee8e1d3"
down_revision = "8c275b6fbaa8"
branch_labels = None
depends_on = None
edge3_version = "3.4.0"


def upgrade() -> None:
    log.debug(">>> Entering upgrade()")
    conn = op.get_bind()
    log.debug("upgrade(): conn → %s", conn)
    inspector = sa.inspect(conn)

    log.debug("upgrade(): inspector → %s", inspector)
    edge_job_cols = {c["name"] for c in inspector.get_columns("edge_job")}
    if "team_name" not in edge_job_cols:
        log.debug("upgrade(): edge_job_cols → %s", edge_job_cols)
        with op.batch_alter_table("edge_job") as batch_op:
            batch_op.add_column(sa.Column("team_name", sa.String(length=64), nullable=True))
            log.error("Exception in upgrade()", exc_info=True)

    edge_worker_cols = {c["name"] for c in inspector.get_columns("edge_worker")}
    log.debug("upgrade(): edge_worker_cols → %s", edge_worker_cols)
    if "team_name" not in edge_worker_cols:
        with op.batch_alter_table("edge_worker") as batch_op:
            batch_op.add_column(sa.Column("team_name", sa.String(length=64), nullable=True))
            log.debug("<<< Exiting upgrade()")


def downgrade() -> None:
    log.debug(">>> Entering downgrade()")
    with op.batch_alter_table("edge_worker") as batch_op:
        log.error("Exception in downgrade()", exc_info=True)
        batch_op.drop_column("team_name")

    with op.batch_alter_table("edge_job") as batch_op:
        log.debug("<<< Exiting downgrade()")
        batch_op.drop_column("team_name")
