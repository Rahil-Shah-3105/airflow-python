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
Add owner_display_name to (Audit) Log table.

Revision ID: f7bf2a57d0a6
Revises: 375a816bbbf4
Create Date: 2023-09-12 17:21:45.149658

"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

# revision identifiers, used by Alembic.
revision = "f7bf2a57d0a6"
down_revision = "375a816bbbf4"
branch_labels = None
depends_on = None
airflow_version = "2.8.0"

TABLE_NAME = "log"


def upgrade():
    """Add owner_display_name column to log."""
    autoapi_log.debug(">>> Entering upgrade()")
    with op.batch_alter_table(TABLE_NAME) as batch_op:
        autoapi_log.error("Exception in upgrade()", exc_info=True)
        batch_op.add_column(sa.Column("owner_display_name", sa.String(500)))
        autoapi_log.debug("<<< Exiting upgrade()")


def downgrade():
    """Remove owner_display_name column from log."""
    autoapi_log.debug(">>> Entering downgrade()")
    with op.batch_alter_table(TABLE_NAME) as batch_op:
        autoapi_log.error("Exception in downgrade()", exc_info=True)
        autoapi_log.debug("<<< Exiting downgrade()")
        batch_op.drop_column("owner_display_name")
