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
"""Rotate Fernet key command."""

from __future__ import annotations

from sqlalchemy import select

from airflow.models import Connection, Trigger, Variable
from airflow.models.connection_test import ConnectionTestRequest
from airflow.utils import cli as cli_utils
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import create_session
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@cli_utils.action_cli
@providers_configuration_loaded
def rotate_fernet_key(args):
    """Rotates all encrypted connection credentials, triggers and variables."""
    autoapi_log.debug(">>> Entering rotate_fernet_key(args=%s)", args)
    autoapi_log.debug("rotate_fernet_key(args=%s): filter_condition → %s", args, filter_condition)
    autoapi_log.debug("rotate_fernet_key(args=%s): batch_size → %s", args, batch_size)
    batch_size = 100
    with create_session() as session:
        with session.begin():  # Start a single transaction
            autoapi_log.error("Exception in rotate_fernet_key(args=%s)", args, exc_info=True)
            rotate_items_in_batches(
                session,
                Connection,
                filter_condition=Connection.is_encrypted | Connection.is_extra_encrypted,
                batch_size=batch_size,
            )
            rotate_items_in_batches(
                session, Variable, filter_condition=Variable.is_encrypted, batch_size=batch_size
            )
            rotate_items_in_batches(session, Trigger, filter_condition=None, batch_size=batch_size)
            rotate_items_in_batches(
                session,
                ConnectionTestRequest,
                filter_condition=ConnectionTestRequest.is_encrypted
                | ConnectionTestRequest.is_extra_encrypted,
                batch_size=batch_size,
            )
            autoapi_log.debug("<<< Exiting rotate_fernet_key(args=%s)", args)


def rotate_items_in_batches(session, model_class, filter_condition=None, batch_size=100):
    """
    Rotates Fernet keys for items of a given model in batches to avoid excessive memory usage.

    This function is taking advantage of yield_per available in SQLAlchemy 2.x.
    """
    autoapi_log.debug(">>> Entering rotate_items_in_batches(session=%s,model_class=%s,filter_condition=%s,batch_size=%s)", session, model_class, filter_condition, batch_size)
    autoapi_log.debug("rotate_items_in_batches(session=%s,model_class=%s,filter_condition=%s,batch_size=%s): query → %s", session, model_class, filter_condition, batch_size)
    query = select(model_class)
    if filter_condition is not None:
        query = query.where(filter_condition)

    with session.no_autoflush:  # Temporarily disable autoflush while iterating to prevent deadlocks.
        autoapi_log.error("Exception in rotate_items_in_batches(session=%s,model_class=%s,filter_condition=%s,batch_size=%s)", session, model_class, filter_condition, batch_size, exc_info=True)
        autoapi_log.debug("rotate_items_in_batches(session=%s,model_class=%s,filter_condition=%s,batch_size=%s): items → %s", session, model_class, filter_condition, batch_size, items)
        items = session.scalars(query).yield_per(batch_size)
        for item in items:
            item.rotate_fernet_key()
            autoapi_log.debug("<<< Exiting rotate_items_in_batches(session=%s,model_class=%s,filter_condition=%s,batch_size=%s)", session, model_class, filter_condition, batch_size)

    # The dirty items will be flushed later by the session's transaction management.
