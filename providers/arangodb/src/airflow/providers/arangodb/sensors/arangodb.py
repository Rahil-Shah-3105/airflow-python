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
from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from airflow.providers.arangodb.hooks.arangodb import ArangoDBHook
from airflow.providers.common.compat.sdk import BaseSensorOperator

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    import logging
logger = logging.getLogger(__name__)


class AQLSensor(BaseSensorOperator):
    """
    Checks for the existence of a document which matches the given query in ArangoDB.

    :param collection: Target DB collection.
    :param query: The query to poke, or you can provide .sql file having the query
    :param arangodb_conn_id: The :ref:`ArangoDB connection id <howto/connection:arangodb>` to use
        when connecting to ArangoDB.
    :param arangodb_db: Target ArangoDB name.
    """

    template_fields: Sequence[str] = ("query",)
    template_ext: Sequence[str] = (".sql",)
    template_fields_renderers = {"query": "sql"}

    def __init__(self, *, query: str, arangodb_conn_id: str = "arangodb_default", **kwargs) -> None:
        super().__init__(**kwargs)
        logger.debug(">>> Entering __init__(query=%s,arangodb_conn_id=%s)", arangodb_conn_id)
        self.arangodb_conn_id = arangodb_conn_id
        logger.debug("__init__(self=%s,query=%s,arangodb_conn_id=%s): self.arangodb_conn_id → %s", self, arangodb_conn_id, self.arangodb_conn_id)
        self.query = query
        logger.debug("__init__(self=%s,query=%s,arangodb_conn_id=%s): self.query → %s", self, arangodb_conn_id, self.query)
        logger.debug("<<< Exiting __init__(query=%s,arangodb_conn_id=%s)", query, arangodb_conn_id)

    def poke(self, context: Context) -> bool:
        logger.debug(">>> Entering poke(context=%s)", context)
        self.log.info("Sensor running the following query: %s", self.query)
        hook = ArangoDBHook(self.arangodb_conn_id)
        logger.debug("poke(self=%s,context=%s): hook → %s", self, context, hook)
        records = hook.query(self.query, count=True).count()
        logger.debug("poke(self=%s,context=%s): records → %s", self, context, records)
        self.log.info("Total records found: %d", records)
        logger.debug("<<< Exiting poke(context=%s)", context)
        return records != 0
