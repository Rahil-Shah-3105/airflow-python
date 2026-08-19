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
"""Local client API."""

from __future__ import annotations

import httpx

from airflow.api.common import delete_dag, trigger_dag
from airflow.exceptions import AirflowBadRequest, PoolNotFound
from airflow.models.pool import Pool
from airflow.utils.types import DagRunTriggeredByType
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class Client:
    """Local API client implementation."""

    def __init__(self, auth=None, session: httpx.Client | None = None):
        autoapi_log.debug(">>> Entering __init__(auth=%s,session=%s)", auth, session)
        self._session: httpx.Client = session or httpx.Client()
        if auth:
            self._session.auth = auth
            autoapi_log.debug("<<< Exiting __init__(auth=%s,session=%s)", auth, session)

    def trigger_dag(
        self,
        dag_id,
        run_id=None,
        conf=None,
        logical_date=None,
        triggering_user_name=None,
        replace_microseconds=True,
    ) -> dict | None:
        dag_run = trigger_dag.trigger_dag(
            dag_id=dag_id,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=triggering_user_name,
            run_id=run_id,
            conf=conf,
            logical_date=logical_date,
            replace_microseconds=replace_microseconds,
        )
        if dag_run:
            return {
                "conf": dag_run.conf,
                "dag_id": dag_run.dag_id,
                "dag_run_id": dag_run.run_id,
                "data_interval_start": dag_run.data_interval_start,
                "data_interval_end": dag_run.data_interval_end,
                "end_date": dag_run.end_date,
                "last_scheduling_decision": dag_run.last_scheduling_decision,
                "logical_date": dag_run.logical_date,
                "run_type": dag_run.run_type,
                "start_date": dag_run.start_date,
                "state": dag_run.state,
                "triggering_user_name": dag_run.triggering_user_name,
            }
        return dag_run

    def delete_dag(self, dag_id):
        autoapi_log.debug(">>> Entering delete_dag(dag_id=%s)", dag_id)
        autoapi_log.debug("delete_dag(self=%s,dag_id=%s): count → %s", self, dag_id, count)
        autoapi_log.debug("delete_dag(dag_id=%s): count → %s", dag_id, count)
        count = delete_dag.delete_dag(dag_id)
        autoapi_log.debug("<<< Exiting delete_dag(dag_id=%s)", dag_id)
        return f"Removed {count} record(s)"

    def get_pool(self, name):
        autoapi_log.debug(">>> Entering get_pool(name=%s)", name)
        autoapi_log.debug("get_pool(self=%s,name=%s): pool → %s", self, name, pool)
        autoapi_log.debug("get_pool(name=%s): pool → %s", name, pool)
        pool = Pool.get_pool(pool_name=name)
        if not pool:
            raise PoolNotFound(f"Pool {name} not found")
        autoapi_log.debug("<<< Exiting get_pool(name=%s)", name)
        return pool.pool, pool.slots, pool.description, pool.include_deferred, pool.team_name

    def get_pools(self):
        autoapi_log.debug(">>> Entering get_pools()")
        autoapi_log.debug("<<< Exiting get_pools()")
        return [(p.pool, p.slots, p.description, p.include_deferred, p.team_name) for p in Pool.get_pools()]

    def create_pool(self, name, slots, description, include_deferred, team_name=None):
        autoapi_log.debug(">>> Entering create_pool(name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s)", name, slots, description, include_deferred, team_name)
        if not (name and name.strip()):
            raise AirflowBadRequest("Pool name shouldn't be empty")
        pool_name_length = Pool.pool.property.columns[0].type.length
        autoapi_log.debug("create_pool(self=%s,name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s): pool_name_length → %s", self, name, slots, description, include_deferred, team_name, pool_name_length)
        if len(name) > pool_name_length:
            raise AirflowBadRequest(f"Pool name cannot be more than {pool_name_length} characters")
        try:
            slots = int(slots)
            autoapi_log.debug("create_pool(name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s): name → %s", name, slots, description, include_deferred, team_name, name)
            autoapi_log.debug("create_pool(self=%s,name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s): pool → %s", self, name, slots, description, include_deferred, team_name, pool)
        except ValueError:
            autoapi_log.error("Exception in create_pool(name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s)", name, slots, description, include_deferred, team_name, exc_info=True)
            raise AirflowBadRequest(f"Invalid value for `slots`: {slots}")
        pool = Pool.create_or_update_pool(
            name=name,
            slots=slots,
            description=description,
            include_deferred=include_deferred,
            team_name=team_name,
        )
        autoapi_log.debug("<<< Exiting create_pool(name=%s,slots=%s,description=%s,include_deferred=%s,team_name=%s)", name, slots, description, include_deferred, team_name)
        return pool.pool, pool.slots, pool.description, pool.team_name

    def delete_pool(self, name):
        autoapi_log.debug(">>> Entering delete_pool(name=%s)", name)
        autoapi_log.debug("delete_pool(self=%s,name=%s): pool → %s", self, name, pool)
        pool = Pool.delete_pool(name=name)
        autoapi_log.debug("<<< Exiting delete_pool(name=%s)", name)
        autoapi_log.debug("delete_pool(name=%s): pool → %s", name, pool)
        return pool.pool, pool.slots, pool.description
