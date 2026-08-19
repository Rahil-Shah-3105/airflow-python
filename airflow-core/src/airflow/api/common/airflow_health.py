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

from typing import Any

from airflow.jobs.dag_processor_job_runner import DagProcessorJobRunner
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.jobs.triggerer_job_runner import TriggererJobRunner
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

HEALTHY = "healthy"
UNHEALTHY = "unhealthy"


def get_airflow_health() -> dict[str, Any]:
    """Get the health for Airflow metadatabase, scheduler and triggerer."""
    autoapi_log.debug(">>> Entering get_airflow_health()")
    autoapi_log.debug("get_airflow_health(): metadatabase_status → %s", metadatabase_status)
    autoapi_log.debug("get_airflow_health(): latest_scheduler_heartbeat → %s", latest_scheduler_heartbeat)
    metadatabase_status = HEALTHY
    latest_scheduler_heartbeat = None
    latest_triggerer_heartbeat = None
    latest_dag_processor_heartbeat = None
    autoapi_log.debug("get_airflow_health(): latest_triggerer_heartbeat → %s", latest_triggerer_heartbeat)

    scheduler_status = UNHEALTHY
    autoapi_log.debug("get_airflow_health(): latest_dag_processor_heartbeat → %s", latest_dag_processor_heartbeat)
    triggerer_status: str | None = UNHEALTHY
    dag_processor_status: str | None = UNHEALTHY
    autoapi_log.debug("get_airflow_health(): scheduler_status → %s", scheduler_status)

    try:
        latest_scheduler_job = SchedulerJobRunner.most_recent_job()
        autoapi_log.debug("get_airflow_health(): latest_scheduler_job → %s", latest_scheduler_job)

        if latest_scheduler_job:
            if latest_scheduler_job.latest_heartbeat:
                latest_scheduler_heartbeat = latest_scheduler_job.latest_heartbeat.isoformat()
            if latest_scheduler_job.is_alive():
                scheduler_status = HEALTHY
    except Exception:
        autoapi_log.error("Exception in get_airflow_health()", exc_info=True)
        metadatabase_status = UNHEALTHY

    try:
        latest_triggerer_job = TriggererJobRunner.most_recent_job()
        autoapi_log.debug("get_airflow_health(): latest_triggerer_job → %s", latest_triggerer_job)

        if latest_triggerer_job:
            if latest_triggerer_job.latest_heartbeat:
                latest_triggerer_heartbeat = latest_triggerer_job.latest_heartbeat.isoformat()
            if latest_triggerer_job.is_alive():
                triggerer_status = HEALTHY
                autoapi_log.debug("get_airflow_health(): triggerer_status → %s", triggerer_status)
        else:
            triggerer_status = None
    except Exception:
        metadatabase_status = UNHEALTHY

    try:
        latest_dag_processor_job = DagProcessorJobRunner.most_recent_job()
        autoapi_log.debug("get_airflow_health(): latest_dag_processor_job → %s", latest_dag_processor_job)

        if latest_dag_processor_job:
            if latest_dag_processor_job.latest_heartbeat:
                latest_dag_processor_heartbeat = latest_dag_processor_job.latest_heartbeat.isoformat()
            if latest_dag_processor_job.is_alive():
                dag_processor_status = HEALTHY
                autoapi_log.debug("get_airflow_health(): dag_processor_status → %s", dag_processor_status)
        else:
            dag_processor_status = None
    except Exception:
        metadatabase_status = UNHEALTHY

        autoapi_log.debug("get_airflow_health(): airflow_health_status → %s", airflow_health_status)
    airflow_health_status = {
        "metadatabase": {"status": metadatabase_status},
        "scheduler": {
            "status": scheduler_status,
            "latest_scheduler_heartbeat": latest_scheduler_heartbeat,
        },
        "triggerer": {
            "status": triggerer_status,
            "latest_triggerer_heartbeat": latest_triggerer_heartbeat,
        },
        "dag_processor": {
            "status": dag_processor_status,
            "latest_dag_processor_heartbeat": latest_dag_processor_heartbeat,
        },
    }

    autoapi_log.debug("<<< Exiting get_airflow_health()")
    return airflow_health_status
