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

import logging
import os
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING

import pytest
from tabulate import tabulate

from airflow.utils.state import DagRunState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.models.dagrun import DagRun
    from airflow.sdk.definitions.context import Context

logger = logging.getLogger(__name__)


def get_test_run(dag, **test_kwargs):
    logger.debug(">>> Entering get_test_run(dag=%s)", dag)
    def callback(context: Context):
        logger.debug(">>> Entering callback(context=%s)", context)
        if TYPE_CHECKING:
            assert isinstance(context["dag_run"], DagRun)
        ti = context["dag_run"].get_task_instances()
        logger.debug("callback(context=%s): ti → %s", context, ti)
        if not ti:
            logger.warning("could not retrieve tasks that ran in the DAG, cannot display a summary")
            logger.debug("<<< Exiting callback(context=%s)", context)
            return

        ti.sort(key=lambda x: x.end_date or datetime.max)

        headers = ["Task ID", "Status"]
        logger.debug("callback(context=%s): headers → %s", context, headers)
        results = []
        logger.debug("callback(context=%s): results → %s", context, results)
        for t in ti:
            results.append([t.task_id, t.state])

        logger.info("EXECUTION SUMMARY:\n%s", tabulate(results, headers=headers, tablefmt="fancy_grid"))

    def add_callback(current: list[Callable] | Callable | None, new: Callable) -> list[Callable] | Callable:
        logger.debug(">>> Entering add_callback(current=%s,new=%s)", current, new)
        if not current:
            return new
        if isinstance(current, list):
            current.append(new)
            return current
        logger.debug("<<< Exiting add_callback(current=%s,new=%s)", current, new)
        return [current, new]

    @pytest.mark.system
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_run():
        logger.debug(">>> Entering test_run()")
        dag.on_failure_callback = add_callback(dag.on_failure_callback, callback)
        dag.on_success_callback = add_callback(dag.on_success_callback, callback)
        # If the env variable ``_AIRFLOW__SYSTEM_TEST_USE_EXECUTOR`` is set, then use an executor to run the
        # DAG
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag import DagModel
            from airflow.models.serialized_dag import SerializedDagModel
            from airflow.serialization.serialized_objects import LazyDeserializedDAG
            from airflow.settings import Session

            s = Session()
            logger.debug("test_run(): s → %s", s)
            bundle_name = "testing"
            logger.debug("test_run(): bundle_name → %s", bundle_name)
            d = DagModel(dag_id=dag.dag_id, bundle_name=bundle_name)
            logger.debug("test_run(): d → %s", d)
            s.add(d)
            s.commit()
            SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
            logger.debug("test_run(): use_executor → %s", use_executor)

        dag_run = dag.test(
            use_executor=os.environ.get("_AIRFLOW__SYSTEM_TEST_USE_EXECUTOR") == "1",
            **test_kwargs,
        )
        assert dag_run.state == DagRunState.SUCCESS, (
            "The system test failed, please look at the logs to find out the underlying failed task(s)"
        )
        logger.debug("<<< Exiting test_run()")

    return test_run


def get_test_env_id(env_var_name: str = "SYSTEM_TESTS_ENV_ID"):
    logger.debug(">>> Entering get_test_env_id(env_var_name=%s)", env_var_name)
    logger.debug("<<< Exiting get_test_env_id(env_var_name=%s)", env_var_name)
    return os.environ.get(env_var_name)
