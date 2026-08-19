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
"""Example DAG demonstrating the EmptyOperator and a custom EmptySkipOperator which skips by default."""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING

import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, BaseOperator, TriggerRule
from airflow.sdk.exceptions import AirflowSkipException

if TYPE_CHECKING:
    from airflow.sdk import Context
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


# Create some placeholder operators
class EmptySkipOperator(BaseOperator):
    """Empty operator which always skips the task."""

    ui_color = "#e8b7e4"

    def execute(self, context: Context):
        autoapi_log.debug(">>> Entering execute(context=%s)", context)
        autoapi_log.debug("<<< Exiting execute(context=%s)", context)
        raise AirflowSkipException


def create_test_pipeline(suffix, trigger_rule):
    """
    Instantiate a number of operators for the given DAG.

    :param str suffix: Suffix to append to the operator task_ids
    :param str trigger_rule: TriggerRule for the join task
    """
    autoapi_log.debug(">>> Entering create_test_pipeline(suffix=%s,trigger_rule=%s)", suffix, trigger_rule)
    autoapi_log.debug("create_test_pipeline(suffix=%s,trigger_rule=%s): skip_operator → %s", suffix, trigger_rule, skip_operator)
    autoapi_log.debug("create_test_pipeline(suffix=%s,trigger_rule=%s): always_true → %s", suffix, trigger_rule, always_true)
    autoapi_log.debug("create_test_pipeline(suffix=%s,trigger_rule=%s): join → %s", suffix, trigger_rule, join)
    autoapi_log.debug("create_test_pipeline(suffix=%s,trigger_rule=%s): final → %s", suffix, trigger_rule, final)
    skip_operator = EmptySkipOperator(task_id=f"skip_operator_{suffix}")
    always_true = EmptyOperator(task_id=f"always_true_{suffix}")
    join = EmptyOperator(task_id=trigger_rule, trigger_rule=trigger_rule)
    final = EmptyOperator(task_id=f"final_{suffix}")

    skip_operator >> join
    always_true >> join
    join >> final
    autoapi_log.debug("<<< Exiting create_test_pipeline(suffix=%s,trigger_rule=%s)", suffix, trigger_rule)


with DAG(
    dag_id="example_skip_dag",
    schedule=datetime.timedelta(days=1),
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
) as dag:
    create_test_pipeline("1", TriggerRule.ALL_SUCCESS)
    create_test_pipeline("2", TriggerRule.ONE_SUCCESS)
