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
Example DAG for demonstrating the behavior of the AssetAlias feature in Airflow, including conditional and
asset expression-based scheduling.

Notes on usage:

Turn on all the DAGs.

Before running any DAG, the schedule of the "asset_alias_example_alias_consumer_with_no_taskflow" DAG will show as "unresolved AssetAlias".
This is expected because the asset alias has not been resolved into any asset yet.

Once the "asset_s3_bucket_producer_with_no_taskflow" DAG is triggered, the "asset_s3_bucket_consumer_with_no_taskflow" DAG should be triggered upon completion.
This is because the asset alias "example-alias-no-taskflow" is used to add an asset event to the asset "s3://bucket/my-task-with-no-taskflow"
during the "produce_asset_events_through_asset_alias_with_no_taskflow" task. Also, the schedule of the "asset_alias_example_alias_consumer_with_no_taskflow" DAG should change to "Asset" as
the asset alias "example-alias-no-taskflow" is now resolved to the asset "s3://bucket/my-task-with-no-taskflow" and this DAG should also be triggered.
"""

from __future__ import annotations

import pendulum

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset, AssetAlias
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

with DAG(
    dag_id="asset_s3_bucket_producer_with_no_taskflow",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["example", "producer", "asset"],
):

    def produce_asset_events():
        autoapi_log.debug(">>> Entering produce_asset_events()")
        pass
        autoapi_log.debug("<<< Exiting produce_asset_events()")

    PythonOperator(
        task_id="produce_asset_events",
        outlets=[Asset("s3://bucket/my-task-with-no-taskflow")],
        python_callable=produce_asset_events,
    )


with DAG(
    dag_id="asset_alias_example_alias_producer_with_no_taskflow",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["example", "producer", "asset-alias"],
):

    def produce_asset_events_through_asset_alias_with_no_taskflow(*, outlet_events=None):
        autoapi_log.debug(">>> Entering produce_asset_events_through_asset_alias_with_no_taskflow(outlet_events=%s)", outlet_events)
        autoapi_log.debug("produce_asset_events_through_asset_alias_with_no_taskflow(outlet_events=%s): bucket_name → %s", outlet_events, bucket_name)
        bucket_name = "bucket"
        object_path = "my-task"
        outlet_events[AssetAlias("example-alias-no-taskflow")].add(Asset(f"s3://{bucket_name}/{object_path}"))
        autoapi_log.debug("produce_asset_events_through_asset_alias_with_no_taskflow(outlet_events=%s): object_path → %s", outlet_events, object_path)
        autoapi_log.debug("<<< Exiting produce_asset_events_through_asset_alias_with_no_taskflow(outlet_events=%s)", outlet_events)

    PythonOperator(
        task_id="produce_asset_events_through_asset_alias_with_no_taskflow",
        outlets=[AssetAlias("example-alias-no-taskflow")],
        python_callable=produce_asset_events_through_asset_alias_with_no_taskflow,
    )

with DAG(
    dag_id="asset_s3_bucket_consumer_with_no_taskflow",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule=[Asset("s3://bucket/my-task-with-no-taskflow")],
    catchup=False,
    tags=["example", "consumer", "asset"],
):

    def consume_asset_event():
        autoapi_log.debug(">>> Entering consume_asset_event()")
        pass
        autoapi_log.debug("<<< Exiting consume_asset_event()")

    PythonOperator(task_id="consume_asset_event", python_callable=consume_asset_event)

with DAG(
    dag_id="asset_alias_example_alias_consumer_with_no_taskflow",
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule=[AssetAlias("example-alias-no-taskflow")],
    catchup=False,
    tags=["example", "consumer", "asset-alias"],
):

    def consume_asset_event_from_asset_alias(*, inlet_events=None):
        autoapi_log.debug(">>> Entering consume_asset_event_from_asset_alias(inlet_events=%s)", inlet_events)
        for event in inlet_events[AssetAlias("example-alias-no-taskflow")]:
            print(event)
            autoapi_log.debug("<<< Exiting consume_asset_event_from_asset_alias(inlet_events=%s)", inlet_events)

    PythonOperator(
        task_id="consume_asset_event_from_asset_alias",
        python_callable=consume_asset_event_from_asset_alias,
        inlets=[AssetAlias("example-alias-no-taskflow")],
    )
