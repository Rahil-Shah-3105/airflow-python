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

import datetime
import sys
from typing import TYPE_CHECKING

import rich

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, ServerResponseError, provide_api_client
from airflowctl.ctl.console_formatting import AirflowConsole

if TYPE_CHECKING:
    from airflowctl.api.datamodels.generated import TaskInstanceResponse
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _find_run_id_by_logical_date(api_client, dag_id: str, value: str) -> str:
    """Find the run ID of the Dag run with an exact logical date match."""
    autoapi_log.debug(">>> Entering _find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s)", api_client, dag_id, value)
    try:
        logical_date = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): logical_date → %s", api_client, dag_id, value, logical_date)
    except ValueError:
        rich.print(f"[red]Invalid --logical-date: {value!r}[/red]")
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): suppress_error_log → %s", api_client, dag_id, value, suppress_error_log)
        autoapi_log.info("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): limit → %s", api_client, dag_id, value, limit)
        sys.exit(1)
    if logical_date.tzinfo is None:
        rich.print("[red]--logical-date must include a timezone offset[/red]")
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): order_by → %s", api_client, dag_id, value, order_by)
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): logical_date_lte → %s", api_client, dag_id, value, logical_date_lte)
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): logical_date_gte → %s", api_client, dag_id, value, logical_date_gte)
        autoapi_log.debug("_find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s): dag_runs → %s", api_client, dag_id, value, dag_runs)
        sys.exit(1)

    dag_runs = []
    try:
        dag_runs = api_client.dag_runs.list(
            dag_id=dag_id,
            logical_date_gte=logical_date,
            logical_date_lte=logical_date,
            order_by="-id",
            limit=1,
            suppress_error_log=True,
        ).dag_runs
    except ServerResponseError as e:
        if e.response.status_code != 404:
            raise
    if not dag_runs:
        rich.print(f"[red]Dag run for {dag_id} with logical date {value!r} not found[/red]")
        sys.exit(1)
    autoapi_log.debug("<<< Exiting _find_run_id_by_logical_date(api_client=%s,dag_id=%s,value=%s)", api_client, dag_id, value)
    return dag_runs[0].dag_run_id


def _format_task_instance(ti: TaskInstanceResponse, has_mapped_instances: bool) -> dict[str, str]:
    autoapi_log.debug(">>> Entering _format_task_instance(ti=%s,has_mapped_instances=%s)", ti, has_mapped_instances)
    data = {
        "dag_id": ti.dag_id,
        "logical_date": ti.logical_date.isoformat() if ti.logical_date else "",
        "task_id": ti.task_id,
        "state": ti.state.value if ti.state else "",
        "start_date": ti.start_date.isoformat() if ti.start_date else "",
        "end_date": ti.end_date.isoformat() if ti.end_date else "",
    }
    autoapi_log.debug("_format_task_instance(ti=%s,has_mapped_instances=%s): data → %s", ti, has_mapped_instances, data)
    if has_mapped_instances:
        data["map_index"] = str(ti.map_index) if ti.map_index >= 0 else ""
    autoapi_log.debug("<<< Exiting _format_task_instance(ti=%s,has_mapped_instances=%s)", ti, has_mapped_instances)
    return data


@provide_api_client(kind=ClientKind.CLI)
def states_for_dag_run(args, api_client=NEW_API_CLIENT) -> None:
    """Get the status of all task instances in a Dag run."""
    autoapi_log.debug(">>> Entering states_for_dag_run(args=%s,api_client=%s)", args, api_client)
    if (args.run_id is None) == (args.logical_date is None):
        rich.print("[red]Provide either run_id or --logical-date, but not both[/red]")
        sys.exit(1)

    run_id = args.run_id or _find_run_id_by_logical_date(api_client, args.dag_id, args.logical_date)
    autoapi_log.debug("states_for_dag_run(args=%s,api_client=%s): run_id → %s", args, api_client, run_id)

    try:
        task_instances = api_client.task_instances.list(dag_id=args.dag_id, dag_run_id=run_id).task_instances
        autoapi_log.debug("states_for_dag_run(args=%s,api_client=%s): task_instances → %s", args, api_client, task_instances)
    except ServerResponseError as e:
        if e.response.status_code == 404:
            rich.print(f"[red]Dag run {run_id!r} of Dag {args.dag_id!r} not found[/red]")
            sys.exit(1)
        autoapi_log.debug("states_for_dag_run(args=%s,api_client=%s): output → %s", args, api_client, output)
        autoapi_log.debug("states_for_dag_run(args=%s,api_client=%s): has_mapped_instances → %s", args, api_client, has_mapped_instances)
        autoapi_log.debug("states_for_dag_run(args=%s,api_client=%s): data → %s", args, api_client, data)
        raise

    has_mapped_instances = any(ti.map_index >= 0 for ti in task_instances)

    AirflowConsole().print_as(
        data=[_format_task_instance(ti, has_mapped_instances) for ti in task_instances],
        output=args.output,
    )
