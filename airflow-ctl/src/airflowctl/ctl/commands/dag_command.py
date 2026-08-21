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
import json
import sys
from typing import Literal

import rich
from rich.text import Text

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, ServerResponseError, provide_api_client
from airflowctl.api.datamodels.generated import DAGPatchBody, DAGRunResponse
from airflowctl.ctl.console_formatting import AirflowConsole
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def update_dag_state(
    dag_id: str,
    operation: Literal["pause", "unpause"],
    api_client,
    output: str,
):
    """Update Dag state (pause/unpause)."""
    try:
        response = api_client.dags.update(
            dag_id=dag_id, dag_body=DAGPatchBody(is_paused=operation == "pause")
        )
    except ServerResponseError as e:
        rich.print(f"[red]Error while trying to {operation} Dag {dag_id}: {e}[/red]")
        sys.exit(1)

    response_dict = response.model_dump()
    rich.print(f"[green]Dag {operation} successful {dag_id}[/green]")
    rich.print("[green]Further Dag details:[/green]")
    AirflowConsole().print_as(
        data=[response_dict],
        output=output,
    )
    return response_dict


@provide_api_client(kind=ClientKind.CLI)
def pause(args, api_client=NEW_API_CLIENT) -> None:
    """Pause a Dag."""
    autoapi_log.debug(">>> Entering pause(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("pause(args=%s,api_client=%s): output → %s", args, api_client, output)
    autoapi_log.debug("pause(args=%s,api_client=%s): operation → %s", args, api_client, operation)
    autoapi_log.debug("<<< Exiting pause(args=%s,api_client=%s)", args, api_client)
    return update_dag_state(
        dag_id=args.dag_id,
        operation="pause",
        api_client=api_client,
        output=args.output,
    )


@provide_api_client(kind=ClientKind.CLI)
def unpause(args, api_client=NEW_API_CLIENT) -> None:
    """Unpause a Dag."""
    autoapi_log.debug(">>> Entering unpause(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("unpause(args=%s,api_client=%s): operation → %s", args, api_client, operation)
    autoapi_log.debug("unpause(args=%s,api_client=%s): output → %s", args, api_client, output)
    autoapi_log.debug("<<< Exiting unpause(args=%s,api_client=%s)", args, api_client)
    return update_dag_state(
        dag_id=args.dag_id,
        operation="unpause",
        api_client=api_client,
        output=args.output,
    )


_NEXT_EXECUTION_FIELDS = (
    "next_dagrun_logical_date",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_run_after",
)


@provide_api_client(kind=ClientKind.CLI)
def next_execution(args, api_client=NEW_API_CLIENT) -> dict | None:
    """Show next scheduled execution time for a DAG."""
    autoapi_log.debug(">>> Entering next_execution(args=%s,api_client=%s)", args, api_client)
    try:
        response = api_client.dags.get(dag_id=args.dag_id)
        autoapi_log.debug("next_execution(args=%s,api_client=%s): response → %s", args, api_client, response)
    except ServerResponseError as e:
        rich.print(f"[red]Error retrieving DAG {args.dag_id}: {e}[/red]")
        sys.exit(1)

    next_exec_data = {field: getattr(response, field) for field in _NEXT_EXECUTION_FIELDS}
    autoapi_log.debug("next_execution(args=%s,api_client=%s): next_exec_data → %s", args, api_client, next_exec_data)

    if all(value is None for value in next_exec_data.values()):
        rich.print(f"[yellow]No upcoming run scheduled for DAG {args.dag_id}.[/yellow]")
        return None

    result = next_exec_data
    autoapi_log.debug("next_execution(args=%s,api_client=%s): output → %s", args, api_client, output)
    AirflowConsole().print_as(
        data=[result],
        output=args.output,
    )
    autoapi_log.debug("<<< Exiting next_execution(args=%s,api_client=%s)", args, api_client)
    return result


def _parse_logical_date(value: str) -> datetime.datetime | None:
    """Parse an ISO-formatted logical date."""
    autoapi_log.debug(">>> Entering _parse_logical_date(value=%s)", value)
    try:
        logical_date = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        autoapi_log.debug("_parse_logical_date(value=%s): logical_date → %s", value, logical_date)
    except ValueError:
        autoapi_log.error("Exception in _parse_logical_date(value=%s)", value, exc_info=True)
        return None
    if logical_date.tzinfo is None:
        raise SystemExit("Logical date must include a timezone offset")
    autoapi_log.debug("<<< Exiting _parse_logical_date(value=%s)", value)
    return logical_date


def _get_dag_run_by_run_id_or_logical_date(api_client, dag_id: str, value: str) -> DAGRunResponse | None:
    """Get a Dag run by run ID, falling back to an exact logical date match."""
    autoapi_log.debug(">>> Entering _get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s)", api_client, dag_id, value)
    try:
        autoapi_log.info("_get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): limit → %s", api_client, dag_id, value, limit)
        autoapi_log.debug("_get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): order_by → %s", api_client, dag_id, value, order_by)
        autoapi_log.debug("_get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): logical_date_lte → %s", api_client, dag_id, value, logical_date_lte)
        autoapi_log.debug("_get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): logical_date_gte → %s", api_client, dag_id, value, logical_date_gte)
        autoapi_log.debug("_get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): response → %s", api_client, dag_id, value, response)
        return api_client.dag_runs.get(dag_id=dag_id, dag_run_id=value, suppress_error_log=True)
    except ServerResponseError as e:
        autoapi_log.error("Exception in _get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s): %s", api_client, dag_id, value, str(e), exc_info=True)
        if e.response.status_code != 404:
            raise

    if logical_date := _parse_logical_date(value):
        response = api_client.dag_runs.list(
            dag_id=dag_id,
            logical_date_gte=logical_date,
            logical_date_lte=logical_date,
            order_by="-id",
            limit=1,
        )
        if response.dag_runs:
            return response.dag_runs[0]
    else:
        api_client.dag_runs.list(dag_id=dag_id, limit=1)
    autoapi_log.debug("<<< Exiting _get_dag_run_by_run_id_or_logical_date(api_client=%s,dag_id=%s,value=%s)", api_client, dag_id, value)
    autoapi_log.debug("state(args=%s,api_client=%s): dag_id → %s", args, api_client, dag_id)
    autoapi_log.debug("state(args=%s,api_client=%s): value → %s", args, api_client, value)
    return None


@provide_api_client(kind=ClientKind.CLI)
def state(args, api_client=NEW_API_CLIENT) -> None:
    """Show the state and configuration of a Dag run."""
    autoapi_log.debug(">>> Entering state(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("state(args=%s,api_client=%s): dag_run → %s", args, api_client, dag_run)
    dag_run = _get_dag_run_by_run_id_or_logical_date(
        api_client=api_client,
        dag_id=args.dag_id,
        value=args.logical_date_or_run_id,
    )
    if not dag_run:
        rich.print("[yellow]No matching Dag run found.[/yellow]")
    else:
        state_value = getattr(dag_run.state, "value", dag_run.state)
        autoapi_log.debug("state(args=%s,api_client=%s): state_value → %s", args, api_client, state_value)
        if dag_run.conf:
            rich.print(Text(f"{state_value}, {json.dumps(dag_run.conf)}"))
        else:
            autoapi_log.debug("<<< Exiting state(args=%s,api_client=%s)", args, api_client)
            rich.print(Text(state_value))
