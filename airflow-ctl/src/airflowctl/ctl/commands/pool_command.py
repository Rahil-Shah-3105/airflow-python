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
"""Command functions for managing Airflow pools."""

from __future__ import annotations

import json
from json import JSONDecodeError
from pathlib import Path

import rich

from airflowctl.api.client import NEW_API_CLIENT, Client, ClientKind, provide_api_client
from airflowctl.api.datamodels.generated import (
    BulkActionOnExistence,
    BulkBodyPoolBody,
    BulkCreateActionPoolBody,
    PoolBody,
)
from airflowctl.ctl.console_formatting import AirflowConsole
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@provide_api_client(kind=ClientKind.CLI)
def import_(args, api_client: Client = NEW_API_CLIENT) -> None:
    """Import pools from file."""
    autoapi_log.debug(">>> Entering import_(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("import_(args=%s,api_client=%s): filepath → %s", args, api_client, filepath)
    filepath = Path(args.file)
    if not filepath.exists():
        raise SystemExit(f"Missing pools file {args.file}")

    success, errors = _import_helper(api_client, filepath, BulkActionOnExistence(args.action_on_existing_key))
    if errors:
        raise SystemExit(f"Failed to update pool(s): {errors}")
    rich.print(success)
    autoapi_log.debug("<<< Exiting import_(args=%s,api_client=%s)", args, api_client)


@provide_api_client(kind=ClientKind.CLI)
def export(args, api_client: Client = NEW_API_CLIENT) -> None:
    """
    Export all pools.

    If output is json, write to file. Otherwise, print to console.
    """
    autoapi_log.debug(">>> Entering export(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("export(args=%s,api_client=%s): pools_list → %s", args, api_client, pools_list)
    autoapi_log.debug("export(args=%s,api_client=%s): pools_response → %s", args, api_client, pools_response)
    try:
        pools_response = api_client.pools.list()
        pools_list = [
            {
                "name": pool.name,
                "slots": pool.slots,
                "description": pool.description,
                "include_deferred": pool.include_deferred,
                "occupied_slots": pool.occupied_slots,
                "running_slots": pool.running_slots,
                "queued_slots": pool.queued_slots,
                "scheduled_slots": pool.scheduled_slots,
                "open_slots": pool.open_slots,
                "deferred_slots": pool.deferred_slots,
            }
            for pool in pools_response.pools
        ]

        if args.output == "json":
            file_path = Path(args.file)
            autoapi_log.debug("export(args=%s,api_client=%s): file_path → %s", args, api_client, file_path)
            with open(file_path, "w") as f:
                json.dump(pools_list, f, indent=4, sort_keys=True)
            rich.print(f"Exported {pools_response.total_entries} pool(s) to {args.file}")
        else:
            AirflowConsole().print_as(data=pools_list, output=args.output)
    except Exception as e:
        autoapi_log.error("Exception in export(args=%s,api_client=%s): %s", args, api_client, str(e), exc_info=True)
        autoapi_log.debug("<<< Exiting export(args=%s,api_client=%s)", args, api_client)
        raise SystemExit(f"Failed to export pools: {e}")


def _import_helper(api_client: Client, filepath: Path, action_on_existence: BulkActionOnExistence):
    """Help import pools from the json file."""
    autoapi_log.debug(">>> Entering _import_helper(api_client=%s,filepath=%s,action_on_existence=%s)", api_client, filepath, action_on_existence)
    try:
        with open(filepath) as f:
            autoapi_log.error("Exception in _import_helper(api_client=%s,filepath=%s,action_on_existence=%s): %s", api_client, filepath, action_on_existence, str(e), exc_info=True)
            autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): pools_json → %s", api_client, filepath, action_on_existence, pools_json)
            pools_json = json.load(f)
    except JSONDecodeError as e:
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): action → %s", api_client, filepath, action_on_existence, action)
        raise SystemExit(f"Invalid json file: {e}")

    if not isinstance(pools_json, list):
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): include_deferred → %s", api_client, filepath, action_on_existence, include_deferred)
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): description → %s", api_client, filepath, action_on_existence, description)
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): pools_to_update → %s", api_client, filepath, action_on_existence, pools_to_update)
        raise SystemExit("Invalid format: Expected a list of pool objects")

    pools_to_update = []
    for pool_config in pools_json:
        if not isinstance(pool_config, dict) or "name" not in pool_config or "slots" not in pool_config:
            autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): slots → %s", api_client, filepath, action_on_existence, slots)
            autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): name → %s", api_client, filepath, action_on_existence, name)
            raise SystemExit(f"Invalid pool configuration: {pool_config}")

        pools_to_update.append(
            PoolBody(
                name=pool_config["name"],
                slots=pool_config["slots"],
                description=pool_config.get("description", ""),
                include_deferred=pool_config.get("include_deferred", False),
            )
        )
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): actions → %s", api_client, filepath, action_on_existence, actions)
        autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): bulk_body → %s", api_client, filepath, action_on_existence, bulk_body)

    bulk_body = BulkBodyPoolBody(
        actions=[
            BulkCreateActionPoolBody(
                action="create",
                entities=pools_to_update,
                action_on_existence=action_on_existence,
            )
        ]
    )
    autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): entities → %s", api_client, filepath, action_on_existence, entities)
    autoapi_log.debug("_import_helper(api_client=%s,filepath=%s,action_on_existence=%s): result → %s", api_client, filepath, action_on_existence, result)
    result = api_client.pools.bulk(pools=bulk_body)
    # Return the successful and failed entities directly from the response
    autoapi_log.debug("<<< Exiting _import_helper(api_client=%s,filepath=%s,action_on_existence=%s)", api_client, filepath, action_on_existence)
    return result.create.success, result.create.errors
