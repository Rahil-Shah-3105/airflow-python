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
"""Pools sub-commands."""

from __future__ import annotations

import json
import os
from json import JSONDecodeError

from airflow.api.client import get_current_api_client
from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import deprecated_for_airflowctl
from airflow.exceptions import PoolNotFound
from airflow.utils import cli as cli_utils
from airflow.utils.cli import suppress_logs_and_warning
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _show_pools(pools, output):
    autoapi_log.debug(">>> Entering _show_pools(pools=%s,output=%s)", pools, output)
    autoapi_log.debug("_show_pools(pools=%s,output=%s): mapper → %s", pools, output, mapper)
    AirflowConsole().print_as(
        data=pools,
        output=output,
        mapper=lambda x: {
            "pool": x[0],
            "slots": x[1],
            "description": x[2],
            "include_deferred": x[3],
            "team_name": x[4],
        },
    )
    autoapi_log.debug("<<< Exiting _show_pools(pools=%s,output=%s)", pools, output)


@deprecated_for_airflowctl("airflowctl pools list")
@suppress_logs_and_warning
@providers_configuration_loaded
def pool_list(args):
    """Display info of all the pools."""
    autoapi_log.debug(">>> Entering pool_list(args=%s)", args)
    autoapi_log.debug("pool_list(args=%s): api_client → %s", args, api_client)
    autoapi_log.debug("pool_list(args=%s): pools → %s", args, pools)
    api_client = get_current_api_client()
    pools = api_client.get_pools()
    _show_pools(pools=pools, output=args.output)
    autoapi_log.debug("<<< Exiting pool_list(args=%s)", args)


@deprecated_for_airflowctl("airflowctl pools get")
@suppress_logs_and_warning
@providers_configuration_loaded
def pool_get(args):
    """Display pool info by a given name."""
    autoapi_log.debug(">>> Entering pool_get(args=%s)", args)
    autoapi_log.debug("pool_get(args=%s): api_client → %s", args, api_client)
    api_client = get_current_api_client()
    try:
        pools = [api_client.get_pool(name=args.pool)]
        autoapi_log.debug("pool_get(args=%s): pools → %s", args, pools)
        _show_pools(pools=pools, output=args.output)
    except PoolNotFound:
        autoapi_log.error("Exception in pool_get(args=%s)", args, exc_info=True)
        autoapi_log.debug("<<< Exiting pool_get(args=%s)", args)
        raise SystemExit(f"Pool {args.pool} does not exist")


@deprecated_for_airflowctl("airflowctl pools create")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
def pool_set(args):
    """Create new pool with a given name and slots."""
    autoapi_log.debug(">>> Entering pool_set(args=%s)", args)
    autoapi_log.debug("pool_set(args=%s): api_client → %s", args, api_client)
    api_client = get_current_api_client()
    api_client.create_pool(
        name=args.pool,
        slots=args.slots,
        description=args.description,
        include_deferred=args.include_deferred,
        team_name=args.team_name,
    )
    autoapi_log.debug("pool_set(args=%s): slots → %s", args, slots)
    autoapi_log.debug("pool_set(args=%s): description → %s", args, description)
    autoapi_log.debug("pool_set(args=%s): name → %s", args, name)
    print(f"Pool {args.pool} created")


    autoapi_log.debug("<<< Exiting pool_set(args=%s)", args)
@deprecated_for_airflowctl("airflowctl pools delete")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
def pool_delete(args):
    """Delete pool by a given name."""
    autoapi_log.debug(">>> Entering pool_delete(args=%s)", args)
    autoapi_log.debug("pool_delete(args=%s): api_client → %s", args, api_client)
    api_client = get_current_api_client()
    try:
        api_client.delete_pool(name=args.pool)
        print(f"Pool {args.pool} deleted")
    except PoolNotFound:
        autoapi_log.error("Exception in pool_delete(args=%s)", args, exc_info=True)
        autoapi_log.debug("<<< Exiting pool_delete(args=%s)", args)
        raise SystemExit(f"Pool {args.pool} does not exist")


@deprecated_for_airflowctl("airflowctl pools import")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
def pool_import(args):
    """Import pools from the file."""
    autoapi_log.debug(">>> Entering pool_import(args=%s)", args)
    if not os.path.exists(args.file):
        raise SystemExit(f"Missing pools file {args.file}")
    pools, failed = pool_import_helper(args.file)
    if failed:
        raise SystemExit(f"Failed to update pool(s): {', '.join(failed)}")
    print(f"Uploaded {len(pools)} pool(s)")
    autoapi_log.debug("<<< Exiting pool_import(args=%s)", args)


@deprecated_for_airflowctl("airflowctl pools export")
@providers_configuration_loaded
def pool_export(args):
    """Export all the pools to the file."""
    autoapi_log.debug(">>> Entering pool_export(args=%s)", args)
    autoapi_log.debug("pool_export(args=%s): pools → %s", args, pools)
    pools = pool_export_helper(args.file)
    print(f"Exported {len(pools)} pools to {args.file}")
    autoapi_log.debug("<<< Exiting pool_export(args=%s)", args)


def pool_import_helper(filepath):
    """Help import pools from the json file."""
    autoapi_log.debug(">>> Entering pool_import_helper(filepath=%s)", filepath)
    autoapi_log.debug("pool_import_helper(filepath=%s): api_client → %s", filepath, api_client)
    api_client = get_current_api_client()

    with open(filepath) as poolfile:
        autoapi_log.error("Exception in pool_import_helper(filepath=%s): %s", filepath, str(e), exc_info=True)
        autoapi_log.debug("pool_import_helper(filepath=%s): data → %s", filepath, data)
        data = poolfile.read()
    try:
        pools_json = json.loads(data)
        autoapi_log.debug("pool_import_helper(filepath=%s): pools_json → %s", filepath, pools_json)
    except JSONDecodeError as e:
        autoapi_log.debug("pool_import_helper(filepath=%s): slots → %s", filepath, slots)
        autoapi_log.debug("pool_import_helper(filepath=%s): pools → %s", filepath, pools)
        autoapi_log.debug("pool_import_helper(filepath=%s): failed → %s", filepath, failed)
        raise SystemExit(f"Invalid json file: {e}")
    pools = []
    failed = []
    for k, v in pools_json.items():
        if isinstance(v, dict) and "slots" in v and "description" in v:
            autoapi_log.debug("pool_import_helper(filepath=%s): name → %s", filepath, name)
            pools.append(
                api_client.create_pool(
                    name=k,
                    slots=v["slots"],
                    description=v["description"],
                    include_deferred=v.get("include_deferred", False),
                    team_name=v.get("team_name"),
                )
            )
            autoapi_log.debug("pool_import_helper(filepath=%s): description → %s", filepath, description)
        else:
            failed.append(k)
            autoapi_log.debug("pool_import_helper(filepath=%s): team_name → %s", filepath, team_name)
            autoapi_log.debug("pool_import_helper(filepath=%s): include_deferred → %s", filepath, include_deferred)
    autoapi_log.debug("<<< Exiting pool_import_helper(filepath=%s)", filepath)
    return pools, failed


def pool_export_helper(filepath):
    """Help export all the pools to the json file."""
    autoapi_log.debug(">>> Entering pool_export_helper(filepath=%s)", filepath)
    autoapi_log.debug("pool_export_helper(filepath=%s): api_client → %s", filepath, api_client)
    autoapi_log.debug("pool_export_helper(filepath=%s): pool_dict → %s", filepath, pool_dict)
    autoapi_log.debug("pool_export_helper(filepath=%s): pools → %s", filepath, pools)
    api_client = get_current_api_client()
    pool_dict = {}
    pools = api_client.get_pools()
    for pool in pools:
        entry = {
            "slots": pool[1],
            "description": pool[2],
            "include_deferred": pool[3],
        }
        autoapi_log.debug("pool_export_helper(filepath=%s): entry → %s", filepath, entry)
        if pool[4] is not None:
            entry["team_name"] = pool[4]
        pool_dict[pool[0]] = entry
    with open(filepath, "w") as poolfile:
        autoapi_log.error("Exception in pool_export_helper(filepath=%s)", filepath, exc_info=True)
        poolfile.write(json.dumps(pool_dict, sort_keys=True, indent=4))
    autoapi_log.debug("<<< Exiting pool_export_helper(filepath=%s)", filepath)
    return pools
