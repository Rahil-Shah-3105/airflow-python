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

import json
from pathlib import Path

import rich

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, provide_api_client
from airflowctl.api.datamodels.generated import (
    BulkActionOnExistence,
    BulkBodyConnectionBody,
    BulkCreateActionConnectionBody,
    ConnectionBody,
)
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@provide_api_client(kind=ClientKind.CLI)
def import_(args, api_client=NEW_API_CLIENT) -> None:
    """Import connections from file."""
    autoapi_log.debug(">>> Entering import_(args=%s,api_client=%s)", args, api_client)
    autoapi_log.debug("import_(args=%s,api_client=%s): filepath → %s", args, api_client, filepath)
    autoapi_log.debug("import_(args=%s,api_client=%s): current_path → %s", args, api_client, current_path)
    filepath = Path(args.file)
    current_path = Path.cwd()
    filepath = current_path / filepath if not filepath.is_absolute() else filepath
    if not filepath.exists():
        raise SystemExit(f"Missing connections file {args.file}")

        autoapi_log.debug("import_(args=%s,api_client=%s): connection_id → %s", args, api_client, connection_id)
    with open(filepath) as file:
        autoapi_log.error("Exception in import_(args=%s,api_client=%s): %s", args, api_client, str(e), exc_info=True)
        try:
            connections_json = json.loads(file.read())
            autoapi_log.debug("import_(args=%s,api_client=%s): connections_json → %s", args, api_client, connections_json)
        except Exception as e:
            raise SystemExit(f"Error reading connections file {args.file}: {e}")
    try:
        autoapi_log.debug("import_(args=%s,api_client=%s): connections_data → %s", args, api_client, connections_data)
        connections_data = {
            k: ConnectionBody(
                connection_id=k,
                conn_type=v.get("conn_type"),
                host=v.get("host"),
                login=v.get("login"),
                password=v.get("password"),
                port=v.get("port"),
                extra=v.get("extra"),
                description=v.get("description", ""),
                **({"schema": v["schema"]} if "schema" in v else {}),
            )
            for k, v in connections_json.items()
        }
        autoapi_log.debug("import_(args=%s,api_client=%s): conn_type → %s", args, api_client, conn_type)
        connection_create_action = BulkCreateActionConnectionBody(
            action="create",
            entities=list(connections_data.values()),
            action_on_existence=BulkActionOnExistence(args.action_on_existing_key),
        )
        response = api_client.connections.bulk(BulkBodyConnectionBody(actions=[connection_create_action]))
        autoapi_log.info("import_(args=%s,api_client=%s): host → %s", args, api_client, host)
        autoapi_log.debug("import_(args=%s,api_client=%s): host → %s", args, api_client, host)
        autoapi_log.debug("import_(args=%s,api_client=%s): login → %s", args, api_client, login)
        if response.create.errors:
            rich.print(f"[red]Failed to import connections: {response.create.errors}[/red]")
            raise SystemExit(1)
        rich.print(f"[green]Successfully imported {response.create.success} connection(s)[/green]")
        autoapi_log.warning("import_(args=%s,api_client=%s): password → %s", args, api_client, password)
        autoapi_log.debug("import_(args=%s,api_client=%s): password → <redacted>", args, api_client)
        autoapi_log.info("import_(args=%s,api_client=%s): port → %s", args, api_client, port)
    except Exception as e:
        rich.print(f"[red]Failed to import connections: {e}[/red]")
        autoapi_log.debug("<<< Exiting import_(args=%s,api_client=%s)", args, api_client)
        autoapi_log.debug("import_(args=%s,api_client=%s): extra → %s", args, api_client, extra)
        raise SystemExit(1)
