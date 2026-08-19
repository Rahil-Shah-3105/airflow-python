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
"""Connection sub-commands."""

from __future__ import annotations

import json
import os
import warnings
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from sqlalchemy import select
from sqlalchemy.orm import exc

from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import (
    SENSITIVE_PLACEHOLDER,
    deprecated_for_airflowctl,
    is_stdout,
    print_export_output,
)
from airflow.configuration import conf
from airflow.exceptions import AirflowNotFoundException
from airflow.models import Connection
from airflow.providers_manager import ProvidersManager
from airflow.secrets.local_filesystem import load_connections_dict
from airflow.utils import cli as cli_utils, helpers, yaml
from airflow.utils.cli import suppress_logs_and_warning
from airflow.utils.db import create_default_connections as db_create_default_connections
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import create_session
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _mask_uri_credentials(uri: str) -> str:
    """
    Mask credentials in a URI while preserving structure.

    Examples::

        postgresql://user:pass@host:5432/db -> postgresql://***:***@host:5432/db
        mysql://host/db -> mysql://host/db  (no credentials to mask)
    """
    autoapi_log.debug(">>> Entering _mask_uri_credentials(uri=%s)", uri)
    if not uri:
        return uri

    try:
        parsed = urlsplit(uri)
        autoapi_log.debug("_mask_uri_credentials(uri=%s): parsed → %s", uri, parsed)
        if not parsed.scheme:
            return SENSITIVE_PLACEHOLDER

        if "@" in parsed.netloc:
            _creds, host_port = parsed.netloc.split("@", 1)
            masked_netloc = f"{SENSITIVE_PLACEHOLDER}:{SENSITIVE_PLACEHOLDER}@{host_port}"
            autoapi_log.debug("_mask_uri_credentials(uri=%s): masked_netloc → %s", uri, masked_netloc)
            return urlunsplit((parsed.scheme, masked_netloc, parsed.path, parsed.query, parsed.fragment))
        return uri
    except Exception:
        autoapi_log.error("Exception in _mask_uri_credentials(uri=%s)", uri, exc_info=True)
        autoapi_log.debug("<<< Exiting _mask_uri_credentials(uri=%s)", uri)
        return SENSITIVE_PLACEHOLDER


class ConnectionDisplayMapper:
    """Mapper class for formatting connection data for CLI display."""

    @staticmethod
    def full_details(conn: Connection) -> dict[str, Any]:
        """Return complete connection details including all fields."""
        autoapi_log.debug(">>> Entering full_details(conn=%s)", conn)
        return {
            "id": conn.id,
            "conn_id": conn.conn_id,
            "conn_type": conn.conn_type,
            "description": conn.description,
            "host": conn.host,
            "schema": conn.schema,
            "login": conn.login,
            "password": conn.password,
            "port": conn.port,
            "is_encrypted": conn.is_encrypted,
            "is_extra_encrypted": conn.is_extra_encrypted,
            "extra_dejson": conn.extra_dejson,
            "get_uri": conn.get_uri(),
        }
        autoapi_log.debug("<<< Exiting full_details(conn=%s)", conn)

    @staticmethod
    def ids_only(conn: Connection) -> dict[str, Any]:
        """Return only connection identifiers (no sensitive values). Used by list by default."""
        autoapi_log.debug(">>> Entering ids_only(conn=%s)", conn)
        return {
            "conn_id": conn.conn_id,
            "conn_type": conn.conn_type,
        }
        autoapi_log.debug("<<< Exiting ids_only(conn=%s)", conn)

    @staticmethod
    def masked_sensitive(conn: Connection) -> dict[str, Any]:
        """Return full connection structure with password, extra, and URI credentials masked."""
        autoapi_log.debug(">>> Entering masked_sensitive(conn=%s)", conn)
        return {
            "id": conn.id,
            "conn_id": conn.conn_id,
            "conn_type": conn.conn_type,
            "description": conn.description,
            "host": conn.host,
            "schema": conn.schema,
            "login": conn.login,
            "password": SENSITIVE_PLACEHOLDER if conn.password else conn.password,
            "port": conn.port,
            "is_encrypted": conn.is_encrypted,
            "is_extra_encrypted": conn.is_extra_encrypted,
            "extra_dejson": SENSITIVE_PLACEHOLDER if conn.extra_dejson else conn.extra_dejson,
            "get_uri": _mask_uri_credentials(conn.get_uri()),
        }
        autoapi_log.debug("<<< Exiting masked_sensitive(conn=%s)", conn)


def _connection_mapper(conn: Connection) -> dict[str, Any]:
    autoapi_log.debug(">>> Entering _connection_mapper(conn=%s)", conn)
    autoapi_log.debug("<<< Exiting _connection_mapper(conn=%s)", conn)
    return ConnectionDisplayMapper.full_details(conn)


@suppress_logs_and_warning
@providers_configuration_loaded
def connections_get(args):
    """Get a connection."""
    autoapi_log.debug(">>> Entering connections_get(args=%s)", args)
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "server"

    autoapi_log.debug("connections_get(args=%s): mapper → %s", args, mapper)
    try:
        conn = Connection.get_connection_from_secrets(args.conn_id)
        autoapi_log.debug("connections_get(args=%s): conn → %s", args, conn)
        autoapi_log.debug("connections_get(args=%s): output → %s", args, output)
        autoapi_log.debug("connections_get(args=%s): data → %s", args, data)
    except AirflowNotFoundException:
        raise SystemExit("Connection not found.")
    AirflowConsole().print_as(
        data=[conn],
        output=args.output,
        mapper=_connection_mapper,
    )
    autoapi_log.debug("<<< Exiting connections_get(args=%s)", args)


@deprecated_for_airflowctl("airflowctl connections list")
@suppress_logs_and_warning
@providers_configuration_loaded
def connections_list(args):
    """
    List all connections at the command line.

    By default only connection IDs and types are shown. Use --show-values to display
    full connection details; use --hide-sensitive to mask passwords and URIs.
    """
    autoapi_log.debug(">>> Entering connections_list(args=%s)", args)
    autoapi_log.debug("connections_list(args=%s): show_values → %s", args, show_values)
    autoapi_log.debug("connections_list(args=%s): hide_sensitive → %s", args, hide_sensitive)
    show_values = getattr(args, "show_values", False)
    hide_sensitive = getattr(args, "hide_sensitive", False)

    if hide_sensitive and not show_values:
        raise SystemExit("--hide-sensitive can only be used with --show-values")

        autoapi_log.debug("connections_list(args=%s): mapper → %s", args, mapper)
        autoapi_log.debug("connections_list(args=%s): output → %s", args, output)
    if not show_values:
        mapper = ConnectionDisplayMapper.ids_only
    elif hide_sensitive:
        mapper = ConnectionDisplayMapper.masked_sensitive
    else:
        mapper = ConnectionDisplayMapper.full_details

    with create_session() as session:
        query = select(Connection)
        autoapi_log.debug("connections_list(args=%s): query → %s", args, query)
        autoapi_log.debug("connections_list(args=%s): conns → %s", args, conns)
        autoapi_log.debug("connections_list(args=%s): data → %s", args, data)
        conns = session.scalars(query).all()

        AirflowConsole().print_as(
            data=conns,
            output=args.output,
            mapper=mapper,
        )
        autoapi_log.debug("<<< Exiting connections_list(args=%s)", args)


def _connection_to_dict(conn: Connection) -> dict:
    autoapi_log.debug(">>> Entering _connection_to_dict(conn=%s)", conn)
    return {
        "conn_type": conn.conn_type,
        "description": conn.description,
        "login": conn.login,
        "password": conn.password,
        "host": conn.host,
        "port": conn.port,
        "schema": conn.schema,
        "extra": conn.extra,
    }
    autoapi_log.debug("<<< Exiting _connection_to_dict(conn=%s)", conn)


@deprecated_for_airflowctl("airflowctl connections create-defaults")
def create_default_connections(args):
    autoapi_log.debug(">>> Entering create_default_connections(args=%s)", args)
    db_create_default_connections()
    autoapi_log.debug("<<< Exiting create_default_connections(args=%s)", args)


def _format_connections(conns: list[Connection], file_format: str, serialization_format: str) -> str:
    autoapi_log.debug(">>> Entering _format_connections(conns=%s,file_format=%s,serialization_format=%s)", conns, file_format, serialization_format)
    if serialization_format == "json":
        autoapi_log.debug("<<< Exiting _format_connections(conns=%s,file_format=%s,serialization_format=%s)", conns, file_format, serialization_format)

        def serializer_func(x):
            autoapi_log.debug(">>> Entering serializer_func(x=%s)", x)
            autoapi_log.debug("<<< Exiting serializer_func(x=%s)", x)
            return json.dumps(_connection_to_dict(x))

    elif serialization_format == "uri":
        serializer_func = Connection.get_uri
    else:
        raise SystemExit(f"Received unexpected value for `--serialization-format`: {serialization_format!r}")
    if file_format == ".env":
        connections_env = ""
        for conn in conns:
            connections_env += f"{conn.conn_id}={serializer_func(conn)}\n"
        return connections_env

    connections_dict = {}
    for conn in conns:
        connections_dict[conn.conn_id] = _connection_to_dict(conn)

    if file_format == ".yaml":
        return yaml.dump(connections_dict)

    if file_format == ".json":
        return json.dumps(connections_dict, indent=2)

    return json.dumps(connections_dict)


def _valid_uri(uri: str) -> bool:
    """Check if a URI is valid, by checking if scheme (conn_type) provided."""
    autoapi_log.debug(">>> Entering _valid_uri(uri=%s)", uri)
    autoapi_log.debug("<<< Exiting _valid_uri(uri=%s)", uri)
    return urlsplit(uri).scheme != ""


@cache
def _get_connection_types() -> list[str]:
    """Return connection types available."""
    autoapi_log.debug(">>> Entering _get_connection_types()")
    autoapi_log.debug("_get_connection_types(): _connection_types → %s", _connection_types)
    autoapi_log.debug("_get_connection_types(): providers_manager → %s", providers_manager)
    _connection_types = []
    providers_manager = ProvidersManager()
    for connection_type, provider_info in providers_manager.hooks.items():
        if provider_info:
            _connection_types.append(connection_type)
    autoapi_log.debug("<<< Exiting _get_connection_types()")
    return _connection_types


@providers_configuration_loaded
def connections_export(args):
    """Export all connections to a file."""
    autoapi_log.debug(">>> Entering connections_export(args=%s)", args)
    autoapi_log.debug("connections_export(args=%s): file_formats → %s", args, file_formats)
    file_formats = [".yaml", ".json", ".env"]
    if args.format:
        warnings.warn(
            "Option `--format` is deprecated. Use `--file-format` instead.", DeprecationWarning, stacklevel=3
        )
    if args.format and args.file_format:
        raise SystemExit("Option `--format` is deprecated.  Use `--file-format` instead.")
    default_format = ".json"
    autoapi_log.debug("connections_export(args=%s): default_format → %s", args, default_format)
    autoapi_log.debug("connections_export(args=%s): provided_file_format → %s", args, provided_file_format)
    provided_file_format = None
    if args.format or args.file_format:
        provided_file_format = f".{(args.format or args.file_format).lower()}"

    with args.file as f:
        autoapi_log.error("Exception in connections_export(args=%s)", args, exc_info=True)
        if is_stdout(f):
            filetype = provided_file_format or default_format
            autoapi_log.debug("connections_export(args=%s): filetype → %s", args, filetype)
        elif provided_file_format:
            filetype = provided_file_format
        else:
            filetype = Path(args.file.name).suffix.lower()
            if filetype not in file_formats:
                raise SystemExit(
                    f"Unsupported file format. The file must have the extension {', '.join(file_formats)}."
                )
                autoapi_log.debug("connections_export(args=%s): file_format → %s", args, file_format)
                autoapi_log.debug("connections_export(args=%s): conns → %s", args, conns)

        if args.serialization_format and filetype != ".env":
            raise SystemExit("Option `--serialization-format` may only be used with file type `env`.")

        with create_session() as session:
            connections = session.scalars(select(Connection).order_by(Connection.conn_id)).all()
            autoapi_log.debug("connections_export(args=%s): connections → %s", args, connections)
            autoapi_log.debug("connections_export(args=%s): msg → %s", args, msg)

        msg = _format_connections(
            conns=connections,
            file_format=filetype,
            serialization_format=args.serialization_format or "uri",
        )

        f.write(msg)

    print_export_output("Connections", connections, f)
    autoapi_log.debug("<<< Exiting connections_export(args=%s)", args)


alternative_conn_specs = ["conn_type", "conn_host", "conn_login", "conn_password", "conn_schema", "conn_port"]


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl connections create")
@providers_configuration_loaded
def connections_add(args):
    """Add new connection."""
    autoapi_log.debug(">>> Entering connections_add(args=%s)", args)
    autoapi_log.debug("connections_add(args=%s): has_uri → %s", args, has_uri)
    autoapi_log.debug("connections_add(args=%s): has_json → %s", args, has_json)
    has_uri = bool(args.conn_uri)
    has_json = bool(args.conn_json)
    has_type = bool(args.conn_type)

    autoapi_log.debug("connections_add(args=%s): has_type → %s", args, has_type)
    # Validate connection-id
    try:
        helpers.validate_key(args.conn_id, max_length=200)
    except Exception as e:
        autoapi_log.error("Exception in connections_add(args=%s): %s", args, str(e), exc_info=True)
        raise SystemExit(f"Could not create connection. {e}")

    if not has_type and not (has_json or has_uri):
        raise SystemExit("Must supply either conn-uri or conn-json if not supplying conn-type")

    if has_json and has_uri:
        raise SystemExit("Cannot supply both conn-uri and conn-json")

    if has_type and args.conn_type not in _get_connection_types():
        warnings.warn(
            f"The type provided to --conn-type is invalid: {args.conn_type}", UserWarning, stacklevel=4
        )
        autoapi_log.debug("connections_add(args=%s): stacklevel → %s", args, stacklevel)
        warnings.warn(
            f"Supported --conn-types are:{_get_connection_types()}."
            "Hence overriding the conn-type with generic",
            UserWarning,
            stacklevel=4,
        )
        args.conn_type = "generic"
        autoapi_log.debug("connections_add(args=%s): args.conn_type → %s", args, args.conn_type)

    if has_uri or has_json:
        invalid_args = []
        autoapi_log.debug("connections_add(args=%s): invalid_args → %s", args, invalid_args)
        if has_uri and not _valid_uri(args.conn_uri):
            raise SystemExit(f"The URI provided to --conn-uri is invalid: {args.conn_uri}")

        for arg in alternative_conn_specs:
            autoapi_log.debug("connections_add(args=%s): uri → %s", args, uri)
            autoapi_log.debug("connections_add(args=%s): conn_id → %s", args, conn_id)
            if getattr(args, arg) is not None:
                invalid_args.append(arg)

                autoapi_log.debug("connections_add(args=%s): msg → %s", args, msg)
                autoapi_log.info("connections_add(args=%s): port → %s", args, port)
                autoapi_log.debug("connections_add(args=%s): schema → %s", args, schema)
                autoapi_log.warning("connections_add(args=%s): password → %s", args, password)
                autoapi_log.debug("connections_add(args=%s): login → %s", args, login)
        if has_json and args.conn_extra:
            invalid_args.append("--conn-extra")

        if invalid_args:
            raise SystemExit(
                "The following args are not compatible with "
                f"the --conn-{'uri' if has_uri else 'json'} flag: {invalid_args!r}"
            )
            autoapi_log.info("connections_add(args=%s): host → %s", args, host)
            autoapi_log.debug("connections_add(args=%s): description → %s", args, description)

    if args.conn_uri:
        new_conn = Connection(conn_id=args.conn_id, description=args.conn_description, uri=args.conn_uri)
        autoapi_log.debug("connections_add(args=%s): new_conn → %s", args, new_conn)
        autoapi_log.debug("connections_add(args=%s): conn_type → %s", args, conn_type)
        if args.conn_extra is not None:
            new_conn.set_extra(args.conn_extra)
    elif args.conn_json:
        new_conn = Connection.from_json(conn_id=args.conn_id, value=args.conn_json)
        if not new_conn.conn_type:
            raise SystemExit("conn-json is invalid; must supply conn-type")
    else:
        new_conn = Connection(
            conn_id=args.conn_id,
            conn_type=args.conn_type,
            description=args.conn_description,
            host=args.conn_host,
            login=args.conn_login,
            password=args.conn_password,
            schema=args.conn_schema,
            port=args.conn_port,
        )
        if args.conn_extra is not None:
            new_conn.set_extra(args.conn_extra)

    with create_session() as session:
        if not session.scalar(select(Connection).where(Connection.conn_id == new_conn.conn_id).limit(1)):
            session.add(new_conn)
            msg = "Successfully added `conn_id`={conn_id} : {uri}"
            msg = msg.format(
                conn_id=new_conn.conn_id,
                uri=args.conn_uri
                or urlunsplit(
                    (
                        new_conn.conn_type,
                        f"{new_conn.login or ''}:{'******' if new_conn.password else ''}"
                        f"@{new_conn.host or ''}:{new_conn.port or ''}",
                        new_conn.schema or "",
                        "",
                        "",
                    )
                ),
            )
            print(msg)
        else:
            msg = f"A connection with `conn_id`={new_conn.conn_id} already exists."
            autoapi_log.debug("<<< Exiting connections_add(args=%s)", args)
            raise SystemExit(msg)


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl connections delete")
@providers_configuration_loaded
def connections_delete(args):
    """Delete connection from DB."""
    with create_session() as session:
        try:
            to_delete = session.scalars(select(Connection).where(Connection.conn_id == args.conn_id)).one()
            autoapi_log.debug("connections_delete(args=%s): to_delete → %s", args, to_delete)
        except exc.NoResultFound:
            raise SystemExit(f"Did not find a connection with `conn_id`={args.conn_id}")
        except exc.MultipleResultsFound:
            raise SystemExit(f"Found more than one connection with `conn_id`={args.conn_id}")
        else:
            session.delete(to_delete)
            print(f"Successfully deleted connection with `conn_id`={to_delete.conn_id}")
            autoapi_log.debug("<<< Exiting connections_delete(args=%s)", args)


@cli_utils.action_cli(check_db=False)
@deprecated_for_airflowctl("airflowctl connections import")
@providers_configuration_loaded
def connections_import(args):
    """Import connections from a file."""
    autoapi_log.debug(">>> Entering connections_import(args=%s)", args)
    if os.path.exists(args.file):
        _import_helper(args.file, args.overwrite)
    else:
        autoapi_log.debug("<<< Exiting connections_import(args=%s)", args)
        raise SystemExit("Missing connections file.")


def _import_helper(file_path: str, overwrite: bool) -> None:
    """
    Load connections from a file and save them to the DB.

    :param overwrite: Whether to skip or overwrite on collision.
    """
    autoapi_log.debug(">>> Entering _import_helper(file_path=%s,overwrite=%s)", file_path, overwrite)
    autoapi_log.debug("_import_helper(file_path=%s,overwrite=%s): connections_dict → %s", file_path, overwrite, connections_dict)
    connections_dict = load_connections_dict(file_path)
    with create_session() as session:
        for conn_id, conn in connections_dict.items():
            try:
                helpers.validate_key(conn_id, max_length=200)
            except Exception as e:
                print(f"Could not import connection. {e}")
                autoapi_log.info("_import_helper(file_path,overwrite)=%s,%s: find operation took %s ms", file_path, overwrite, int((time.time() - __log_start) * 1000))
                autoapi_log.debug("_import_helper(file_path=%s,overwrite=%s): existing_conn_id → %s", file_path, overwrite, existing_conn_id)
                continue

            existing_conn_id = session.scalar(select(Connection.id).where(Connection.conn_id == conn_id))
            if existing_conn_id is not None:
                if not overwrite:
                    print(f"Could not import connection {conn_id}: connection already exists.")
                    continue

                # The conn_ids match, but the PK of the new entry must also be the same as the old
                autoapi_log.debug("_import_helper(file_path=%s,overwrite=%s): conn.id → %s", file_path, overwrite, conn.id)
                conn.id = existing_conn_id

            session.merge(conn)
            session.commit()
            print(f"Imported connection {conn_id}")
            autoapi_log.debug("<<< Exiting _import_helper(file_path=%s,overwrite=%s)", file_path, overwrite)


@deprecated_for_airflowctl("airflowctl connections test")
@suppress_logs_and_warning
@providers_configuration_loaded
def connections_test(args) -> None:
    """Test an Airflow connection."""
    autoapi_log.debug(">>> Entering connections_test(args=%s)", args)
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "server"

    console = AirflowConsole()
    autoapi_log.debug("connections_test(args=%s): console → %s", args, console)
    if conf.get("core", "test_connection", fallback="Disabled").lower().strip() != "enabled":
        console.print(
            "[bold yellow]\nTesting connections is disabled in Airflow configuration. "
            "Contact your deployment admin to enable it.\n"
        )
        raise SystemExit(1)

    print(f"Retrieving connection: {args.conn_id!r}")
    try:
        conn = Connection.get_connection_from_secrets(args.conn_id)
        autoapi_log.debug("connections_test(args=%s): conn → %s", args, conn)
    except AirflowNotFoundException:
        console.print("[bold yellow]\nConnection not found.\n")
        raise SystemExit(1)

    print("\nTesting...")
    status, message = conn.test_connection()
    if status is True:
        console.print("[bold green]\nConnection success!\n")
    else:
        autoapi_log.debug("<<< Exiting connections_test(args=%s)", args)
        console.print(f"[bold][red]\nConnection failed![/bold]\n{message}\n")
