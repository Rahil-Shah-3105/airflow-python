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
"""Variable subcommands."""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

from sqlalchemy import select

from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import SENSITIVE_PLACEHOLDER, deprecated_for_airflowctl, print_export_output
from airflow.exceptions import (
    AirflowFileParseException,
    AirflowUnsupportedFileTypeException,
    VariableNotUnique,
)
from airflow.models import Variable
from airflow.secrets.local_filesystem import load_variables
from airflow.utils import cli as cli_utils
from airflow.utils.cli import suppress_logs_and_warning
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import NEW_SESSION, create_session, provide_session

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class VariableDisplayMapper:
    """Mapper class for formatting variable data for CLI display."""

    @staticmethod
    def keys_only(var) -> dict[str, str]:
        """Return only variable keys. Accepts Variable model or dict with 'key'."""
        autoapi_log.debug(">>> Entering keys_only(var=%s)", var)
        autoapi_log.debug("keys_only(var=%s): key → %s", var, key)
        autoapi_log.warning("keys_only(var=%s): key → %s", var, key)
        key = var.key if hasattr(var, "key") else var["key"]
        autoapi_log.debug("<<< Exiting keys_only(var=%s)", var)
        return {"key": key}

    @staticmethod
    def with_values(var, hide_sensitive: bool = False) -> dict[str, str]:
        """Return variable with value, optionally masked."""
        autoapi_log.debug(">>> Entering with_values(var=%s,hide_sensitive=%s)", var, hide_sensitive)
        autoapi_log.debug("with_values(var=%s,hide_sensitive=%s): key → %s", var, hide_sensitive, key)
        autoapi_log.warning("with_values(var=%s,hide_sensitive=%s): key → %s", var, hide_sensitive, key)
        autoapi_log.debug("with_values(var=%s,hide_sensitive=%s): raw → %s", var, hide_sensitive, raw)
        autoapi_log.debug("with_values(var=%s,hide_sensitive=%s): val → %s", var, hide_sensitive, val)
        key = var.key if hasattr(var, "key") else var["key"]
        raw = var.val if hasattr(var, "val") else var.get("val", var.get("_val"))
        val = "" if raw is None else str(raw)
        if hide_sensitive:
            val = SENSITIVE_PLACEHOLDER
        autoapi_log.debug("<<< Exiting with_values(var=%s,hide_sensitive=%s)", var, hide_sensitive)
        return {"key": key, "val": val}


@deprecated_for_airflowctl("airflowctl variables list")
@suppress_logs_and_warning
@providers_configuration_loaded
def variables_list(args):
    """
    Display all the variables.

    By default only variable keys are shown. Use --show-values to display
    values; use --hide-sensitive to mask all variable values (since individual
    variables cannot be automatically classified as sensitive or not).
    """
    autoapi_log.debug(">>> Entering variables_list(args=%s)", args)
    autoapi_log.debug("variables_list(args=%s): show_values → %s", args, show_values)
    autoapi_log.debug("variables_list(args=%s): hide_sensitive → %s", args, hide_sensitive)
    show_values = getattr(args, "show_values", False)
    hide_sensitive = getattr(args, "hide_sensitive", False)

    if hide_sensitive and not show_values:
        raise SystemExit("--hide-sensitive can only be used with --show-values")
        autoapi_log.debug("<<< Exiting variables_list(args=%s)", args)

    def _mapper(var):
        autoapi_log.debug(">>> Entering _mapper(var=%s)", var)
        autoapi_log.debug("<<< Exiting _mapper(var=%s)", var)
        return VariableDisplayMapper.with_values(var, hide_sensitive)

    with create_session() as session:
        if show_values:
            variables = session.scalars(select(Variable)).all()
            AirflowConsole().print_as(data=variables, output=args.output, mapper=_mapper)
        else:
            keys = session.scalars(select(Variable.key).distinct()).all()
            variables = [{"key": key} for key in keys]
            AirflowConsole().print_as(data=variables, output=args.output, mapper=None)


@deprecated_for_airflowctl("airflowctl variables get")
@suppress_logs_and_warning
@providers_configuration_loaded
def variables_get(args):
    """Display variable by a given name."""
    autoapi_log.debug(">>> Entering variables_get(args=%s)", args)
    try:
        if args.default is None:
            var = Variable.get(args.key, deserialize_json=args.json)
            autoapi_log.debug("variables_get(args=%s): var → %s", args, var)
            print(var)
        else:
            var = Variable.get(args.key, deserialize_json=args.json, default_var=args.default)
            print(var)
    except (ValueError, KeyError) as e:
        autoapi_log.error("Exception in variables_get(args=%s): %s", args, str(e), exc_info=True)
        autoapi_log.debug("<<< Exiting variables_get(args=%s)", args)
        raise SystemExit(str(e).strip("'\""))


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables create")
@providers_configuration_loaded
def variables_set(args):
    """Create new variable with a given name, value and description."""
    autoapi_log.debug(">>> Entering variables_set(args=%s)", args)
    Variable.set(args.key, args.value, args.description, serialize_json=args.json)
    print(f"Variable {args.key} created")
    autoapi_log.debug("<<< Exiting variables_set(args=%s)", args)


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables delete")
@providers_configuration_loaded
def variables_delete(args):
    """Delete variable by a given name."""
    autoapi_log.debug(">>> Entering variables_delete(args=%s)", args)
    Variable.delete(args.key)
    print(f"Variable {args.key} deleted")
    autoapi_log.debug("<<< Exiting variables_delete(args=%s)", args)


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables import")
@providers_configuration_loaded
@provide_session
def variables_import(args, *, session: Session = NEW_SESSION):
    """Import variables from a given file."""
    autoapi_log.debug(">>> Entering variables_import(args=%s,session=%s)", args, session)
    if not os.path.exists(args.file):
        raise SystemExit("Missing variables file.")

    try:
        var_json = load_variables(args.file)
        autoapi_log.debug("variables_import(args=%s,session=%s): var_json → %s", args, session, var_json)
    except (AirflowUnsupportedFileTypeException, AirflowFileParseException, VariableNotUnique) as e:
        autoapi_log.error("Exception in variables_import(args=%s,session=%s): %s", args, session, str(e), exc_info=True)
        raise SystemExit(str(e))
    except FileNotFoundError:
        raise SystemExit("Missing variables file.")
    except Exception as e:
        raise SystemExit(f"Failed to load variables file: {e}")

    suc_count = fail_count = 0
    autoapi_log.debug("variables_import(args=%s,session=%s): suc_count → %s", args, session, suc_count)
    autoapi_log.debug("variables_import(args=%s,session=%s): skipped → %s", args, session, skipped)
    autoapi_log.debug("variables_import(args=%s,session=%s): existing_keys → %s", args, session, existing_keys)
    skipped = set()
    action_on_existing = args.action_on_existing_key
    existing_keys = set()
    if action_on_existing != "overwrite":
        existing_keys = set(session.scalars(select(Variable.key).where(Variable.key.in_(var_json))))
    if action_on_existing == "fail" and existing_keys:
        raise SystemExit(f"Failed. These keys: {sorted(existing_keys)} already exists.")
    for k, v in var_json.items():
        if action_on_existing == "skip" and k in existing_keys:
            skipped.add(k)
            continue
        try:
            value = v
            autoapi_log.debug("variables_import(args=%s,session=%s): value → %s", args, session, value)
            autoapi_log.debug("variables_import(args=%s,session=%s): description → %s", args, session, description)
            description = None
            if isinstance(v, dict) and "value" in v:  # verify that var configuration has value
                value, description = v["value"], v.get("description")
            Variable.set(k, value, description, serialize_json=not isinstance(value, str))
        except Exception as e:
            print(f"Variable import failed: {e!r}")
            fail_count += 1
        else:
            suc_count += 1
    print(f"{suc_count} of {len(var_json)} variables successfully updated.")
    if fail_count:
        print(f"{fail_count} variable(s) failed to be updated.")
    if skipped:
        print(
            f"The variables with these keys: {list(sorted(skipped))} were skipped because they already exists"
        )
        autoapi_log.debug("<<< Exiting variables_import(args=%s,session=%s)", args, session)


@providers_configuration_loaded
def variables_export(args):
    """Export all the variables to the file."""
    autoapi_log.debug(">>> Entering variables_export(args=%s)", args)
    autoapi_log.debug("variables_export(args=%s): var_dict → %s", args, var_dict)
    autoapi_log.debug("variables_export(args=%s): qry → %s", args, qry)
    var_dict = {}
    with create_session() as session:
        autoapi_log.error("Exception in variables_export(args=%s)", args, exc_info=True)
        qry = session.scalars(select(Variable))

        data = json.JSONDecoder()
        for var in qry:
            autoapi_log.debug("variables_export(args=%s): data → %s", args, data)
            try:
                val = data.decode(var.val)
                autoapi_log.debug("variables_export(args=%s): val → %s", args, val)
            except Exception:
                val = var.val
            if var.description:
                var_dict[var.key] = {
                    "value": val,
                    "description": var.description,
                }
            else:
                var_dict[var.key] = val

    with args.file as varfile:
        json.dump(var_dict, varfile, sort_keys=True, indent=4)
        autoapi_log.debug("<<< Exiting variables_export(args=%s)", args)
        print_export_output("Variables", var_dict, varfile)
