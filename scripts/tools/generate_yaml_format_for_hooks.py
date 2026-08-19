#!/usr/bin/env python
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
"""
Generate conn-fields and ui-field-behaviour for provider.yaml from Python hooks.

This script requires the Airflow development environment with all workspace
modules available.

Usage:
    python scripts/generate_yaml_format_for_hooks.py --provider google
    python scripts/generate_yaml_format_for_hooks.py --provider google --update-yaml
    python scripts/generate_yaml_format_for_hooks.py --hook-class airflow.providers.http.hooks.http.HttpHook
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml
from airflow_breeze.utils.console import get_console
import logging
logger = logging.getLogger(__name__)

AIRFLOW_ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(AIRFLOW_ROOT))
sys.path.insert(0, str(AIRFLOW_ROOT / "dev" / "breeze" / "src"))

console = get_console()


def extract_conn_fields(widgets, connection_type):
    """Get conn-fields from hook widgets."""
    logger.debug(">>> Entering extract_conn_fields(widgets=%s,connection_type=%s)", widgets, connection_type)
    conn_fields = {}
    logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): conn_fields → %s", widgets, connection_type, conn_fields)
    prefix = f"extra__{connection_type}__"
    logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): prefix → %s", widgets, connection_type, prefix)

    for field_key, field_widget in widgets.items():
        field_name = field_key[len(prefix) :] if field_key.startswith(prefix) else field_key
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): field_name → %s", widgets, connection_type, field_name)

        field_class = getattr(field_widget, "field_class", None)
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): field_class → %s", widgets, connection_type, field_class)
        if not field_class:
            continue

        field_class_name = field_class.__name__
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): field_class_name → %s", widgets, connection_type, field_class_name)
        args = getattr(field_widget, "args", ())
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): args → %s", widgets, connection_type, args)
        kwargs = getattr(field_widget, "kwargs", {})
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): kwargs → %s", widgets, connection_type, kwargs)

        label = str(args[0]) if args else field_name.replace("_", " ").title()
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): label → %s", widgets, connection_type, label)

        # Use ["type", "null"] to make fields optional (nullable) by default.
        # This matches the legacy behavior where all extra fields are optional.
        if "Boolean" in field_class_name:
            schema = {"type": ["boolean", "null"]}
            logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): schema → %s", widgets, connection_type, schema)
        elif "Integer" in field_class_name:
            schema = {"type": ["integer", "null"]}
        elif "Password" in field_class_name:
            schema = {"type": ["string", "null"], "format": "password"}
        else:
            schema = {"type": ["string", "null"]}

        if kwargs.get("default") is not None:
            schema["default"] = kwargs["default"]

        # Extract enum constraints from any_of() / AnyOf validators
        validators = kwargs.get("validators", [])
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): validators → %s", widgets, connection_type, validators)
        for validator in validators:
            if hasattr(validator, "values_formatter") and hasattr(validator, "values"):
                schema["enum"] = list(validator.values)

        yaml_field = {"label": label, "schema": schema}
        logger.debug("extract_conn_fields(widgets=%s,connection_type=%s): yaml_field → %s", widgets, connection_type, yaml_field)

        if kwargs.get("description"):
            yaml_field["description"] = kwargs["description"]

        conn_fields[field_name] = yaml_field

    logger.debug("<<< Exiting extract_conn_fields(widgets=%s,connection_type=%s)", widgets, connection_type)
    return conn_fields


def extract_ui_behaviour(hook_class):
    """Get ui-field-behaviour from hook."""
    logger.debug(">>> Entering extract_ui_behaviour(hook_class=%s)", hook_class)
    if not hasattr(hook_class, "get_ui_field_behaviour"):
        return None
    if "get_ui_field_behaviour" not in hook_class.__dict__:
        return None

    behaviour = hook_class.get_ui_field_behaviour()
    logger.debug("extract_ui_behaviour(hook_class=%s): behaviour → %s", hook_class, behaviour)
    if not behaviour:
        return None

    yaml_behaviour = {}
    logger.debug("extract_ui_behaviour(hook_class=%s): yaml_behaviour → %s", hook_class, yaml_behaviour)
    if behaviour.get("hidden_fields"):
        yaml_behaviour["hidden-fields"] = behaviour["hidden_fields"]
    if behaviour.get("relabeling"):
        yaml_behaviour["relabeling"] = behaviour["relabeling"]
    if behaviour.get("placeholders"):
        yaml_behaviour["placeholders"] = behaviour["placeholders"]

    logger.debug("<<< Exiting extract_ui_behaviour(hook_class=%s)", hook_class)
    return yaml_behaviour or None


def extract_from_hook(hook_class_name):
    """Get metadata from hook class."""
    logger.debug(">>> Entering extract_from_hook(hook_class_name=<redacted>)")
    from airflow._shared.module_loading import import_string

    try:
        hook_class = import_string(hook_class_name)
        logger.debug("extract_from_hook(hook_class_name=<redacted>): hook_class → %s", hook_class)
    except Exception as e:
        console.print(f"Error importing {hook_class_name}: {e}")
        return None, None, None

    connection_type = getattr(hook_class, "conn_type", None)
    logger.debug("extract_from_hook(hook_class_name=<redacted>): connection_type → %s", connection_type)
    if not connection_type:
        return None, None, None

    conn_fields = None
    logger.debug("extract_from_hook(hook_class_name=<redacted>): conn_fields → %s", conn_fields)
    if (
        hasattr(hook_class, "get_connection_form_widgets")
        and "get_connection_form_widgets" in hook_class.__dict__
    ):
        try:
            widgets = hook_class.get_connection_form_widgets()
            logger.debug("extract_from_hook(hook_class_name=<redacted>): widgets → %s", widgets)
            if widgets:
                conn_fields = extract_conn_fields(widgets, connection_type)
        except Exception as e:
            console.print(f"Error extracting widgets from {hook_class_name}: {e}")

    ui_behaviour = extract_ui_behaviour(hook_class)
    logger.debug("extract_from_hook(hook_class_name=<redacted>): ui_behaviour → %s", ui_behaviour)

    logger.debug("<<< Exiting extract_from_hook(hook_class_name=<redacted>)")
    return conn_fields, ui_behaviour, connection_type


def find_provider_yaml(provider_name):
    """Find provider.yaml file."""
    logger.debug(">>> Entering find_provider_yaml(provider_name=%s)", provider_name)
    path = AIRFLOW_ROOT / "providers" / provider_name / "provider.yaml"
    logger.debug("find_provider_yaml(provider_name=%s): path → %s", provider_name, path)
    logger.debug("<<< Exiting find_provider_yaml(provider_name=%s)", provider_name)
    return path if path.exists() else None


def get_hooks_from_provider(provider_name):
    """Get hook classes from provider.yaml."""
    logger.debug(">>> Entering get_hooks_from_provider(provider_name=%s)", provider_name)
    provider_yaml = find_provider_yaml(provider_name)
    logger.debug("get_hooks_from_provider(provider_name=%s): provider_yaml → %s", provider_name, provider_yaml)
    if not provider_yaml:
        return []

    with open(provider_yaml) as f:
        logger.error("Exception in get_hooks_from_provider(provider_name=%s)", provider_name, exc_info=True)
        data = yaml.safe_load(f)

    logger.debug("<<< Exiting get_hooks_from_provider(provider_name=%s)", provider_name)
    return [conn["hook-class-name"] for conn in data.get("connection-types", []) if "hook-class-name" in conn]


def update_provider_yaml(provider_name, hook_metadata):
    """Update provider.yaml with extracted metadata."""
    logger.debug(">>> Entering update_provider_yaml(provider_name=%s,hook_metadata=%s)", provider_name, hook_metadata)
    provider_yaml = find_provider_yaml(provider_name)
    logger.debug("update_provider_yaml(provider_name=%s,hook_metadata=%s): provider_yaml → %s", provider_name, hook_metadata, provider_yaml)
    if not provider_yaml:
        console.print(f"Provider yaml not found for {provider_name}")
        return False

    with open(provider_yaml) as f:
        logger.error("Exception in update_provider_yaml(provider_name=%s,hook_metadata=%s)", provider_name, hook_metadata, exc_info=True)
        data = yaml.safe_load(f)

        import time; __log_start = time.time()
    updated = False
    logger.debug("update_provider_yaml(provider_name=%s,hook_metadata=%s): updated → %s", provider_name, hook_metadata, updated)
    for conn in data.get("connection-types", []):
        logger.info("update_provider_yaml(provider_name,hook_metadata)=%s,%s: find operation took %s ms", provider_name, hook_metadata, int((time.time() - __log_start) * 1000))
        hook_class = conn.get("hook-class-name")
        logger.debug("update_provider_yaml(provider_name=%s,hook_metadata=%s): hook_class → %s", provider_name, hook_metadata, hook_class)
        if hook_class not in hook_metadata:
            continue

        conn_fields, ui_behaviour, _ = hook_metadata[hook_class]

        if ui_behaviour:
            conn["ui-field-behaviour"] = ui_behaviour
            updated = True

        if conn_fields:
            conn["conn-fields"] = conn_fields
            updated = True

    if updated:
        with open(provider_yaml, "w") as f:
            yaml.dump(data, f, default_flow_style=False, sort_keys=False, allow_unicode=True)
        console.print(f"Updated {provider_yaml}")
        return True

    logger.debug("<<< Exiting update_provider_yaml(provider_name=%s,hook_metadata=%s)", provider_name, hook_metadata)
    return False


def format_output(hook_class_name, conn_fields, ui_behaviour, connection_type):
    """Format extracted metadata for display."""
    logger.debug(">>> Entering format_output(hook_class_name=<redacted>,conn_fields=%s,ui_behaviour=%s,connection_type=%s)", conn_fields, ui_behaviour, connection_type)
    lines = [f"# {hook_class_name} (connection_type: {connection_type})"]
    logger.debug("format_output(hook_class_name=<redacted>,conn_fields=%s,ui_behaviour=%s,connection_type=%s): lines → %s", conn_fields, ui_behaviour, connection_type, lines)

    if ui_behaviour:
        lines.append("ui-field-behaviour:")
        ui_yaml = yaml.dump(ui_behaviour, default_flow_style=False, sort_keys=False)
        logger.debug("format_output(hook_class_name=<redacted>,conn_fields=%s,ui_behaviour=%s,connection_type=%s): ui_yaml → %s", conn_fields, ui_behaviour, connection_type, ui_yaml)
        lines.extend(f"  {line}" for line in ui_yaml.rstrip().split("\n"))
        lines.append("")

    if conn_fields:
        lines.append("conn-fields:")
        fields_yaml = yaml.dump(conn_fields, default_flow_style=False, sort_keys=False)
        logger.debug("format_output(hook_class_name=<redacted>,conn_fields=%s,ui_behaviour=%s,connection_type=%s): fields_yaml → %s", conn_fields, ui_behaviour, connection_type, fields_yaml)
        lines.extend(f"  {line}" for line in fields_yaml.rstrip().split("\n"))

    logger.debug("<<< Exiting format_output(hook_class_name=<redacted>,conn_fields=%s,ui_behaviour=%s,connection_type=%s)", conn_fields, ui_behaviour, connection_type)
    return "\n".join(lines)


def main():
    logger.debug(">>> Entering main()")
    parser = argparse.ArgumentParser(description="Generate yaml from hook metadata")
    logger.debug("main(): parser → %s", parser)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--provider", help="Provider name (e.g., google, docker)")
    logger.debug("main(): group → %s", group)
    group.add_argument("--hook-class", help="Full hook class name")
    parser.add_argument(
        "--update-yaml", action="store_true", help="Update provider.yaml (only with --provider)"
    )

    args = parser.parse_args()
    logger.debug("main(): args → %s", args)

    if args.hook_class:
        hooks = [args.hook_class]
        logger.debug("main(): hooks → %s", hooks)
        provider_name = None
        logger.debug("main(): provider_name → %s", provider_name)
    else:
        hooks = get_hooks_from_provider(args.provider)
        provider_name = args.provider

    if not hooks:
        console.print(f"No hooks found for provider {args.provider}")
        return 1

    hook_metadata = {}
    logger.debug("main(): hook_metadata → %s", hook_metadata)
    output_lines = []
    logger.debug("main(): output_lines → %s", output_lines)

    for hook_class_name in hooks:
        console.print(f"\nProcessing: {hook_class_name}")
        conn_fields, ui_behaviour, connection_type = extract_from_hook(hook_class_name)

        if conn_fields or ui_behaviour:
            hook_metadata[hook_class_name] = (conn_fields, ui_behaviour, connection_type)
            output = format_output(hook_class_name, conn_fields, ui_behaviour, connection_type)
            logger.debug("main(): output → %s", output)
            output_lines.append(output)
        else:
            console.print("No metadata found")

    if not output_lines:
        console.print("\nNo metadata extracted")
        return 1

    full_output = "\n" * 2 + " ".join(output_lines)
    logger.debug("main(): full_output → %s", full_output)

    if args.update_yaml:
        if not provider_name:
            console.print("\n--update-yaml only works with --provider")
            return 1
        if update_provider_yaml(provider_name, hook_metadata):
            console.print("\nProvider yaml updated")
        else:
            console.print("\nFailed to update provider yaml")
    else:
        console.print(full_output)

    logger.debug("<<< Exiting main()")
    return 0


if __name__ == "__main__":
    sys.exit(main())
