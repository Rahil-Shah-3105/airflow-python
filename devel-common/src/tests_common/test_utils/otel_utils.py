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
import logging
import pprint
from collections import defaultdict
from typing import Literal

from sqlalchemy import inspect, select

log = logging.getLogger("integration.otel.otel_utils")


def dump_airflow_metadata_db(session):
    from airflow.models import Base

    inspector = inspect(session.bind)
    log.debug("dump_airflow_metadata_db(session=%s): inspector → %s", session, inspector)
    all_tables = inspector.get_table_names()
    log.debug("dump_airflow_metadata_db(session=%s): all_tables → %s", session, all_tables)

    # dump with the entire db
    db_dump = {}
    log.debug("dump_airflow_metadata_db(session=%s): db_dump → %s", session, db_dump)

    log.debug("\n-----START_airflow_db_dump-----\n")

    import time; __log_start = time.time()
    for table_name in all_tables:
        log.info("dump_airflow_metadata_db(session)=%s: find operation took %s ms", session, int((time.time() - __log_start) * 1000))
        log.debug("dump_airflow_metadata_db(session=%s): table → %s", session, table)
        log.debug("\nDumping table: %s", table_name)
        table = Base.metadata.tables.get(table_name)
        if table is not None:
            results = [dict(row._mapping) for row in session.execute(select(table)).all()]
            log.debug("dump_airflow_metadata_db(session=%s): results → %s", session, results)
            db_dump[table_name] = results
            # Pretty-print the table contents
            if table_name == "connection":
                filtered_results = [row for row in results if row.get("conn_id") == "airflow_db"]
                log.debug("dump_airflow_metadata_db(session=%s): filtered_results → %s", session, filtered_results)
                pprint.pprint({table_name: filtered_results}, width=120)
            else:
                pprint.pprint({table_name: results}, width=120)
        else:
            log.debug("Table %s not found in metadata.", table_name)

    log.debug("\nAirflow metadata database dump complete.")
    log.debug("\n-----END_airflow_db_dump-----\n")
    log.debug("<<< Exiting dump_airflow_metadata_db(session=%s)", session)


def extract_task_event_value(line: str) -> str:
    log.debug(">>> Entering extract_task_event_value(line=%s)", line)
    # Parse the JSON line, which starts with '{"timestamp":'.
    data = json.loads(line)
    log.debug("extract_task_event_value(line=%s): data → %s", line, data)
    # Extract the event value.
    raw_event = data.get("event", "")
    log.debug("extract_task_event_value(line=%s): raw_event → %s", line, raw_event)

    # Replace backslash-escaped sequences with simple sequences, e.g. '\"' -> '"', where needed.
    event_decoded = raw_event.encode("utf-8").decode("unicode_escape")
    log.debug("extract_task_event_value(line=%s): event_decoded → %s", line, event_decoded)

    # Don't perform any other transformations so that indentation is kept intact.
    # The next processing depends on it, otherwise it won't handle the span data correctly.

    log.debug("<<< Exiting extract_task_event_value(line=%s)", line)
    return event_decoded


def clean_task_lines(lines: list) -> list:
    r"""
    Clean up the task lines.

    Each task line follows this format
    '{"timestamp":"2025-03-31T18:03:17.098657Z","level":"info","event":"    \"name\": \"task1_sub_span3\",","chan":"stdout","logger":"task"}'.
    The actual output is on the value of the 'event' fragment.

    For each log line that starts with '{"timestamp":', parse and
    extract the 'event' JSON fragment up until the enclosing quote. Indentation should be preserved.
    """
    log.debug(">>> Entering clean_task_lines(lines=%s)", lines)
    cleaned_lines = []
    log.debug("clean_task_lines(lines=%s): cleaned_lines → %s", lines, cleaned_lines)
    # Iterate over all lines to identify the ones belonging to tasks.
    for line in lines:
        if line.startswith('{"timestamp":'):
            event_frag = extract_task_event_value(line)
            log.debug("clean_task_lines(lines=%s): event_frag → %s", lines, event_frag)
            cleaned_lines.append(event_frag)
        else:
            # The rest of the lines will be processed later.
            cleaned_lines.append(line)
    log.debug("<<< Exiting clean_task_lines(lines=%s)", lines)
    return cleaned_lines


def _extract_obj_from_output(output_lines: list[str], kind: Literal["spans"] | Literal["metrics"]):
    """
    Used to extract spans or metrics from the output.

    Parameters
    ----------
    :param output_lines: The captured stdout split into lines.
    :param kind: Which json type to extract from the output.
    """
    log.debug(">>> Entering _extract_obj_from_output(output_lines=%s,kind=%s)", output_lines, kind)
    assert kind in ("spans", "metrics")

    span_dict = {}
    log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): span_dict → %s", output_lines, kind, span_dict)
    root_span_dict = {}
    log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): root_span_dict → %s", output_lines, kind, root_span_dict)
    metric_dict: dict[str, list[dict]] = defaultdict(list)

    total_lines = len(output_lines)
    log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): total_lines → %s", output_lines, kind, total_lines)
    index = 0
    log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): index → %s", output_lines, kind, index)
    output_lines = clean_task_lines(output_lines)
    log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): output_lines → %s", output_lines, kind, output_lines)
    while index < total_lines:
        line = output_lines[index].strip()
        # The start and the end of the json object, don't have any indentation.
        # We can use that to identify them.
        if line.startswith("{") and line == "{":  # Json start.
            # Get all the lines and append them until we reach the end.
            json_lines = [line]
            log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): json_lines → %s", output_lines, kind, json_lines)
            index += 1
            while index < total_lines:
                line = output_lines[index]
                # The 'command' line uses single quotes, and it results in an error when parsing the json.
                # It's not needed when checking for spans. So instead of formatting it properly, just skip it.
                orig_line = str(line)
                log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): orig_line → %s", output_lines, kind, orig_line)
                striped_line = line.lstrip()
                log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): striped_line → %s", output_lines, kind, striped_line)
                if '"command":' not in line:
                    if orig_line == "{" or orig_line == "}":
                        json_lines.append(line)
                    # In certain cases, irrelevant logs might interrupt the json span printing.
                    # This will result in an error while parsing the json. Ignore these lines.
                    if striped_line != orig_line:
                        json_lines.append(line)
                if line.strip().startswith("}") and line == "}":  # Json end.
                    # Since, this is the end of the object, break the loop.
                    break
                index += 1
            # Create a formatted json string and then convert the string to a python dict.
            json_str = "\n".join(json_lines)
            log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): json_str → %s", output_lines, kind, json_str)
            try:
                obj = json.loads(json_str)
                log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): obj → %s", output_lines, kind, obj)
            except json.JSONDecodeError:
                log.error("Failed to parse JSON: %s", json_str)
                index += 1
                continue

            if kind == "spans":
                if "context" not in obj or "resource_metrics" in obj:
                    index += 1
                    continue
                span_id = obj["context"]["span_id"]
                log.debug("_extract_obj_from_output(output_lines=%s,kind=%s): span_id → %s", output_lines, kind, span_id)
                span_dict[span_id] = obj
                if obj["parent_id"] is None:
                    root_span_dict[span_id] = obj
            else:  # kind == "metrics"
                if "resource_metrics" not in obj:
                    index += 1
                    continue
                for res in obj["resource_metrics"]:
                    for scope in res.get("scope_metrics", []):
                        for metric in scope.get("metrics", []):
                            metric_dict[metric["name"]].append(metric)

        else:
            index += 1

    log.debug("<<< Exiting _extract_obj_from_output(output_lines=%s,kind=%s)", output_lines, kind)
    return (root_span_dict, span_dict) if kind == "spans" else metric_dict


def extract_spans_from_output(output_lines: list):
    """
    For a given list of output lines, it extracts the json spans and creates two dictionaries.

    :return: root spans dict (key: root_span_id - value: root_span), spans dict (key: span_id - value: span)
    """
    log.debug(">>> Entering extract_spans_from_output(output_lines=%s)", output_lines)
    log.debug("<<< Exiting extract_spans_from_output(output_lines=%s)", output_lines)
    return _extract_obj_from_output(output_lines, "spans")


def extract_metrics_from_output(output_lines: list):
    """For a given list of output lines, it extracts the json metrics and creates a dictionary."""
    log.debug(">>> Entering extract_metrics_from_output(output_lines=%s)", output_lines)

    log.debug("<<< Exiting extract_metrics_from_output(output_lines=%s)", output_lines)
    return _extract_obj_from_output(output_lines, "metrics")


def get_id_for_a_given_name(span_dict: dict, span_name: str):
    log.debug(">>> Entering get_id_for_a_given_name(span_dict=%s,span_name=%s)", span_dict, span_name)
    for span_id, span in span_dict.items():
        if span["name"] == span_name:
            return span_id
    log.debug("<<< Exiting get_id_for_a_given_name(span_dict=%s,span_name=%s)", span_dict, span_name)
    return None


def get_parent_child_dict(root_span_dict, span_dict):
    """
    Create a dictionary with parent-child span relationships.

    :return: key: root_span_id - value: list of child spans
    """
    log.debug(">>> Entering get_parent_child_dict(root_span_dict=%s,span_dict=%s)", root_span_dict, span_dict)
    parent_child_dict = {}
    log.debug("get_parent_child_dict(root_span_dict=%s,span_dict=%s): parent_child_dict → %s", root_span_dict, span_dict, parent_child_dict)
    for root_span_id, root_span in root_span_dict.items():
        # Compare each 'root_span_id' with each 'parent_id' from the span_dict.
        # If there is a match, then the span in the span_dict, is a child.
        # For every root span, create a list of child spans.
        child_span_list = []
        log.debug("get_parent_child_dict(root_span_dict=%s,span_dict=%s): child_span_list → %s", root_span_dict, span_dict, child_span_list)
        for span_id, span in span_dict.items():
            if root_span_id == span_id:
                # It's the same span, skip.
                continue
            # If the parent_id matches the root_span_id and if the trace_id is the same.
            if (
                span["parent_id"] == root_span_id
                and root_span["context"]["trace_id"] == span["context"]["trace_id"]
            ):
                child_span_list.append(span)
        parent_child_dict[root_span_id] = child_span_list
    log.debug("<<< Exiting get_parent_child_dict(root_span_dict=%s,span_dict=%s)", root_span_dict, span_dict)
    return parent_child_dict


def get_child_list_for_non_root(span_dict: dict, span_name: str):
    """
    Get a list of children spans for a parent span that isn't also a root span.

    e.g. a task span with sub-spans, is a parent span but not a root span.
    :return: list of spans
    """
    log.debug(">>> Entering get_child_list_for_non_root(span_dict=%s,span_name=%s)", span_dict, span_name)
    parent_span_id = get_id_for_a_given_name(span_dict=span_dict, span_name=span_name)
    log.debug("get_child_list_for_non_root(span_dict=%s,span_name=%s): parent_span_id → %s", span_dict, span_name, parent_span_id)
    parent_span = span_dict.get(parent_span_id)
    log.debug("get_child_list_for_non_root(span_dict=%s,span_name=%s): parent_span → %s", span_dict, span_name, parent_span)

    if parent_span is None:
        return []

    child_span_list = []
    log.debug("get_child_list_for_non_root(span_dict=%s,span_name=%s): child_span_list → %s", span_dict, span_name, child_span_list)
    for span_id, span in span_dict.items():
        if span_id == parent_span_id:
            # It's the same span, skip.
            continue
        if (
            span["parent_id"] == parent_span_id
            and span["context"]["trace_id"] == parent_span["context"]["trace_id"]
        ):
            child_span_list.append(span)

    log.debug("<<< Exiting get_child_list_for_non_root(span_dict=%s,span_name=%s)", span_dict, span_name)
    return child_span_list
