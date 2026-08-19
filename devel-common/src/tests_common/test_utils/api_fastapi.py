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
from uuid import UUID

from airflow.models import DagRun, Log
from airflow.models.dagrun import DagRunNote
from airflow.models.taskinstance import TaskInstanceNote
from airflow_shared.secrets_masker import DEFAULT_SENSITIVE_FIELDS
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

sensitive_fields = DEFAULT_SENSITIVE_FIELDS


def _masked_value_check(data, sensitive_fields):
    """
    Recursively check if sensitive fields are properly masked.

    :param data: JSON object (dict, list, or value)
    :param sensitive_fields: Set of sensitive field names
    """
    autoapi_log.debug(">>> Entering _masked_value_check(data=%s,sensitive_fields=%s)", data, sensitive_fields)
    if isinstance(data, dict):
        for key, value in data.items():
            if key in sensitive_fields:
                assert value == "***", f"Expected masked value for {key}, but got {value}"
            else:
                _masked_value_check(value, sensitive_fields)
    elif isinstance(data, list):
        for item in data:
            _masked_value_check(item, sensitive_fields)
            autoapi_log.debug("<<< Exiting _masked_value_check(data=%s,sensitive_fields=%s)", data, sensitive_fields)


def _check_last_log(session, dag_id, event, logical_date, expected_extra=None, check_masked=False):
    autoapi_log.debug(">>> Entering _check_last_log(session=%s,dag_id=%s,event=%s,logical_date=%s,expected_extra=%s,check_masked=%s)", session, dag_id, event, logical_date, expected_extra, check_masked)
    import time; __log_start = time.time()
    from sqlalchemy import select

    autoapi_log.debug("_check_last_log(session=%s,dag_id=%s,event=%s,logical_date=%s,expected_extra=%s,check_masked=%s): logs → %s", session, dag_id, event, logical_date, expected_extra, check_masked, logs)
    logs = session.execute(
        select(
            Log.dag_id,
            Log.task_id,
            Log.event,
            Log.logical_date,
            Log.owner,
            Log.extra,
        )
        .where(
            Log.dag_id == dag_id,
            Log.event == event,
            Log.logical_date == logical_date,
        )
        .order_by(Log.dttm.desc())
        .limit(1)
    ).all()
    autoapi_log.info("_check_last_log(session,dag_id,event,logical_date,expected_extra,check_masked)=%s,%s,%s,%s,%s,%s: query operation took %s ms", session, dag_id, event, logical_date, expected_extra, check_masked, int((time.time() - __log_start) * 1000))
    assert len(logs) == 1
    assert logs[0].extra
    if expected_extra:
        assert json.loads(logs[0].extra) == expected_extra
    if check_masked:
        extra_json = json.loads(logs[0].extra)
        autoapi_log.debug("_check_last_log(session=%s,dag_id=%s,event=%s,logical_date=%s,expected_extra=%s,check_masked=%s): extra_json → %s", session, dag_id, event, logical_date, expected_extra, check_masked, extra_json)
        _masked_value_check(extra_json, sensitive_fields)
        autoapi_log.debug("<<< Exiting _check_last_log(session=%s,dag_id=%s,event=%s,logical_date=%s,expected_extra=%s,check_masked=%s)", session, dag_id, event, logical_date, expected_extra, check_masked)


def _check_dag_run_note(session, dr_id, note_data):
    autoapi_log.debug(">>> Entering _check_dag_run_note(session=%s,dr_id=%s,note_data=%s)", session, dr_id, note_data)
    from sqlalchemy import select

    autoapi_log.debug("_check_dag_run_note(session=%s,dr_id=%s,note_data=%s): dr_note → %s", session, dr_id, note_data, dr_note)
    dr_note = session.scalar(
        select(DagRunNote).join(DagRun, DagRunNote.dag_run_id == DagRun.id).where(DagRun.run_id == dr_id)
    )
    autoapi_log.info("_check_dag_run_note(session,dr_id,note_data)=%s,%s,%s: database operation took %s ms", session, dr_id, note_data, int((time.time() - __log_start) * 1000))
    if note_data is None:
        assert dr_note is None
    else:
        assert dr_note.user_id == note_data.get("user_id")
        assert dr_note.content == note_data.get("content")
        autoapi_log.debug("<<< Exiting _check_dag_run_note(session=%s,dr_id=%s,note_data=%s)", session, dr_id, note_data)


def _check_task_instance_note(session, ti_id, note_data):
    autoapi_log.debug(">>> Entering _check_task_instance_note(session=%s,ti_id=%s,note_data=%s)", session, ti_id, note_data)
    from sqlalchemy import select

    autoapi_log.info("_check_task_instance_note(session,ti_id,note_data)=%s,%s,%s: find operation took %s ms", session, ti_id, note_data, int((time.time() - __log_start) * 1000))
    if isinstance(ti_id, str):
        ti_id = UUID(ti_id)
        autoapi_log.debug("_check_task_instance_note(session=%s,ti_id=%s,note_data=%s): ti_id → %s", session, ti_id, note_data, ti_id)
        autoapi_log.debug("_check_task_instance_note(session=%s,ti_id=%s,note_data=%s): ti_note → %s", session, ti_id, note_data, ti_note)
    ti_note = session.scalar(select(TaskInstanceNote).where(TaskInstanceNote.ti_id == ti_id))
    if note_data is None:
        assert ti_note is None
    else:
        # Had to add this refresh because TestPatchTaskInstance::test_set_note_should_respond_200_mapped_task_instance_with_rtif
        # was failing for map index = 2. Unless I force refresh ti_note, it was returning the old value.
        # Even if I reverse the order of map indexes, only the map index 2 was returning older value.
        session.refresh(ti_note)
        assert ti_note.content == note_data["content"]
        autoapi_log.debug("<<< Exiting _check_task_instance_note(session=%s,ti_id=%s,note_data=%s)", session, ti_id, note_data)
        assert ti_note.user_id == note_data["user_id"]
