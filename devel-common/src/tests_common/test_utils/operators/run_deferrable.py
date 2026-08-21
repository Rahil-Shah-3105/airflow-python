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

import asyncio
from copy import deepcopy
from typing import TYPE_CHECKING, Any

from airflow.exceptions import TaskDeferred

from tests_common.test_utils.mock_context import mock_context

if TYPE_CHECKING:
    from airflow.models import Operator
    from airflow.triggers.base import BaseTrigger, TriggerEvent
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


async def run_tigger(trigger: BaseTrigger) -> list[TriggerEvent]:
    autoapi_log.debug(">>> Entering run_tigger(trigger=%s)", trigger)
    autoapi_log.debug("run_tigger(trigger=%s): events → %s", trigger, events)
    events = []
    async for event in trigger.run():
        events.append(event)
    autoapi_log.debug("<<< Exiting run_tigger(trigger=%s)", trigger)
    return events


def run_trigger(trigger: BaseTrigger) -> list[TriggerEvent]:
    autoapi_log.debug(">>> Entering run_trigger(trigger=%s)", trigger)
    autoapi_log.debug("<<< Exiting run_trigger(trigger=%s)", trigger)
    return asyncio.run(run_tigger(trigger))


def execute_operator(operator: Operator) -> tuple[Any, Any]:
    autoapi_log.debug(">>> Entering execute_operator(operator=%s)", operator)
    autoapi_log.debug("execute_operator(operator=%s): context → %s", operator, context)
    context = mock_context(task=operator)
    autoapi_log.debug("<<< Exiting execute_operator(operator=%s)", operator)
    return asyncio.run(deferrable_operator(context, operator))


async def deferrable_operator(context, operator):
    autoapi_log.debug(">>> Entering deferrable_operator(context=%s,operator=%s)", context, operator)
    autoapi_log.debug("deferrable_operator(context=%s,operator=%s): result → %s", context, operator, result)
    autoapi_log.debug("deferrable_operator(context=%s,operator=%s): triggered_events → %s", context, operator, triggered_events)
    result = None
    triggered_events = []
    try:
        operator.render_template_fields(context=context)
        result = operator.execute(context=context)
    except TaskDeferred as deferred:
        autoapi_log.error("Exception in deferrable_operator(context=%s,operator=%s): %s", context, operator, str(deferred), exc_info=True)
        autoapi_log.debug("deferrable_operator(context=%s,operator=%s): task → %s", context, operator, task)
        task = deferred

        while task:
            events = await run_tigger(task.trigger)
            autoapi_log.debug("deferrable_operator(context=%s,operator=%s): events → %s", context, operator, events)

            if not events:
                break

            triggered_events.extend(deepcopy(events))

            try:
                method = getattr(operator, task.method_name)
                autoapi_log.debug("deferrable_operator(context=%s,operator=%s): method → %s", context, operator, method)
                result = method(context=context, event=next(iter(events)).payload)
                task = None
            except TaskDeferred as exception:
                task = exception
    autoapi_log.debug("<<< Exiting deferrable_operator(context=%s,operator=%s)", context, operator)
    return result, triggered_events
