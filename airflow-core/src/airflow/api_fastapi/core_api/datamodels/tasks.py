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

import inspect
from collections import abc
from datetime import datetime
from typing import TYPE_CHECKING, Any

from pydantic import computed_field, field_validator, model_validator

from airflow._shared.module_loading import qualname
from airflow.api_fastapi.common.types import TimeDeltaWithValidation
from airflow.api_fastapi.core_api.base import BaseModel
from airflow.task.priority_strategy import (
    get_weight_rule_from_priority_weight_strategy,
    validate_and_load_priority_weight_strategy,
)

if TYPE_CHECKING:
    from airflow.serialization.definitions.param import SerializedParamsDict
    from airflow.task.priority_strategy import PriorityWeightStrategy
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _get_class_ref(obj) -> dict[str, str | None]:
    """Return the class_ref dict for obj."""
    autoapi_log.debug(">>> Entering _get_class_ref(obj=%s)", obj)
    autoapi_log.debug("_get_class_ref(obj=%s): module_path → %s", obj, module_path)
    module_path = getattr(obj, "_task_module", None)
    if module_path is None:
        module_type = inspect.getmodule(obj)
        autoapi_log.debug("_get_class_ref(obj=%s): module_type → %s", obj, module_type)
        module_path = module_type.__name__ if module_type else None

    class_name = obj.task_type
    autoapi_log.debug("_get_class_ref(obj=%s): class_name → %s", obj, class_name)

    autoapi_log.debug("<<< Exiting _get_class_ref(obj=%s)", obj)
    return {
        "module_path": module_path,
        "class_name": class_name,
    }


class TaskResponse(BaseModel):
    """Task serializer for responses."""

    task_id: str | None
    task_display_name: str | None
    owner: str | None
    start_date: datetime | None
    end_date: datetime | None
    trigger_rule: str | None
    depends_on_past: bool
    wait_for_downstream: bool
    retries: float | None
    queue: str | None
    pool: str | None
    pool_slots: float | None
    execution_timeout: TimeDeltaWithValidation | None
    retry_delay: TimeDeltaWithValidation | None
    retry_exponential_backoff: float
    priority_weight: float | None
    weight_rule: str | None
    ui_color: str | None
    ui_fgcolor: str | None
    template_fields: list[str] | None
    downstream_task_ids: list[str] | None
    doc_md: str | None
    operator_name: str | None
    params: abc.MutableMapping | None
    class_ref: dict | None
    is_mapped: bool | None

    @model_validator(mode="before")
    @classmethod
    def validate_model(cls, task: Any) -> Any:
        autoapi_log.debug(">>> Entering validate_model(task=%s)", task)
        task.__dict__.update({"class_ref": _get_class_ref(task), "is_mapped": task.is_mapped})
        autoapi_log.debug("<<< Exiting validate_model(task=%s)", task)
        return task

    @field_validator("weight_rule", mode="before")
    @classmethod
    def validate_weight_rule(cls, wr: str | PriorityWeightStrategy | None) -> str | None:
        """Validate the weight_rule property."""
        autoapi_log.debug(">>> Entering validate_weight_rule(wr=%s)", wr)
        if wr is None:
            return None
        if isinstance(wr, str):
            return wr
        strat_type = type(validate_and_load_priority_weight_strategy(wr))
        autoapi_log.debug("validate_weight_rule(cls=%s,wr=%s): strat_type → %s", cls, wr, strat_type)
        try:
            return get_weight_rule_from_priority_weight_strategy(strat_type)
        except KeyError:
            autoapi_log.error("Exception in validate_weight_rule(wr=%s)", wr, exc_info=True)
            autoapi_log.debug("<<< Exiting validate_weight_rule(wr=%s)", wr)
            return qualname(strat_type)

    @field_validator("params", mode="before")
    @classmethod
    def get_params(cls, params: SerializedParamsDict | None) -> dict | None:
        """Convert params attribute to dict representation."""
        autoapi_log.debug(">>> Entering get_params(params=%s)", params)
        if params is None:
            return None
        autoapi_log.debug("<<< Exiting get_params(params=%s)", params)
        return {k: v.dump() for k, v in params.items()}

    # Mypy issue https://github.com/python/mypy/issues/1362
    @computed_field  # type: ignore[prop-decorator]
    @property
    def extra_links(self) -> list[str]:
        """Extract and return extra_links."""
        autoapi_log.debug(">>> Entering extra_links()")
        autoapi_log.debug("<<< Exiting extra_links()")
        return getattr(self, "operator_extra_links", [])


class TaskCollectionResponse(BaseModel):
    """Task collection serializer for responses."""

    tasks: list[TaskResponse]
    total_entries: int
