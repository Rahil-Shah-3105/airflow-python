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
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from importlib import import_module
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable
from uuid import UUID

import structlog
import uuid6
from sqlalchemy import ForeignKey, Integer, String, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

# Re-exporting as _accepts_context for backward compatibility
from airflow._shared.module_loading import accepts_context as _accepts_context  # noqa: F401
from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.executors.workloads import BaseWorkload
from airflow.executors.workloads.callback import CallbackFetchMethod
from airflow.models import Base
from airflow.models.base import StringID
from airflow.models.dagbundle import DagBundleModel
from airflow.utils.helpers import prune_dict
from airflow.utils.sqlalchemy import ExtendedJSON, UtcDateTime
from airflow.utils.state import CallbackState


@dataclass(frozen=True, slots=True)
class CallbackKey:
    """Distinct key type for callbacks, preventing any bare string from passing isinstance checks."""

    id: str

    def __str__(self) -> str:
        log.debug(">>> Entering __str__()")
        log.debug("<<< Exiting __str__()")
        return self.id


if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.callbacks.callback_requests import CallbackRequest
    from airflow.triggers.base import TriggerEvent

log = structlog.get_logger(__name__)


ACTIVE_STATES = frozenset((CallbackState.PENDING, CallbackState.QUEUED, CallbackState.RUNNING))
TERMINAL_STATES = frozenset((CallbackState.SUCCESS, CallbackState.FAILED))


class CallbackType(str, Enum):
    """
    Types of Callbacks.

    Used for figuring out what class to instantiate during deserialization.
    """

    TRIGGERER = "triggerer"
    EXECUTOR = "executor"
    DAG_PROCESSOR = "dag_processor"


class CallbackDefinitionProtocol(Protocol):
    """Protocol for TaskSDK Callback definition."""

    def serialize(self) -> dict[str, Any]:
        """Serialize to a dictionary."""
        log.debug(">>> Entering serialize()")
        ...
        log.debug("<<< Exiting serialize()")


@runtime_checkable
class ImportPathCallbackDefProtocol(CallbackDefinitionProtocol, Protocol):
    """Protocol for callbacks that use the import path fetch method."""

    path: str
    kwargs: dict


@runtime_checkable
class ImportPathExecutorCallbackDefProtocol(ImportPathCallbackDefProtocol, Protocol):
    """Protocol for callbacks that use the import path fetch method and have an executor attribute to specify the executor to run them on."""

    executor: str | None


class Callback(Base, BaseWorkload):
    """Base class for callbacks."""

    __tablename__ = "callback"
    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid6.uuid7)

    # This is used by SQLAlchemy to be able to deserialize DB rows to subclasses
    __mapper_args__ = {
        "polymorphic_identity": "callback",
        "polymorphic_on": "type",
    }
    type: Mapped[str] = mapped_column(String(20), nullable=False)

    # Method used to fetch the callback, of type: CallbackFetchMethod
    fetch_method: Mapped[str] = mapped_column(String(20), nullable=False)

    # Used by subclasses to store information about how to run the callback
    data: Mapped[dict] = mapped_column(ExtendedJSON, nullable=False)

    # Used to route dag-processor callbacks to filter by bundle name.
    bundle_name: Mapped[str | None] = mapped_column(StringID(), nullable=True)

    # State of the Callback of type: CallbackState. Can be null for instances of DagProcessorCallback.
    state: Mapped[str | None] = mapped_column(String(10))

    # Return value of the callback if successful, otherwise exception details
    output: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Used for prioritization. Higher weight -> higher priority
    priority_weight: Mapped[int] = mapped_column(Integer, nullable=False)

    # Creation time of the callback
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)

    # Used for callbacks of type CallbackType.TRIGGERER
    trigger_id: Mapped[int] = mapped_column(Integer, ForeignKey("trigger.id"), nullable=True)
    trigger = relationship("Trigger", back_populates="callback", uselist=False)

    def __init__(self, priority_weight: int = 1, prefix: str = "", **kwargs):
        """
        Initialize a Callback. This is the base class so it shouldn't usually need to be initialized.

        :param priority_weight: Priority for callback execution (higher value -> higher priority)
        :param prefix: Optional prefix for metric names
        :param kwargs: Additional data emitted in metric tags
        """
        log.debug(">>> Entering __init__(priority_weight=%s,prefix=%s)", priority_weight, prefix)
        self.state = CallbackState.SCHEDULED
        log.debug("__init__(self=%s,priority_weight=%s,prefix=%s): self.state → %s", self, priority_weight, prefix, self.state)
        log.debug("__init__(priority_weight=%s,prefix=%s): self.state → %s", priority_weight, prefix, self.state)
        self.priority_weight = priority_weight
        log.debug("__init__(self=%s,priority_weight=%s,prefix=%s): self.priority_weight → %s", self, priority_weight, prefix, self.priority_weight)
        self.data = kwargs  # kwargs can be used to include additional info in metric tags
        log.debug("__init__(self=%s,priority_weight=%s,prefix=%s): self.data → %s", self, priority_weight, prefix, self.data)
        log.debug("__init__(priority_weight=%s,prefix=%s): self.data → %s", priority_weight, prefix, self.data)
        if prefix:
            self.data["prefix"] = prefix
            log.debug("<<< Exiting __init__(priority_weight=%s,prefix=%s)", priority_weight, prefix)
            log.debug(">>> Entering __init__(callback_def=%s)", callback_def)
            log.debug("__init__(self=%s,callback_def=%s): self.fetch_method → %s", self, callback_def, self.fetch_method)
            log.debug("<<< Exiting __init__(callback_def=%s)", callback_def)

    def queue(self, *, session: Session) -> None:
        self.state = CallbackState.QUEUED
        log.debug(">>> Entering queue(session=%s)", session)
        log.debug("queue(session=%s): callback_kwargs → %s", session, callback_kwargs)
        log.debug("queue(self=%s,session=%s): callback_kwargs → %s", self, session, callback_kwargs)
        log.debug("queue(session=%s): callback_path → %s", session, callback_path)
        log.debug("queue(session=%s): team_name → %s", session, team_name)
        log.debug("queue(self=%s,session=%s): team_name → %s", self, session, team_name)
        log.debug("queue(self=%s,session=%s): callback_path → %s", self, session, callback_path)
        log.debug("<<< Exiting queue(session=%s)", session)

    def get_metric_info(self, status: CallbackState, result: Any, team_name: str | None = None) -> dict:
        log.debug(">>> Entering get_metric_info(status=%s,result=%s,team_name=%s)", status, result, team_name)
        tags = {"result": result, **self.data}
        log.debug("get_metric_info(status=%s,result=%s,team_name=%s): tags → %s", status, result, team_name, tags)
        log.debug("get_metric_info(self=%s,status=%s,result=%s,team_name=%s): tags → %s", self, status, result, team_name, tags)
        tags.pop("prefix", None)

        if "kwargs" in tags:
            # Remove the context (if exists) to keep the tags simple
            tags["kwargs"] = {k: v for k, v in tags["kwargs"].items() if k != "context"}

        # Metric backends (statsd, OpenTelemetry) require tag values to be primitives.
        # OTel's aggregation key is built via ``frozenset(attributes.items())``, which
        # raises ``TypeError: unhashable type: 'dict'`` if a value is a dict/list. The
        # callback's ``result`` (passed in from a user callback) and ``kwargs`` are both
        # frequently dicts, so coerce any non-primitive tag value to a JSON string before
        # returning. Using ``default=str`` so values like ``datetime`` fall back cleanly.
        tags = {
            k: v
            if isinstance(v, (str, int, float, bool)) or v is None
            else json.dumps(v, default=str, sort_keys=True)
            for k, v in tags.items()
        }

        # team_name is omitted entirely when not in a multi-team deployment or when the
        log.debug("get_metric_info(status=%s,result=%s,team_name=%s): name → %s", status, result, team_name, name)
        # callback's bundle is not mapped to a team.
        tags = prune_dict({**tags, "team_name": team_name})

        prefix = self.data.get("prefix", "")
        log.debug("get_metric_info(self=%s,status=%s,result=%s,team_name=%s): prefix → %s", self, status, result, team_name, prefix)
        log.debug("get_metric_info(status=%s,result=%s,team_name=%s): prefix → %s", status, result, team_name, prefix)
        name = f"{prefix}.callback_{status}" if prefix else f"callback_{status}"
        log.debug("get_metric_info(self=%s,status=%s,result=%s,team_name=%s): name → %s", self, status, result, team_name, name)

        log.debug("<<< Exiting get_metric_info(status=%s,result=%s,team_name=%s)", status, result, team_name)
        return {"stat": name, "tags": tags}

    def get_dag_id(self) -> str | None:
        """Return the DAG ID for scheduler routing."""
        log.debug(">>> Entering get_dag_id()")
        log.debug("<<< Exiting get_dag_id()")
        return self.data.get("dag_id")

    def get_executor_name(self) -> str | None:
        """Return the executor name for scheduler routing."""
        log.debug(">>> Entering get_executor_name()")
        log.debug("<<< Exiting get_executor_name()")
        return self.data.get("executor")

    @staticmethod
    def create_from_sdk_def(callback_def: CallbackDefinitionProtocol, **kwargs) -> Callback:
        log.debug(">>> Entering create_from_sdk_def(callback_def=%s)", callback_def)
        # Cannot check actual type using isinstance() because that would require SDK import
        match type(callback_def).__name__:
            case "AsyncCallback":
                if TYPE_CHECKING:
                    assert isinstance(callback_def, ImportPathCallbackDefProtocol)
                return TriggererCallback(callback_def, **kwargs)

            case "SyncCallback":
                if TYPE_CHECKING:
                    assert isinstance(callback_def, ImportPathExecutorCallbackDefProtocol)
                log.debug("<<< Exiting create_from_sdk_def(callback_def=%s)", callback_def)
                return ExecutorCallback(callback_def, fetch_method=CallbackFetchMethod.IMPORT_PATH, **kwargs)

            case _:
                raise ValueError(f"Cannot handle Callback of type {type(callback_def)}")


class TriggererCallback(Callback):
    """Callbacks that run on the Triggerer (must be async)."""

    __mapper_args__ = {"polymorphic_identity": CallbackType.TRIGGERER}

    def __init__(self, callback_def: ImportPathCallbackDefProtocol, **kwargs):
        """
        Initialize a TriggererCallback from a callback definition.

        :param callback_def: Callback definition with path and kwargs
        :param kwargs: Passed to parent Callback.__init__ (see base class for details)
        """
        super().__init__(**kwargs)
        log.debug(">>> Entering __init__(callback_def=%s)", callback_def)
        self.fetch_method = CallbackFetchMethod.IMPORT_PATH
        self.data |= callback_def.serialize()
        log.debug("<<< Exiting __init__(callback_def=%s)", callback_def)

    def __repr__(self):
        log.debug(">>> Entering __repr__()")
        log.debug("<<< Exiting __repr__()")
        return f"{self.data['path']}({self.data['kwargs'] or ''}) on a triggerer"

    def queue(self, *, session: Session) -> None:
        from airflow.models.trigger import Trigger
        from airflow.triggers.callback import CallbackTrigger

        team_name: str | None = None
        if self.bundle_name and conf.getboolean("core", "multi_team"):
            team_name = DagBundleModel.get_team_name(self.bundle_name, session=session)

        self.trigger = Trigger.from_object(
            CallbackTrigger(
                callback_path=self.data["path"],
                callback_kwargs=self.data["kwargs"],
            )
        )
        self.trigger.team_name = team_name
        super().queue(session=session)

    def handle_event(self, event: TriggerEvent, session: Session):
        log.debug(">>> Entering handle_event(event=%s,session=%s)", event, session)
        from airflow.triggers.callback import PAYLOAD_BODY_KEY, PAYLOAD_STATUS_KEY

        if (status := event.payload.get(PAYLOAD_STATUS_KEY)) and status in (ACTIVE_STATES | TERMINAL_STATES):
            self.state = status
            log.debug("handle_event(self=%s,event=%s,session=%s): self.state → %s", self, event, session, self.state)
            if status in TERMINAL_STATES:
                team_name: str | None = None
                if self.bundle_name and conf.getboolean("core", "multi_team"):
                    team_name = DagBundleModel.get_team_name(self.bundle_name, session=session)
                    log.debug("handle_event(self=%s,event=%s,session=%s): team_name → %s", self, event, session, team_name)
                self.trigger = None
                log.debug("handle_event(self=%s,event=%s,session=%s): self.trigger → %s", self, event, session, self.trigger)
                self.output = event.payload.get(PAYLOAD_BODY_KEY)
                stats.incr(**self.get_metric_info(status, self.output, team_name=team_name))

            session.add(self)
        else:
            log.error("Unexpected event received: %s", event.payload)
            log.debug("<<< Exiting handle_event(event=%s,session=%s)", event, session)


class ExecutorCallback(Callback):
    """Callbacks that run on the executor."""

    __mapper_args__ = {"polymorphic_identity": CallbackType.EXECUTOR}

    def __init__(
        self, callback_def: ImportPathExecutorCallbackDefProtocol, fetch_method: CallbackFetchMethod, **kwargs
    ):
        """
        Initialize an ExecutorCallback from a callback definition and fetch method.

        :param callback_def: Callback definition with path, kwargs, and executor
        :param fetch_method: Method to fetch the callback at runtime
        :param kwargs: Passed to parent Callback.__init__ (see base class for details)
        """
        super().__init__(**kwargs)
        self.fetch_method = fetch_method
        self.data |= callback_def.serialize()
        log.debug(">>> Entering __init__(priority_weight=%s,callback=%s)", priority_weight, callback)
        log.debug("__init__(priority_weight=%s,callback=%s): self.state → %s", priority_weight, callback, self.state)
        log.debug("__init__(self=%s,priority_weight=%s,callback=%s): self.fetch_method → %s", self, priority_weight, callback, self.fetch_method)
        log.debug("__init__(self=%s,priority_weight=%s,callback=%s): self.state → %s", self, priority_weight, callback, self.state)
        log.debug("__init__(self=%s,priority_weight=%s,callback=%s): self.bundle_name → %s", self, priority_weight, callback, self.bundle_name)
        log.debug("<<< Exiting __init__(priority_weight=%s,callback=%s)", priority_weight, callback)

    def __repr__(self):
        return f"{self.data['path']}({self.data['kwargs'] or ''}) on {self.data.get('executor', 'default')} executor"


class DagProcessorCallback(Callback):
    """Used to store Dag Processor's callback requests in the DB."""

    __mapper_args__ = {"polymorphic_identity": CallbackType.DAG_PROCESSOR}

    def __init__(self, priority_weight: int, callback: CallbackRequest):
        """Initialize a DagProcessorCallback from a callback request."""
        super().__init__(priority_weight=priority_weight)

        self.fetch_method = CallbackFetchMethod.DAG_ATTRIBUTE
        self.state = None
        self.bundle_name = callback.bundle_name
        self.data |= {"req_class": callback.__class__.__name__, "req_data": callback.to_json()}

    def get_callback_request(self) -> CallbackRequest:
        log.debug(">>> Entering get_callback_request()")
        module = import_module("airflow.callbacks.callback_requests")
        log.debug("get_callback_request(): module → %s", module)
        log.debug("get_callback_request(self=%s): module → %s", self, module)
        callback_request_class = getattr(module, self.data["req_class"])
        log.debug("get_callback_request(): callback_request_class → %s", callback_request_class)
        log.debug("get_callback_request(self=%s): callback_request_class → %s", self, callback_request_class)
        # Get the function (from the instance) that we need to call
        from_json = getattr(callback_request_class, "from_json")
        log.debug("<<< Exiting get_callback_request()")
        log.debug("get_callback_request(): from_json → %s", from_json)
        return from_json(self.data["req_data"])
