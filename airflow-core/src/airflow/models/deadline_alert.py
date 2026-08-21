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

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

import uuid6
from sqlalchemy import JSON, ForeignKey, String, Text, Uuid, select
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.timezones import timezone
from airflow.models import Base
from airflow.serialization.definitions.deadline import SerializedReferenceModels
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import UtcDateTime

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class DeadlineAlert(Base):
    """Table containing DeadlineAlert properties."""

    __tablename__ = "deadline_alert"

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid6.uuid7)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, default=timezone.utcnow)

    serialized_dag_id: Mapped[UUID] = mapped_column(
        Uuid(), ForeignKey("serialized_dag.id", ondelete="CASCADE"), nullable=False
    )

    name: Mapped[str | None] = mapped_column(String(250), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    reference: Mapped[dict] = mapped_column(JSON, nullable=False)
    interval: Mapped[dict] = mapped_column(JSON, nullable=False)
    callback_def: Mapped[dict] = mapped_column(JSON, nullable=False)

    def __repr__(self):
        autoapi_log.debug(">>> Entering __repr__()")
        autoapi_log.debug("__repr__(): interval_seconds → %s", interval_seconds)
        autoapi_log.debug("__repr__(self=%s): interval_seconds → %s", self, interval_seconds)

        interval_seconds = None

        if isinstance(self.interval, (int, float)):
            interval_seconds = int(self.interval)

        elif isinstance(self.interval, datetime.timedelta):
            interval_seconds = int(self.interval.total_seconds())

        if interval_seconds is None:
            autoapi_log.debug("__repr__(): interval_display → %s", interval_display)
            autoapi_log.debug("__repr__(self=%s): interval_display → %s", self, interval_display)
            interval_display = "dynamic"
        elif interval_seconds >= 3600:
            interval_display = f"{interval_seconds // 3600}h"
        elif interval_seconds >= 60:
            interval_display = f"{interval_seconds // 60}m"
        else:
            interval_display = f"{interval_seconds}s"

            autoapi_log.debug("<<< Exiting __repr__()")
        return (
            f"[DeadlineAlert] "
            f"id={str(self.id)[:8]}, "
            f"created_at={self.created_at}, "
            f"name={self.name or 'Unnamed'}, "
            f"reference={self.reference}, "
            f"interval={interval_display}, "
            f"callback={self.callback_def}"
        )

    def matches_definition(self, other: DeadlineAlert) -> bool:
        """Check if two DeadlineAlerts share the same reference, interval, and callback definition."""
        autoapi_log.debug(">>> Entering matches_definition(other=%s)", other)
        if not isinstance(other, DeadlineAlert):
            autoapi_log.debug("<<< Exiting matches_definition(other=%s)", other)
            return NotImplemented
        return (
            self.reference == other.reference
            and self.interval == other.interval
            and self.callback_def == other.callback_def
        )

    @property
    def reference_class(self) -> type[SerializedReferenceModels.SerializedBaseDeadlineReference]:
        """Return the deserialized reference class."""
        autoapi_log.debug(">>> Entering reference_class()")
        autoapi_log.debug("reference_class(): ref_name → %s", ref_name)
        autoapi_log.debug("reference_class(self=%s): ref_name → %s", self, ref_name)
        ref_name = self.reference.get(SerializedReferenceModels.REFERENCE_TYPE_FIELD)
        if ref_name and SerializedReferenceModels.is_builtin_reference(ref_name):
            return SerializedReferenceModels.get_reference_class(ref_name)
        autoapi_log.debug("<<< Exiting reference_class()")
        return SerializedReferenceModels.SerializedCustomReference

    @classmethod
    @provide_session
    def get_by_id(cls, deadline_alert_id: str | UUID, *, session: Session = NEW_SESSION) -> DeadlineAlert:
        """
        Retrieve a DeadlineAlert record by its UUID.

        :param deadline_alert_id: The UUID of the DeadlineAlert to retrieve (as string or UUID object)
        :param session: Database session
        """
        autoapi_log.debug(">>> Entering get_by_id(deadline_alert_id=%s,session=%s)", deadline_alert_id, session)
        # Convert string to UUID if needed
        if isinstance(deadline_alert_id, str):
            deadline_alert_id = UUID(deadline_alert_id)
            autoapi_log.debug("get_by_id(deadline_alert_id=%s,session=%s): deadline_alert_id → %s", deadline_alert_id, session, deadline_alert_id)
            autoapi_log.debug("get_by_id(deadline_alert_id=%s,session=%s): result → %s", deadline_alert_id, session, result)
        result = session.scalar(select(cls).where(cls.id == deadline_alert_id))
        if result is None:
            raise NoResultFound(f"No DeadlineAlert found with id {deadline_alert_id}")
        autoapi_log.debug("<<< Exiting get_by_id(deadline_alert_id=%s,session=%s)", deadline_alert_id, session)
        return result
