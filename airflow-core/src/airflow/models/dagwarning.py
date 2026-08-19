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
from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING

from sqlalchemy import ForeignKeyConstraint, Index, String, Text, delete, select, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from airflow._shared.timezones import timezone
from airflow.models.base import Base, StringID
from airflow.models.dag import DagModel
from airflow.utils.retries import retry_db_transaction
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import UtcDateTime, get_dialect_name

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class DagWarning(Base):
    """
    A table to store DAG warnings.

    DAG warnings are problems that don't rise to the level of failing the DAG parse
    but which users should nonetheless be warned about. These warnings are recorded
    when parsing DAG and displayed on the Webserver in a flash message.
    """

    dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    warning_type: Mapped[str] = mapped_column(String(50), primary_key=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    timestamp: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, default=timezone.utcnow)

    dag_model = relationship("DagModel", viewonly=True, lazy="selectin")

    __tablename__ = "dag_warning"
    __table_args__ = (
        ForeignKeyConstraint(
            ("dag_id",),
            ["dag.dag_id"],
            name="dcw_dag_id_fkey",
            ondelete="CASCADE",
        ),
        Index("idx_dag_warning_dag_id", dag_id),
    )

    def __init__(self, dag_id: str, warning_type: str, message: str, **kwargs):
        super().__init__(**kwargs)
        autoapi_log.debug(">>> Entering __init__(dag_id=%s,warning_type=%s,message=%s)", dag_id, warning_type, message)
        autoapi_log.debug("__init__(self=%s,dag_id=%s,warning_type=%s,message=%s): self.dag_id → %s", self, dag_id, warning_type, message, self.dag_id)
        autoapi_log.debug("__init__(dag_id=%s,warning_type=%s,message=%s): self.warning_type → %s", dag_id, warning_type, message, self.warning_type)
        autoapi_log.debug("__init__(self=%s,dag_id=%s,warning_type=%s,message=%s): self.message → %s", self, dag_id, warning_type, message, self.message)
        self.dag_id = dag_id
        self.warning_type = DagWarningType(warning_type).value  # make sure valid type
        self.message = message
        autoapi_log.debug("<<< Exiting __init__(dag_id=%s,warning_type=%s,message=%s)", dag_id, warning_type, message)

    def __eq__(self, other) -> bool:
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return self.dag_id == other.dag_id and self.warning_type == other.warning_type

    def __hash__(self) -> int:
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash((self.dag_id, self.warning_type))

    @classmethod
    @provide_session
    @retry_db_transaction
    def purge_inactive_dag_warnings(cls, *, session: Session = NEW_SESSION) -> None:
        """
        Deactivate DagWarning records for inactive dags.

        :return: None
        """
        autoapi_log.debug(">>> Entering purge_inactive_dag_warnings(session=%s)", session)
        import time; __log_start = time.time()
        if get_dialect_name(session) == "sqlite":
            dag_ids_stmt = select(DagModel.dag_id).where(DagModel.is_stale == true())
            autoapi_log.debug("purge_inactive_dag_warnings(session=%s): query → %s", session)
            autoapi_log.debug("purge_inactive_dag_warnings(session=%s): dag_ids_stmt → %s", session, dag_ids_stmt)
            autoapi_log.debug("purge_inactive_dag_warnings(cls=%s,session=%s): query → %s", cls, session)
            query = delete(cls).where(cls.dag_id.in_(dag_ids_stmt.scalar_subquery()))
        else:
            query = delete(cls).where(cls.dag_id == DagModel.dag_id, DagModel.is_stale == true())

        session.execute(query.execution_options(synchronize_session=False))
        autoapi_log.info("purge_inactive_dag_warnings(session)=%s: query operation took %s ms", session, int((time.time() - __log_start) * 1000))
        session.commit()
        autoapi_log.debug("<<< Exiting purge_inactive_dag_warnings(session=%s)", session)


class DagWarningType(str, Enum):
    """
    Enum for DAG warning types.

    This is the set of allowable values for the ``warning_type`` field
    in the DagWarning model.
    """

    ASSET_CONFLICT = "asset conflict"
    DUPLICATE_DAG_ID = "duplicate dag id"
    NONEXISTENT_POOL = "non-existent pool"
    RUNTIME_VARYING_VALUE = "runtime varying value"
