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

import datetime
import os
import typing
import warnings
from collections.abc import Callable, Collection, Iterable, Sequence
from typing import TYPE_CHECKING, ClassVar

from airflow.models.dag import DagModel
from airflow.providers.common.compat.sdk import (
    AirflowSkipException,
    BaseOperatorLink,
    BaseSensorOperator,
    conf,
)
from airflow.providers.standard.exceptions import (
    DuplicateStateError,
    ExternalDagDeletedError,
    ExternalDagFailedError,
    ExternalDagNotFoundError,
    ExternalTaskFailedError,
    ExternalTaskGroupFailedError,
    ExternalTaskGroupNotFoundError,
    ExternalTaskNotFoundError,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.triggers.external_task import WorkflowTrigger
from airflow.providers.standard.utils.sensor_helper import _get_count, _get_external_task_group_task_ids
from airflow.providers.standard.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    BaseOperator,
)
from airflow.utils.file import correct_maybe_zipped
from airflow.utils.state import State, TaskInstanceState

if not AIRFLOW_V_3_0_PLUS:
    from airflow.utils.session import NEW_SESSION, provide_session

if AIRFLOW_V_3_2_PLUS:
    from airflow.dag_processing.dagbag import DagBag
else:
    from airflow.models.dagbag import DagBag  # type: ignore[attr-defined, no-redef]

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.providers.common.compat.sdk import Context, TaskInstanceKey
    import logging
log = logging.getLogger(__name__)


class ExternalDagLink(BaseOperatorLink):
    """
    Operator link for ExternalTaskSensor and ExternalTaskMarker.

    It allows users to access DAG waited with ExternalTaskSensor or cleared by ExternalTaskMarker.
    """

    name = "External DAG"

    def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey) -> str:
        log.debug(">>> Entering get_link(operator=%s,ti_key=%s)", operator, ti_key)
        if TYPE_CHECKING:
            assert isinstance(operator, (ExternalTaskMarker, ExternalTaskSensor))
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): map_index → %s", self, operator, ti_key, map_index)
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): try_number → %s", self, operator, ti_key, try_number)
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): run_id → %s", self, operator, ti_key, run_id)
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): task_id → %s", self, operator, ti_key, task_id)
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): dag_id → %s", self, operator, ti_key, dag_id)
            log.debug("get_link(self=%s,operator=%s,ti_key=%s): core_ti_key → %s", self, operator, ti_key, core_ti_key)

        external_dag_id = operator.external_dag_id
        log.debug("get_link(self=%s,operator=%s,ti_key=%s): external_dag_id → %s", self, operator, ti_key, external_dag_id)
        log.debug("get_link(operator=%s,ti_key=%s): external_dag_id → %s", operator, ti_key, external_dag_id)

        if not AIRFLOW_V_3_0_PLUS:
            from airflow.models.renderedtifields import RenderedTaskInstanceFields
            from airflow.models.taskinstancekey import TaskInstanceKey as CoreTaskInstanceKey

            core_ti_key = CoreTaskInstanceKey(
                dag_id=ti_key.dag_id,
                task_id=ti_key.task_id,
                run_id=ti_key.run_id,
                try_number=ti_key.try_number,
                map_index=ti_key.map_index,
            )

            if template_fields := RenderedTaskInstanceFields.get_templated_fields(core_ti_key):
                external_dag_id: str = template_fields.get("external_dag_id", operator.external_dag_id)  # type: ignore[no-redef]

        if AIRFLOW_V_3_0_PLUS:
            from airflow.utils.helpers import build_airflow_dagrun_url

            return build_airflow_dagrun_url(dag_id=external_dag_id, run_id=ti_key.run_id)
        from airflow.utils.helpers import build_airflow_url_with_query  # type:ignore[attr-defined]

        query = {"dag_id": external_dag_id, "run_id": ti_key.run_id}
        log.debug("get_link(self=%s,operator=%s,ti_key=%s): query → %s", self, operator, ti_key, query)
        log.debug("<<< Exiting get_link(operator=%s,ti_key=%s)", operator, ti_key)
        return build_airflow_url_with_query(query)


class ExternalTaskSensor(BaseSensorOperator):
    """
    Waits for a different DAG, task group, or task to complete for a specific logical date.

    If both `external_task_group_id` and `external_task_id` are ``None`` (default), the sensor
    waits for the DAG.
    Values for `external_task_group_id` and `external_task_id` can't be set at the same time.

    By default, the ExternalTaskSensor will wait for the external task to
    succeed, at which point it will also succeed. However, by default it will
    *not* fail if the external task fails, but will continue to check the status
    until the sensor times out (thus giving you time to retry the external task
    without also having to clear the sensor).

    By default, the ExternalTaskSensor will not skip if the external task skips.
    To change this, simply set ``skipped_states=[TaskInstanceState.SKIPPED]``.
    Note that if you are monitoring multiple tasks, and one enters error state
    and the other enters a skipped state, then the external task will react to
    whichever one it sees first. If both happen together, then the failed state
    takes priority.

    It is possible to alter the default behavior by setting states which
    cause the sensor to fail, e.g. by setting ``allowed_states=[DagRunState.FAILED]``
    and ``failed_states=[DagRunState.SUCCESS]`` you will flip the behaviour to
    get a sensor which goes green when the external task *fails* and immediately
    goes red if the external task *succeeds*!

    Note that ``soft_fail`` is respected when examining the failed_states. Thus
    if the external task enters a failed state and ``soft_fail == True`` the
    sensor will _skip_ rather than fail. As a result, setting ``soft_fail=True``
    and ``failed_states=[DagRunState.SKIPPED]`` will result in the sensor
    skipping if the external task skips. However, this is a contrived
    example---consider using ``skipped_states`` if you would like this
    behaviour. Using ``skipped_states`` allows the sensor to skip if the target
    fails, but still enter failed state on timeout. Using ``soft_fail == True``
    as above will cause the sensor to skip if the target fails, but also if it
    times out.

    :param external_dag_id: The dag_id that contains the task you want to
        wait for. (templated)
    :param external_task_id: The task_id that contains the task you want to
        wait for. (templated)
    :param external_task_ids: The list of task_ids that you want to wait for. (templated)
        If ``None`` (default value) the sensor waits for the DAG. Either
        external_task_id or external_task_ids can be passed to
        ExternalTaskSensor, but not both.
    :param external_task_group_id: The task_group_id that contains the task you want to
        wait for. (templated)
    :param allowed_states: Iterable of allowed states, default is ``['success']``
    :param skipped_states: Iterable of states to make this task mark as skipped, default is ``None``
    :param failed_states: Iterable of failed or dis-allowed states, default is ``None``
    :param execution_delta: time difference with the previous execution to
        look at, the default is the same logical date as the current task or DAG.
        For yesterday, use [positive!] datetime.timedelta(days=1). Either
        execution_delta or execution_date_fn can be passed to
        ExternalTaskSensor, but not both.
    :param execution_date_fn: function that receives the current execution's logical date as the first
        positional argument and optionally any number of keyword arguments available in the
        context dictionary, and returns the desired logical dates to query.
        Either execution_delta or execution_date_fn can be passed to ExternalTaskSensor,
        but not both.
    :param check_existence: Set to `True` to check if the external task exists (when
        external_task_id is not None) or check if the DAG to wait for exists (when
        external_task_id is None), and immediately cease waiting if the external task
        or DAG does not exist (default value: False).
    :param poll_interval: polling period in seconds to check for the status
    :param deferrable: Run sensor in deferrable mode
    """

    template_fields = ["external_dag_id", "external_task_id", "external_task_ids", "external_task_group_id"]
    ui_color = "#4db7db"
    operator_extra_links = [ExternalDagLink()]

    def __init__(
        self,
        *,
        external_dag_id: str,
        external_task_id: str | None = None,
        external_task_ids: Collection[str] | None = None,
        external_task_group_id: str | None = None,
        allowed_states: Iterable[str] | None = None,
        skipped_states: Iterable[str] | None = None,
        failed_states: Iterable[str] | None = None,
        execution_delta: datetime.timedelta | None = None,
        execution_date_fn: Callable | None = None,
        check_existence: bool = False,
        poll_interval: float = 2.0,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ):
        super().__init__(**kwargs)

        self.allowed_states: list[str] = (
            list(allowed_states) if allowed_states else [TaskInstanceState.SUCCESS.value]
        )
        self.skipped_states = list(skipped_states) if skipped_states else []
        self.failed_states = list(failed_states) if failed_states else []

        total_states = set(self.allowed_states + self.skipped_states + self.failed_states)

        if len(total_states) != len(self.allowed_states) + len(self.skipped_states) + len(self.failed_states):
            raise DuplicateStateError(
                "Duplicate values provided across allowed_states, skipped_states and failed_states."
            )

        # convert [] to None
        if not external_task_ids:
            external_task_ids = None

        # can't set both single task id and a list of task ids
        if external_task_id is not None and external_task_ids is not None:
            raise ValueError(
                "Only one of `external_task_id` or `external_task_ids` may "
                "be provided to ExternalTaskSensor; "
                "use external_task_id or external_task_ids or external_task_group_id."
            )

        # since both not set, convert the single id to a 1-elt list - from here on, we only consider the list
        if external_task_id is not None:
            external_task_ids = [external_task_id]

        if external_task_group_id is not None and external_task_ids is not None:
            raise ValueError(
                "Only one of `external_task_group_id` or `external_task_ids` may "
                "be provided to ExternalTaskSensor; "
                "use external_task_id or external_task_ids or external_task_group_id."
            )

        # check the requested states are all valid states for the target type, be it dag or task
        if external_task_ids or external_task_group_id:
            if not total_states <= set(State.task_states):
                raise ValueError(
                    "Valid values for `allowed_states`, `skipped_states` and `failed_states` "
                    "when `external_task_id` or `external_task_ids` or `external_task_group_id` "
                    f"is not `None`: {State.task_states}"
                )

        elif not total_states <= set(State.dag_states):
            raise ValueError(
                "Valid values for `allowed_states`, `skipped_states` and `failed_states` "
                f"when `external_task_id` and `external_task_group_id` is `None`: {State.dag_states}"
            )

        if execution_delta is not None and execution_date_fn is not None:
            raise ValueError(
                "Only one of `execution_delta` or `execution_date_fn` may "
                "be provided to ExternalTaskSensor; not both."
            )

        self.execution_delta = execution_delta
        self.execution_date_fn = execution_date_fn
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id
        self.external_task_ids = external_task_ids
        self.external_task_group_id = external_task_group_id
        self.check_existence = check_existence
        self._has_checked_existence = False
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.external_dates_filter: str | None = None

    def _get_dttm_filter(self, context: Context) -> Sequence[datetime.datetime]:
        log.debug(">>> Entering _get_dttm_filter(context=%s)", context)
        logical_date = self._get_logical_date(context)
        log.debug("_get_dttm_filter(context=%s): logical_date → %s", context, logical_date)
        log.debug("_get_dttm_filter(self=%s,context=%s): logical_date → %s", self, context, logical_date)

        if self.execution_delta:
            return [logical_date - self.execution_delta]
        if self.execution_date_fn:
            result = self._handle_execution_date_fn(context=context)
            return result if isinstance(result, list) else [result]
        log.debug("<<< Exiting _get_dttm_filter(context=%s)", context)
        return [logical_date]

    @staticmethod
    def _serialize_dttm_filter(dttm_filter: Sequence[datetime.datetime]) -> str:
        log.debug(">>> Entering _serialize_dttm_filter(dttm_filter=%s)", dttm_filter)
        log.debug("<<< Exiting _serialize_dttm_filter(dttm_filter=%s)", dttm_filter)
        return ",".join(dt.isoformat() for dt in dttm_filter)

    def poke(self, context: Context) -> bool:
        log.debug(">>> Entering poke(context=%s)", context)
        # delay check to poke rather than __init__ in case it was supplied as XComArgs
        if self.external_task_ids and len(self.external_task_ids) > len(set(self.external_task_ids)):
            raise ValueError("Duplicate task_ids passed in external_task_ids parameter")

        dttm_filter = self._get_dttm_filter(context)
        log.debug("poke(self=%s,context=%s): dttm_filter → %s", self, context, dttm_filter)
        serialized_dttm_filter = self._serialize_dttm_filter(dttm_filter)
        log.debug("poke(self=%s,context=%s): serialized_dttm_filter → %s", self, context, serialized_dttm_filter)
        # Save as attribute - to be used by listeners
        self.external_dates_filter = serialized_dttm_filter
        log.debug("poke(self=%s,context=%s): self.external_dates_filter → %s", self, context, self.external_dates_filter)

        if self.external_task_ids:
            self.log.info(
                "Poking for tasks %s in dag %s on %s ... ",
                self.external_task_ids,
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if self.external_task_group_id:
            self.log.info(
                "Poking for task_group '%s' in dag '%s' on %s ... ",
                self.external_task_group_id,
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if self.external_dag_id and not self.external_task_group_id and not self.external_task_ids:
            self.log.info(
                "Poking for DAG '%s' on %s ... ",
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if AIRFLOW_V_3_0_PLUS:
            return self._poke_af3(context, dttm_filter)
        log.debug("<<< Exiting poke(context=%s)", context)
        return self._poke_af2(dttm_filter)

    def _poke_af3(self, context: Context, dttm_filter: Sequence[datetime.datetime]) -> bool:
        log.debug(">>> Entering _poke_af3(context=%s,dttm_filter=%s)", context, dttm_filter)
        from airflow.providers.standard.utils.sensor_helper import _get_count_by_matched_states

        log.debug("<<< Exiting _poke_af3(context=%s,dttm_filter=%s)", context, dttm_filter)
        self._has_checked_existence = True
        log.debug("_poke_af3(self=%s,context=%s,dttm_filter=%s): self._has_checked_existence → %s", self, context, dttm_filter, self._has_checked_existence)
        ti = context["ti"]
        log.debug("_poke_af3(context=%s,dttm_filter=%s): ti → %s", context, dttm_filter, ti)

        def _get_count(states: list[str]) -> int:
            log.debug(">>> Entering _get_count(states=%s)", states)
            log.debug("_get_count(states=%s): dag_id → %s", states, dag_id)
            if self.external_task_ids:
                log.debug("_get_count(states=%s): task_ids → %s", states, task_ids)
                log.debug("_get_count(states=%s): logical_dates → %s", states, logical_dates)
                log.debug("_get_count(states=%s): run_id_task_state_map → %s", states, run_id_task_state_map)
                return ti.get_ti_count(
                    dag_id=self.external_dag_id,
                    task_ids=list(self.external_task_ids),
                    logical_dates=list(dttm_filter),
                    states=states,
                )
            if self.external_task_group_id:
                run_id_task_state_map = ti.get_task_states(
                    dag_id=self.external_dag_id,
                    task_group_id=self.external_task_group_id,
                    logical_dates=list(dttm_filter),
                )
                return _get_count_by_matched_states(run_id_task_state_map, states)
            log.debug("_get_count(states=%s): task_group_id → %s", states, task_group_id)
            log.debug("<<< Exiting _get_count(states=%s)", states)
            return ti.get_dr_count(
                dag_id=self.external_dag_id,
                logical_dates=list(dttm_filter),
                states=states,
            )

        if self.failed_states:
            count = _get_count(self.failed_states)
            count_failed = self._calculate_count(count, dttm_filter)
            self._handle_failed_states(count_failed)

        if self.skipped_states:
            count = _get_count(self.skipped_states)
            count_skipped = self._calculate_count(count, dttm_filter)
            self._handle_skipped_states(count_skipped)

        count = _get_count(self.allowed_states)
        count_allowed = self._calculate_count(count, dttm_filter)
        return count_allowed == len(dttm_filter)

    def _calculate_count(self, count: int, dttm_filter: Sequence[datetime.datetime]) -> float | int:
        """Calculate the normalized count based on the type of check."""
        log.debug(">>> Entering _calculate_count(count=%s,dttm_filter=%s)", count, dttm_filter)
        if self.external_task_ids:
            return count / len(self.external_task_ids)
        log.debug("<<< Exiting _calculate_count(count=%s,dttm_filter=%s)", count, dttm_filter)
        return count

    def _handle_failed_states(self, count_failed: float | int) -> None:
        """Handle failed states and raise appropriate exceptions."""
        log.debug(">>> Entering _handle_failed_states(count_failed=%s)", count_failed)
        if count_failed > 0:
            if self.external_task_ids:
                if self.soft_fail:
                    raise AirflowSkipException(
                        f"Some of the external tasks {self.external_task_ids} "
                        f"in DAG {self.external_dag_id} failed. Skipping due to soft_fail."
                    )
                raise ExternalTaskFailedError(
                    f"Some of the external tasks {self.external_task_ids} "
                    f"in DAG {self.external_dag_id} failed."
                )
            if self.external_task_group_id:
                if self.soft_fail:
                    raise AirflowSkipException(
                        f"The external task_group '{self.external_task_group_id}' "
                        f"in DAG '{self.external_dag_id}' failed. Skipping due to soft_fail."
                    )
                raise ExternalTaskGroupFailedError(
                    f"The external task_group '{self.external_task_group_id}' "
                    f"in DAG '{self.external_dag_id}' failed."
                )
            if self.soft_fail:
                raise AirflowSkipException(
                    f"The external DAG {self.external_dag_id} failed. Skipping due to soft_fail."
                )
            log.debug("<<< Exiting _handle_failed_states(count_failed=%s)", count_failed)
            raise ExternalDagFailedError(f"The external DAG {self.external_dag_id} failed.")

    def _handle_skipped_states(self, count_skipped: float | int) -> None:
        """Handle skipped states and raise appropriate exceptions."""
        log.debug(">>> Entering _handle_skipped_states(count_skipped=%s)", count_skipped)
        if count_skipped > 0:
            if self.external_task_ids:
                raise AirflowSkipException(
                    f"Some of the external tasks {self.external_task_ids} "
                    f"in DAG {self.external_dag_id} reached a state in our states-to-skip-on list. Skipping."
                )
            if self.external_task_group_id:
                raise AirflowSkipException(
                    f"The external task_group '{self.external_task_group_id}' "
                    f"in DAG {self.external_dag_id} reached a state in our states-to-skip-on list. Skipping."
                )
            raise AirflowSkipException(
                f"The external DAG {self.external_dag_id} reached a state in our states-to-skip-on list. "
                "Skipping."
            )
            log.debug("<<< Exiting _handle_skipped_states(count_skipped=%s)", count_skipped)

    if not AIRFLOW_V_3_0_PLUS:

        @provide_session
        def _poke_af2(
            self, dttm_filter: Sequence[datetime.datetime], *, session: Session = NEW_SESSION
        ) -> bool:
            if self.check_existence and not self._has_checked_existence:
                self._check_for_existence(session=session)

            if self.failed_states:
                count_failed = self.get_count(dttm_filter, session, self.failed_states)
                self._handle_failed_states(count_failed)

            if self.skipped_states:
                count_skipped = self.get_count(dttm_filter, session, self.skipped_states)
                self._handle_skipped_states(count_skipped)

            count_allowed = self.get_count(dttm_filter, session, self.allowed_states)
            return count_allowed == len(dttm_filter)

    def execute(self, context: Context) -> None:
        """Run on the worker and defer using the triggers if deferrable is set to True."""
        log.debug(">>> Entering execute(context=%s)", context)
        log.debug("execute(self=%s,context=%s): external_task_group_id → %s", self, context, external_task_group_id)
        log.debug("execute(self=%s,context=%s): external_dag_id → %s", self, context, external_dag_id)
        log.debug("execute(self=%s,context=%s): trigger → %s", self, context, trigger)
        log.debug("execute(context=%s): timeout → %s", context, timeout)
        log.debug("execute(context=%s): timeout_value → %s", context, timeout_value)
        log.debug("execute(self=%s,context=%s): timeout_value → %s", self, context, timeout_value)
        if not self.deferrable:
            super().execute(context)
        else:
            # Determine the timeout to use: prefer timeout parameter, fallback to execution_timeout
            timeout_value = self.timeout
            if not timeout_value and self.execution_timeout:
                timeout_value = self.execution_timeout.total_seconds()

                log.info("execute(self=%s,context=%s): timeout → %s", self, context, timeout)
            dttm_filter = self._get_dttm_filter(context)
            log.debug("execute(self=%s,context=%s): dttm_filter → %s", self, context, dttm_filter)
            log.debug("execute(context=%s): dttm_filter → %s", context, dttm_filter)
            if AIRFLOW_V_3_0_PLUS:
                self.defer(
                    timeout=datetime.timedelta(seconds=timeout_value) if timeout_value else None,
                    trigger=WorkflowTrigger(
                        external_dag_id=self.external_dag_id,
                        external_task_group_id=self.external_task_group_id,
                        external_task_ids=self.external_task_ids,
                        allowed_states=self.allowed_states,
                        failed_states=self.failed_states,
                        skipped_states=self.skipped_states,
                        poke_interval=self.poll_interval,
                        soft_fail=self.soft_fail,
                        logical_dates=list(dttm_filter),
                        run_ids=None,
                        execution_dates=None,
                    ),
                    method_name="execute_complete",
                )
                log.debug("execute(self=%s,context=%s): external_task_ids → %s", self, context, external_task_ids)
                log.debug("execute(self=%s,context=%s): allowed_states → %s", self, context, allowed_states)
                log.debug("execute(self=%s,context=%s): failed_states → %s", self, context, failed_states)
                log.debug("execute(self=%s,context=%s): skipped_states → %s", self, context, skipped_states)
                log.debug("execute(self=%s,context=%s): poke_interval → %s", self, context, poke_interval)
                log.debug("execute(self=%s,context=%s): soft_fail → %s", self, context, soft_fail)
                log.debug("execute(self=%s,context=%s): logical_dates → %s", self, context, logical_dates)
                log.debug("execute(self=%s,context=%s): run_ids → %s", self, context, run_ids)
                log.debug("execute(self=%s,context=%s): method_name → %s", self, context, method_name)
                log.debug("execute(self=%s,context=%s): execution_dates → %s", self, context, execution_dates)
            else:
                # TODO: Remove this block when Airflow 2 support is dropped
                if self.check_existence and not self._has_checked_existence:
                    from airflow.utils.session import create_session

                    with create_session() as session:
                        self._check_for_existence(session=session)

                self.defer(
                    timeout=datetime.timedelta(seconds=timeout_value) if timeout_value else None,
                    trigger=WorkflowTrigger(
                        external_dag_id=self.external_dag_id,
                        external_task_group_id=self.external_task_group_id,
                        external_task_ids=self.external_task_ids,
                        allowed_states=self.allowed_states,
                        failed_states=self.failed_states,
                        skipped_states=self.skipped_states,
                        poke_interval=self.poll_interval,
                        soft_fail=self.soft_fail,
                        execution_dates=list(dttm_filter),
                        logical_dates=None,
                        run_ids=None,
                    ),
                    method_name="execute_complete",
                )
                log.debug("execute(context=%s): execution_dates → %s", context, execution_dates)
                log.debug("<<< Exiting execute(context=%s)", context)

    def execute_complete(self, context: Context, event: dict[str, typing.Any] | None = None) -> None:
        """Execute when the trigger fires - return immediately."""
        log.debug(">>> Entering execute_complete(context=%s,event=%s)", context, event)
        if event is None:
            raise ExternalTaskNotFoundError("No event received from trigger")

        # Re-set as attribute after coming back from deferral - to be used by listeners
        self.external_dates_filter = self._serialize_dttm_filter(self._get_dttm_filter(context))

        if event["status"] == "success":
            self.log.info("External tasks %s has executed successfully.", self.external_task_ids)
        elif event["status"] == "skipped":
            raise AirflowSkipException("External job has skipped skipping.")
        elif event["status"] == "failed":
            if self.soft_fail:
                raise AirflowSkipException("External job has failed skipping.")
            raise ExternalDagFailedError("External job has failed.")
        else:
            if self.soft_fail:
                raise AirflowSkipException("External job has failed skipping.")
            raise ExternalTaskNotFoundError(
                "Error occurred while trying to retrieve task status. Please, check the "
                "name of executed task and Dag."
            )
            log.debug("<<< Exiting execute_complete(context=%s,event=%s)", context, event)

    def _check_for_existence(self, session: Session) -> None:
        log.debug(">>> Entering _check_for_existence(session=%s)", session)
        dag_to_wait = DagModel.get_current(self.external_dag_id, session=session)
        log.debug("_check_for_existence(session=%s): dag_to_wait → %s", session, dag_to_wait)
        log.debug("_check_for_existence(self=%s,session=%s): dag_to_wait → %s", self, session, dag_to_wait)

        if not dag_to_wait:
            raise ExternalDagNotFoundError(f"The external DAG {self.external_dag_id} does not exist.")

        path = correct_maybe_zipped(dag_to_wait.fileloc)
        log.debug("_check_for_existence(self=%s,session=%s): path → %s", self, session, path)
        log.debug("_check_for_existence(session=%s): path → %s", session, path)
        if not path or not os.path.exists(path):
            raise ExternalDagDeletedError(f"The external DAG {self.external_dag_id} was deleted.")

        if self.external_task_ids:
            refreshed_dag_info = DagBag(dag_to_wait.fileloc).get_dag(self.external_dag_id)
            log.debug("_check_for_existence(self=%s,session=%s): refreshed_dag_info → %s", self, session, refreshed_dag_info)
            log.debug("_check_for_existence(session=%s): refreshed_dag_info → %s", session, refreshed_dag_info)
            if not refreshed_dag_info:
                raise ExternalDagNotFoundError(
                    f"The external DAG {self.external_dag_id} could not be loaded."
                )
            for external_task_id in self.external_task_ids:
                if not refreshed_dag_info.has_task(external_task_id):
                    raise ExternalTaskNotFoundError(
                        f"The external task {external_task_id} in DAG {self.external_dag_id} does not exist."
                    )

        if self.external_task_group_id:
            refreshed_dag_info = DagBag(dag_to_wait.fileloc).get_dag(self.external_dag_id)
            if not refreshed_dag_info:
                raise ExternalDagNotFoundError(
                    f"The external DAG {self.external_dag_id} could not be loaded."
                )
            if not refreshed_dag_info.has_task_group(self.external_task_group_id):
                raise ExternalTaskGroupNotFoundError(
                    f"The external task group '{self.external_task_group_id}' in "
                    f"DAG '{self.external_dag_id}' does not exist."
                )

                log.debug("<<< Exiting _check_for_existence(session=%s)", session)
        self._has_checked_existence = True
        log.debug("_check_for_existence(self=%s,session=%s): self._has_checked_existence → %s", self, session, self._has_checked_existence)

    def get_count(self, dttm_filter: Sequence[datetime.datetime], session: Session, states: list[str]) -> int:
        """
        Get the count of records against dttm filter and states.

        :param dttm_filter: date time filter for logical date
        :param session: airflow session object
        :param states: task or dag states
        :return: count of record against the filters
        """
        log.debug(">>> Entering get_count(dttm_filter=%s,session=%s,states=%s)", dttm_filter, session, states)
        warnings.warn(
            "This method is deprecated and will be removed in future.", DeprecationWarning, stacklevel=2
        )
        log.debug("<<< Exiting get_count(dttm_filter=%s,session=%s,states=%s)", dttm_filter, session, states)
        return _get_count(
            dttm_filter,
            self.external_task_ids,
            self.external_task_group_id,
            self.external_dag_id,
            states,
            session=session,
        )

    def get_external_task_group_task_ids(
        self, session: Session, dttm_filter: Sequence[datetime.datetime]
    ) -> list[tuple[str, int]]:
        warnings.warn(
            "This method is deprecated and will be removed in future.", DeprecationWarning, stacklevel=2
        )
        if self.external_task_group_id is None:
            return []
        return _get_external_task_group_task_ids(
            list(dttm_filter), self.external_task_group_id, self.external_dag_id, session
        )

    def _get_logical_date(self, context: Context) -> datetime.datetime:
        """
        Handle backwards- and forwards-compatible retrieval of the date.

        to pass as the positional argument to execution_date_fn.
        """
        log.debug(">>> Entering _get_logical_date(context=%s)", context)
        log.debug("_get_logical_date(context=%s): dag_run → %s", context, dag_run)
        log.debug("_get_logical_date(context=%s): logical_date → %s", context, logical_date)
        log.debug("_get_logical_date(self=%s,context=%s): logical_date → %s", self, context, logical_date)
        log.debug("_get_logical_date(self=%s,context=%s): dag_run → %s", self, context, dag_run)
        # Airflow 3.x: contexts define "logical_date" (or fall back to dag_run.run_after).
        if AIRFLOW_V_3_0_PLUS:
            logical_date = context.get("logical_date")
            dag_run = context.get("dag_run")
            if logical_date:
                return logical_date
            if dag_run and hasattr(dag_run, "run_after") and dag_run.run_after:
                return dag_run.run_after
            raise ValueError("Either `logical_date` or `dag_run.run_after` must be provided in the context")

        # Airflow 2.x and earlier: contexts used "execution_date"
        execution_date = context.get("execution_date")
        log.debug("_get_logical_date(self=%s,context=%s): execution_date → %s", self, context, execution_date)
        if not execution_date:
            raise ValueError("Either `execution_date` must be provided in the context`")
        if not isinstance(execution_date, datetime.datetime):
            raise ValueError("execution_date must be a datetime object")
        return execution_date

    def _handle_execution_date_fn(self, context: Context) -> datetime.datetime | list[datetime.datetime]:
        """
        log.debug(">>> Entering _handle_execution_date_fn(context=%s)", context)
        Handle backward compatibility.

        This function is to handle backwards compatibility with how this operator was
        previously where it only passes the logical date, but also allow for the newer
        implementation to pass all context variables as keyword arguments, to allow
        for more sophisticated returns of dates to return.
        """
        from airflow.utils.operator_helpers import make_kwargs_callable

        # Remove "logical_date" because it is already a mandatory positional argument
        logical_date = self._get_logical_date(context)
        kwargs = {k: v for k, v in context.items() if k not in {"execution_date", "logical_date"}}
        # Add "context" in the kwargs for backward compatibility (because context used to be
        # an acceptable argument of execution_date_fn)
        kwargs["context"] = context
        if TYPE_CHECKING:
            assert self.execution_date_fn is not None
        kwargs_callable = make_kwargs_callable(self.execution_date_fn)
        return kwargs_callable(logical_date, **kwargs)


class ExternalTaskMarker(EmptyOperator):
    """
    Use this operator to indicate that a task on a different DAG depends on this task.

    When this task is cleared with "Recursive" selected, Airflow will clear the task on
    the other DAG and its downstream tasks recursively. Transitive dependencies are followed
    until the recursion_depth is reached.

    :param external_dag_id: The dag_id that contains the dependent task that needs to be cleared.
    :param external_task_id: The task_id of the dependent task that needs to be cleared.
    :param logical_date: The logical date of the dependent task execution that needs to be cleared.
    :param recursion_depth: The maximum level of transitive dependencies allowed. Default is 10.
        This is mostly used for preventing cyclic dependencies. It is fine to increase
        this number if necessary. However, too many levels of transitive dependencies will make
        it slower to clear tasks in the web UI.
    """

    template_fields = ["external_dag_id", "external_task_id", "logical_date"]
    if not AIRFLOW_V_3_0_PLUS:
        template_fields.append("execution_date")

    ui_color = "#4db7db"
    operator_extra_links = [ExternalDagLink()]

    # The _serialized_fields are lazily loaded when get_serialized_fields() method is called
    __serialized_fields: ClassVar[frozenset[str] | None] = None

    def __init__(
        self,
        *,
        external_dag_id: str,
        external_task_id: str,
        logical_date: str | datetime.datetime | None = "{{ logical_date.isoformat() }}",
        recursion_depth: int = 10,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id
        if isinstance(logical_date, datetime.datetime):
            self.logical_date = logical_date.isoformat()
        elif isinstance(logical_date, str):
            self.logical_date = logical_date
        else:
            raise TypeError(
                f"Expected str or datetime.datetime type for logical_date. Got {type(logical_date)}"
            )

        if not AIRFLOW_V_3_0_PLUS:
            self.execution_date = self.logical_date

        if recursion_depth <= 0:
            raise ValueError("recursion_depth should be a positive integer")
        self.recursion_depth = recursion_depth

    @classmethod
    def get_serialized_fields(cls):
        """Serialize ExternalTaskMarker to contain exactly these fields + templated_fields ."""
        if not cls.__serialized_fields:
            cls.__serialized_fields = frozenset(super().get_serialized_fields() | {"recursion_depth"})
        return cls.__serialized_fields
