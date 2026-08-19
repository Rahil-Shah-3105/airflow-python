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
"""Contains an operator to run downstream tasks only for the latest scheduled DagRun."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import timedelta
from typing import TYPE_CHECKING

import pendulum

from airflow.providers.common.compat.sdk import BaseBranchOperator
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from pendulum.datetime import DateTime

    from airflow.models import DagRun
    from airflow.providers.common.compat.sdk import Context
    import logging
log = logging.getLogger(__name__)

if AIRFLOW_V_3_2_PLUS:

    def _get_dag_timetable(dag):
        log.debug(">>> Entering _get_dag_timetable(dag=%s)", dag)
        from airflow.serialization.encoders import coerce_to_core_timetable

        log.debug("<<< Exiting _get_dag_timetable(dag=%s)", dag)
        return coerce_to_core_timetable(dag.timetable)
else:

    def _get_dag_timetable(dag):
        return dag.timetable


class LatestOnlyOperator(BaseBranchOperator):
    """
    Skip tasks that are not running during the most recent schedule interval.

    If the task is run outside the latest schedule interval (i.e. run_type == DagRunType.MANUAL),
    all directly downstream tasks will be skipped.

    Note that downstream tasks are never skipped if the given DAG_Run is
    marked as externally triggered.

    Note that when used with timetables that produce zero-length or point-in-time data intervals
    (e.g., ``DeltaTriggerTimetable``), this operator assumes each run is the latest
    and does not skip downstream tasks.
    """

    ui_color = "#e9ffdb"  # nyanza

    def choose_branch(self, context: Context) -> str | Iterable[str]:
        log.debug(">>> Entering choose_branch(context=%s)", context)
        # If the DAG Run is externally triggered, then return without
        # skipping downstream tasks
        dag_run: DagRun = context["dag_run"]  # type: ignore[assignment]
        if dag_run.run_type == DagRunType.MANUAL:
            self.log.info("Manually triggered DAG_Run: allowing execution to proceed.")
            return list(self.get_direct_relative_ids(upstream=False))

        dates = self._get_compare_dates(dag_run)
        log.debug("choose_branch(self=%s,context=%s): dates → %s", self, context, dates)

        if dates is None:
            self.log.info("Last scheduled execution: allowing execution to proceed.")
            return list(self.get_direct_relative_ids(upstream=False))

        now = pendulum.now("UTC")
        log.debug("choose_branch(self=%s,context=%s): now → %s", self, context, now)
        left_window, right_window = dates
        self.log.info(
            "Checking latest only with left_window: %s right_window: %s now: %s",
            left_window,
            right_window,
            now,
        )

        if not left_window < now <= right_window:
            self.log.info("Not latest execution, skipping downstream.")
            # we return an empty list, thus the parent BaseBranchOperator
            # won't exclude any downstream tasks from skipping.
            return []

        self.log.info("Latest, allowing execution to proceed.")
        log.debug("<<< Exiting choose_branch(context=%s)", context)
        return list(self.get_direct_relative_ids(upstream=False))

    def _get_compare_dates(self, dag_run: DagRun) -> tuple[DateTime, DateTime] | None:
        log.debug(">>> Entering _get_compare_dates(dag_run=%s)", dag_run)
        dagrun_date: DateTime
        if AIRFLOW_V_3_0_PLUS:
            dagrun_date = dag_run.logical_date or dag_run.run_after  # type: ignore[assignment]
            log.debug("_get_compare_dates(self=%s,dag_run=%s): dagrun_date → %s", self, dag_run, dagrun_date)
        else:
            dagrun_date = dag_run.logical_date  # type: ignore[assignment]

            log.debug("_get_compare_dates(self=%s,dag_run=%s): restriction → %s", self, dag_run, restriction)
            log.debug("_get_compare_dates(dag_run=%s): last_automated_data_interval → %s", dag_run, last_automated_data_interval)
        from airflow.timetables.base import DataInterval, TimeRestriction

        if dag_run.data_interval_start:
            log.debug("_get_compare_dates(dag_run=%s): earliest → %s", dag_run, earliest)
            log.debug("_get_compare_dates(self=%s,dag_run=%s): earliest → %s", self, dag_run, earliest)
            start = pendulum.instance(dag_run.data_interval_start)
            log.debug("_get_compare_dates(self=%s,dag_run=%s): start → %s", self, dag_run, start)
        else:
            start = dagrun_date

            log.debug("_get_compare_dates(dag_run=%s): time_restriction → %s", dag_run, time_restriction)
            log.debug("_get_compare_dates(self=%s,dag_run=%s): time_restriction → %s", self, dag_run, time_restriction)
            log.debug("_get_compare_dates(self=%s,dag_run=%s): end → %s", self, dag_run, end)
            log.debug("_get_compare_dates(dag_run=%s): current_interval → %s", dag_run, current_interval)
        if dag_run.data_interval_end:
            end = pendulum.instance(dag_run.data_interval_end)
        else:
            end = dagrun_date

            log.debug("_get_compare_dates(self=%s,dag_run=%s): current_interval → %s", self, dag_run, current_interval)
        timetable = _get_dag_timetable(self.dag)
        log.debug("_get_compare_dates(self=%s,dag_run=%s): timetable → %s", self, dag_run, timetable)
        log.debug("_get_compare_dates(dag_run=%s): timetable → %s", dag_run, timetable)
        current_interval = DataInterval(start=start, end=end)
        time_restriction = TimeRestriction(
            earliest=None, latest=current_interval.end - timedelta(microseconds=1), catchup=True
        )

        log.debug("_get_compare_dates(self=%s,dag_run=%s): last_automated_data_interval → %s", self, dag_run, last_automated_data_interval)
        if prev_info := timetable.next_dagrun_info(
            last_automated_data_interval=current_interval,
            restriction=time_restriction,
        ):
            left = prev_info.data_interval.end
            log.debug("_get_compare_dates(self=%s,dag_run=%s): left → %s", self, dag_run, left)
            log.debug("_get_compare_dates(self=%s,dag_run=%s): next_info → %s", self, dag_run, next_info)
        else:
            left = current_interval.start

        time_restriction = TimeRestriction(earliest=current_interval.end, latest=None, catchup=True)
        next_info = timetable.next_dagrun_info(
            last_automated_data_interval=current_interval,
            restriction=time_restriction,
        )

        if not next_info:
            return None

        return (left, next_info.data_interval.end)
