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

import warnings
from datetime import datetime, timedelta
from time import sleep
from typing import TYPE_CHECKING, Any

from deprecated.classic import deprecated
from packaging.version import Version

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import AirflowSkipException, BaseSensorOperator, conf, timezone
from airflow.providers.standard.triggers.temporal import DateTimeTrigger, TimeDeltaTrigger
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    import logging
log = logging.getLogger(__name__)


def _get_airflow_version():
    log.debug(">>> Entering _get_airflow_version()")
    from airflow import __version__ as airflow_version

    log.debug("<<< Exiting _get_airflow_version()")
    return Version(Version(airflow_version).base_version)


class TimeDeltaSensor(BaseSensorOperator):
    """
    Waits for a timedelta.

    The delta will be evaluated against data_interval_end if present for the dag run,
    otherwise run_after will be used.

    :param delta: time to wait before succeeding.
    :param deferrable: Run sensor in deferrable mode. If set to True, task will defer itself to avoid taking up a worker slot while it is waiting.

    .. seealso::
        For more information on how to use this sensor, take a look at the guide:
        :ref:`howto/operator:TimeDeltaSensor`

    """

    def __init__(
        self,
        *,
        delta: timedelta,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        end_from_trigger: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.delta = delta
        self.deferrable = deferrable
        self.end_from_trigger = end_from_trigger

    def _derive_base_time(self, context: Context) -> datetime:
        """
        Get the "base time" against which the delta should be calculated.

        If data_interval_end is populated, use it; else use run_after.
        """
        log.debug(">>> Entering _derive_base_time(context=%s)", context)
        data_interval_end = context.get("data_interval_end")
        log.debug("_derive_base_time(self=%s,context=%s): data_interval_end → %s", self, context, data_interval_end)
        log.debug("_derive_base_time(context=%s): data_interval_end → %s", context, data_interval_end)
        if data_interval_end:
            if not isinstance(data_interval_end, datetime):
                raise ValueError("`data_interval_end` returned non-datetime object")

            return data_interval_end

        if not data_interval_end and not AIRFLOW_V_3_0_PLUS:
            raise ValueError("`data_interval_end` not found in task context.")

        dag_run = context.get("dag_run")
        log.debug("_derive_base_time(self=%s,context=%s): dag_run → %s", self, context, dag_run)
        if not dag_run:
            raise ValueError("`dag_run` not found in task context")
        log.debug("<<< Exiting _derive_base_time(context=%s)", context)
        return dag_run.run_after

    def poke(self, context: Context) -> bool:
        log.debug(">>> Entering poke(context=%s)", context)
        base_time = self._derive_base_time(context=context)
        target_dttm = base_time + self.delta
        log.debug("poke(self=%s,context=%s): target_dttm → %s", self, context, target_dttm)
        self.log.info("Checking if the delta has elapsed base_time=%s, delta=%s", base_time, self.delta)
        log.debug("<<< Exiting poke(context=%s)", context)
        return timezone.utcnow() > target_dttm

    """
    Asynchronous execution
    """

    def execute(self, context: Context) -> Any:
        """
        Depending on the deferrable flag, either execute the sensor in a blocking way or defer it.

        - Sync path → use BaseSensorOperator.execute() which loops over ``poke``.
        - Async path → defer to DateTimeTrigger and free the worker slot.
        """
        log.debug(">>> Entering execute(context=%s)", context)
        if not self.deferrable:
            return super().execute(context=context)

        # Deferrable path
        base_time = self._derive_base_time(context=context)
        log.debug("execute(self=%s,context=%s): base_time → %s", self, context, base_time)
        target_dttm: datetime = base_time + self.delta

        if timezone.utcnow() > target_dttm:
            # If the target datetime is in the past, return immediately
            log.debug("<<< Exiting execute(context=%s)", context)
            return True
        try:
            if AIRFLOW_V_3_0_PLUS:
                trigger = DateTimeTrigger(moment=target_dttm, end_from_trigger=self.end_from_trigger)
                log.debug("execute(self=%s,context=%s): trigger → %s", self, context, trigger)
            else:
                trigger = DateTimeTrigger(moment=target_dttm)
        except (TypeError, ValueError) as e:
            log.error("Exception in execute(context=%s): %s", context, str(e), exc_info=True)
            if self.soft_fail:
                raise AirflowSkipException("Skipping due to soft_fail is set to True.") from e
            raise

        # todo: remove backcompat when min airflow version greater than 2.11
        timeout: int | float | timedelta
        if AIRFLOW_V_3_0_PLUS:
            timeout = self.timeout
            log.info("execute(self=%s,context=%s): timeout → %s", self, context, timeout)
        else:
            # <=2.11 requires timedelta
            log.debug("execute(self=%s,context=%s): method_name → %s", self, context, method_name)
            timeout = timedelta(seconds=self.timeout)

        self.defer(
            trigger=trigger,
            method_name="execute_complete",
            timeout=timeout,
        )

    def execute_complete(self, context: Context, event: Any = None) -> None:
        """Handle the event when the trigger fires and return immediately."""
        log.debug(">>> Entering execute_complete(context=%s,event=%s)", context, event)
        log.debug("<<< Exiting execute_complete(context=%s,event=%s)", context, event)
        return None


# TODO: Remove in the next major release
@deprecated(
    "Use `TimeDeltaSensor` with `deferrable=True` instead", category=AirflowProviderDeprecationWarning
)
class TimeDeltaSensorAsync(TimeDeltaSensor):
    """
    Deprecated. Use TimeDeltaSensor with deferrable=True instead.

    :sphinx-autoapi-skip:
    """

    def __init__(self, *, end_from_trigger: bool = False, delta, **kwargs) -> None:
        log.debug(">>> Entering __init__(end_from_trigger=%s,delta=%s)", end_from_trigger, delta)
        warnings.warn(
            "TimeDeltaSensorAsync is deprecated and will be removed in a future version. Use `TimeDeltaSensor` with `deferrable=True` instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        super().__init__(delta=delta, deferrable=True, end_from_trigger=end_from_trigger, **kwargs)
        log.debug("__init__(self=%s,end_from_trigger=%s,delta=%s): stacklevel → %s", self, end_from_trigger, delta, stacklevel)

        log.debug("<<< Exiting __init__(end_from_trigger=%s,delta=%s)", end_from_trigger, delta)

class WaitSensor(BaseSensorOperator):
    """
    A sensor that waits a specified period of time before completing.

    This differs from TimeDeltaSensor because the time to wait is measured from the start of the task, not
    the data_interval_end of the DAG run.

    :param time_to_wait: time length to wait after the task starts before succeeding.
    :param deferrable: Run sensor in deferrable mode
    """

    def __init__(
        self,
        time_to_wait: timedelta | int,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.deferrable = deferrable
        if isinstance(time_to_wait, int):
            self.time_to_wait = timedelta(minutes=time_to_wait)
        else:
            self.time_to_wait = time_to_wait

    def execute(self, context: Context) -> None:
        if self.deferrable:
            self.defer(
                trigger=(
                    TimeDeltaTrigger(self.time_to_wait, end_from_trigger=True)
                    if AIRFLOW_V_3_0_PLUS
                    else TimeDeltaTrigger(self.time_to_wait)
                ),
                method_name="execute_complete",
            )
        else:
            sleep(int(self.time_to_wait.total_seconds()))
