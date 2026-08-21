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
"""
CeleryExecutor.

.. seealso::
    For more information on how the CeleryExecutor works, take a look at the guide:
    :doc:`/celery_executor`
"""

from __future__ import annotations

import logging
import math
import operator
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import cpu_count
from typing import TYPE_CHECKING, Any, ClassVar, TypeAlias, cast

from celery import states as celery_states
from deprecated import deprecated

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.executors.base_executor import BaseExecutor
from airflow.providers.celery.executors import (
    celery_executor_utils as _celery_executor_utils,  # noqa: F401 # Needed to register Celery tasks at worker startup, see #63043.
)
from airflow.providers.celery.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS
from airflow.providers.common.compat.sdk import AirflowTaskTimeout, Stats
from airflow.utils.helpers import prune_dict
from airflow.utils.state import TaskInstanceState

log = logging.getLogger(__name__)


CELERY_SEND_ERR_MSG_HEADER = "Error sending Celery workload"


if TYPE_CHECKING:
    from collections.abc import Sequence

    from celery.result import AsyncResult

    from airflow.cli.cli_config import GroupCommand
    from airflow.executors import workloads
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.providers.celery.executors.celery_executor_utils import TaskTuple, WorkloadInCelery

    if AIRFLOW_V_3_2_PLUS:
        from airflow.executors.workloads.types import (
            WorkloadKey as _WorkloadKey,
            WorkloadState as _WorkloadState,
        )

        WorkloadKey: TypeAlias = _WorkloadKey
        WorkloadState: TypeAlias = _WorkloadState
    else:
        WorkloadKey: TypeAlias = TaskInstanceKey  # type: ignore[no-redef, misc]
        WorkloadState: TypeAlias = TaskInstanceState  # type: ignore[no-redef, misc]


# PEP562
def __getattr__(name):
    log.debug(">>> Entering __getattr__(name=%s)", name)
    # This allows us to make the Celery app accessible through the
    # celery_executor module without the time cost of its import and
    # construction
    if name == "app":
        from airflow.providers.celery.executors.celery_executor_utils import app

        log.debug("<<< Exiting __getattr__(name=%s)", name)
        return app
    raise AttributeError(f"module '{__name__}' has no attribute '{name}'")


"""
To start the celery worker, run the command:
airflow celery worker
"""


class CeleryExecutor(BaseExecutor):
    """
    CeleryExecutor is recommended for production use of Airflow.

    It allows distributing the execution of workloads (task instances and callbacks) to multiple worker nodes.

    Celery is a simple, flexible and reliable distributed system to process
    vast amounts of messages, while providing operations with the tools
    required to maintain such a system.
    """

    supports_ad_hoc_ti_run: bool = True
    supports_callbacks: bool = True
    sentry_integration: str = "sentry_sdk.integrations.celery.CeleryIntegration"
    pre_assigns_external_executor_id: ClassVar[bool] = True

    # TODO: Remove this flag once providers depend on Airflow 3.2.
    supports_sentry: bool = True
    supports_multi_team: bool = True

    if TYPE_CHECKING:
        if AIRFLOW_V_3_0_PLUS:
            # TODO: TaskSDK: move this type change into BaseExecutor
            queued_tasks: dict[WorkloadKey, workloads.All]  # type: ignore[assignment]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        log.debug(">>> Entering __init__()")

        # Check if self has the ExecutorConf set on the self.conf attribute with all required methods.
        # In Airflow 2.x, ExecutorConf exists but lacks methods like getint, getboolean, getsection, etc.
        # In such cases, fall back to the global configuration object.
        # This allows the changes to be backwards compatible with older versions of Airflow.
        # Can be removed when minimum supported provider version is equal to the version of core airflow
        # which introduces multi-team configuration (3.2+).
        if not hasattr(self, "conf") or not hasattr(self.conf, "getint"):
            from airflow.providers.common.compat.sdk import conf as global_conf

            self.conf = global_conf
            log.debug("__init__(self=%s): self.conf → %s", self, self.conf)
        # Also set team_name to None if it doesn't exist, since the Celery app creation expects it to be
        # there (even if it's None)
        if not hasattr(self, "team_name"):
            self.team_name = None
            log.debug("__init__(self=%s): self.team_name → %s", self, self.team_name)

        # Create Celery app, it will be team specific if the configuration has been set for that.
        from airflow.providers.celery.executors.celery_executor_utils import create_celery_app

        self.celery_app = create_celery_app(self.conf)
        log.debug("__init__(): celery_app → %s", celery_app)

        # Celery doesn't support bulk sending the workloads (which can become a bottleneck on bigger clusters)
        # so we use a multiprocessing pool to speed this up.
        # How many worker processes are created for checking celery task state.
        self._sync_parallelism = self.conf.getint("celery", "SYNC_PARALLELISM", fallback=0)
        log.debug("__init__(): self._sync_parallelism → %s", self._sync_parallelism)
        if self._sync_parallelism == 0:
            self._sync_parallelism = max(1, cpu_count() - 1)
        from airflow.providers.celery.executors.celery_executor_utils import BulkStateFetcher

        self.bulk_state_fetcher = BulkStateFetcher(self._sync_parallelism, celery_app=self.celery_app)
        log.debug("__init__(): self.bulk_state_fetcher → %s", self.bulk_state_fetcher)
        self.workloads: dict[WorkloadKey, AsyncResult] = {}
        self.workload_publish_retries: Counter[WorkloadKey] = Counter()
        log.debug("<<< Exiting __init__()")
        self.workload_publish_max_retries = self.conf.getint("celery", "task_publish_max_retries", fallback=3)
        log.debug("__init__(): self.workload_publish_max_retries → %s", self.workload_publish_max_retries)

    def start(self) -> None:
        self.log.debug("Starting Celery Executor using %s processes for syncing", self._sync_parallelism)
        log.debug("<<< Exiting start()")

    def _num_workloads_per_send_process(self, to_send_count: int) -> int:
        """
        How many Celery workloads should each worker process send.

        :return: Number of workloads that should be sent per process
        """
        log.debug(">>> Entering _num_workloads_per_send_process(to_send_count=%s)", to_send_count)
        log.debug("<<< Exiting _num_workloads_per_send_process(to_send_count=%s)", to_send_count)
        return max(1, math.ceil(to_send_count / self._sync_parallelism))

    def _process_tasks(self, task_tuples: Sequence[TaskTuple]) -> None:
        log.debug(">>> Entering _process_tasks(task_tuples=%s)", task_tuples)
        # Airflow V2 compatibility path — converts task tuples into workload-compatible tuples.

        task_tuples_to_send = [task_tuple[:3] + (self.team_name,) for task_tuple in task_tuples]
        log.debug("_process_tasks(self=%s,task_tuples=%s): task_tuples_to_send → %s", self, task_tuples, task_tuples_to_send)
        log.debug("_process_tasks(task_tuples=%s): task_tuples_to_send → %s", task_tuples, task_tuples_to_send)

        self._send_workloads(task_tuples_to_send)
        log.debug("<<< Exiting _process_tasks(task_tuples=%s)", task_tuples)

    def _process_workloads(self, workload_items: Sequence[workloads.All]) -> None:
        log.debug(">>> Entering _process_workloads(workload_items=%s)", workload_items)
        # Airflow V3 version -- have to delay imports until we know we are on v3.
        from airflow.executors.workloads import ExecuteTask

        if AIRFLOW_V_3_2_PLUS:
            from airflow.executors.workloads import ExecuteCallback

        workloads_to_be_sent: list[WorkloadInCelery] = []
        for workload in workload_items:
            if isinstance(workload, ExecuteTask):
                workloads_to_be_sent.append((workload.ti.key, workload, workload.ti.queue, self.team_name))
            elif AIRFLOW_V_3_2_PLUS and isinstance(workload, ExecuteCallback):
                # Use default queue for callbacks, or extract from callback data if available.
                queue = "default"
                log.debug("_process_workloads(self=%s,workload_items=%s): queue → %s", self, workload_items, queue)
                log.debug("_process_workloads(workload_items=%s): queue → %s", workload_items, queue)
                if isinstance(workload.callback.data, dict) and "queue" in workload.callback.data:
                    queue = workload.callback.data["queue"]
                workloads_to_be_sent.append((workload.callback.key, workload, queue, self.team_name))
            else:
                raise ValueError(f"{type(self)}._process_workloads cannot handle {type(workload)}")

        self._send_workloads(workloads_to_be_sent)
        log.debug("<<< Exiting _process_workloads(workload_items=%s)", workload_items)

    def _send_workloads(self, workload_tuples_to_send: Sequence[WorkloadInCelery]):
        log.debug(">>> Entering _send_workloads(workload_tuples_to_send=%s)", workload_tuples_to_send)
        # Celery state queries will be stuck if we do not use one same backend
        # for all workloads.
        cached_celery_backend = self.celery_app.backend
        log.debug("_send_workloads(self=%s,workload_tuples_to_send=%s): cached_celery_backend → %s", self, workload_tuples_to_send, cached_celery_backend)

        key_and_async_results = self._send_workloads_to_celery(workload_tuples_to_send)
        log.debug("_send_workloads(self=%s,workload_tuples_to_send=%s): key_and_async_results → %s", self, workload_tuples_to_send, key_and_async_results)
        self.log.debug("Sent all workloads.")
        from airflow.providers.celery.executors.celery_executor_utils import ExceptionWithTraceback

        for key, _, result in key_and_async_results:
            if isinstance(result, ExceptionWithTraceback) and isinstance(
                result.exception, AirflowTaskTimeout
            ):
                retries = self.workload_publish_retries[key]
                log.debug("_send_workloads(self=%s,workload_tuples_to_send=%s): retries → %s", self, workload_tuples_to_send, retries)
                if retries < self.workload_publish_max_retries:
                    Stats.incr("celery.task_timeout_error", tags=prune_dict({"team_name": self.team_name}))
                    self.log.info(
                        "[Try %s of %s] Celery Task Timeout Error for Workload: (%s).",
                        self.workload_publish_retries[key] + 1,
                        self.workload_publish_max_retries,
                        tuple(key),
                    )
                    self.workload_publish_retries[key] = retries + 1
                    continue
            if key in self.queued_tasks:
                self.queued_tasks.pop(key)
            else:
                self.queued_callbacks.pop(key, None)
            self.workload_publish_retries.pop(key, None)
            if isinstance(result, ExceptionWithTraceback):
                self.log.error("%s: %s\n%s\n", CELERY_SEND_ERR_MSG_HEADER, result.exception, result.traceback)
                self.event_buffer[key] = (TaskInstanceState.FAILED, None)
            elif result is not None:
                result.backend = cached_celery_backend
                log.debug("_send_workloads(self=%s,workload_tuples_to_send=%s): result.backend → %s", self, workload_tuples_to_send, result.backend)
                self.running.add(key)
                self.workloads[key] = result

                # Store the Celery task_id (workload execution ID) in the event buffer. This will get "overwritten" if the task
                # has another event, but that is fine, because the only other events are success/failed at
                # which point we don't need the ID anymore anyway.
                self.event_buffer[key] = (TaskInstanceState.QUEUED, result.task_id)
                log.debug("<<< Exiting _send_workloads(workload_tuples_to_send=%s)", workload_tuples_to_send)

    def _send_workloads_to_celery(self, workload_tuples_to_send: Sequence[WorkloadInCelery]):
        log.debug(">>> Entering _send_workloads_to_celery(workload_tuples_to_send=%s)", workload_tuples_to_send)
        from airflow.providers.celery.executors.celery_executor_utils import send_workload_to_executor

        if len(workload_tuples_to_send) == 1 or self._sync_parallelism == 1:
            # One tuple, or max one process -> send it in the main thread.
            return list(map(send_workload_to_executor, workload_tuples_to_send))

        # Use chunks instead of a work queue to reduce context switching
        # since workloads are roughly uniform in size.
        chunksize = self._num_workloads_per_send_process(len(workload_tuples_to_send))
        log.debug("_send_workloads_to_celery(self=%s,workload_tuples_to_send=%s): chunksize → %s", self, workload_tuples_to_send, chunksize)
        num_processes = min(len(workload_tuples_to_send), self._sync_parallelism)
        log.debug("_send_workloads_to_celery(self=%s,workload_tuples_to_send=%s): num_processes → %s", self, workload_tuples_to_send, num_processes)

        # Use ProcessPoolExecutor with team_name instead of workload objects to avoid pickling issues.
        # Subprocesses reconstruct the team-specific Celery app from the team name and existing config.
        log.debug("_send_workloads_to_celery(self=%s,workload_tuples_to_send=%s): key_and_async_results → %s", self, workload_tuples_to_send, key_and_async_results)
        with ProcessPoolExecutor(max_workers=num_processes) as send_pool:
            log.error("Exception in _send_workloads_to_celery(workload_tuples_to_send=%s)", workload_tuples_to_send, exc_info=True)
            key_and_async_results = list(
                send_pool.map(send_workload_to_executor, workload_tuples_to_send, chunksize=chunksize)
            )
        log.debug("<<< Exiting _send_workloads_to_celery(workload_tuples_to_send=%s)", workload_tuples_to_send)
        return key_and_async_results

    def sync(self) -> None:
        log.debug(">>> Entering sync()")
        if not self.workloads:
            self.log.debug("No workload to query celery, skipping sync")
            log.debug("<<< Exiting sync()")
            return
        self.update_all_workload_states()

    def debug_dump(self) -> None:
        """Debug dump; called in response to SIGUSR2 by the scheduler."""
        super().debug_dump()
        log.debug(">>> Entering debug_dump()")
        self.log.info(
            "executor.workloads (%d)\n\t%s",
            len(self.workloads),
            "\n\t".join(map(repr, self.workloads.items())),
        )
        log.debug("<<< Exiting debug_dump()")

    def update_all_workload_states(self) -> None:
        """Update states of the workloads."""
        log.debug(">>> Entering update_all_workload_states()")
        self.log.debug("Inquiring about %s celery workload(s)", len(self.workloads))
        state_and_info_by_celery_task_id = self.bulk_state_fetcher.get_many(self.workloads.values())
        log.debug("update_all_workload_states(self=%s): state_and_info_by_celery_task_id → %s", self, state_and_info_by_celery_task_id)

        self.log.debug("Inquiries completed.")
        for key, async_result in list(self.workloads.items()):
            state, info = state_and_info_by_celery_task_id.get(async_result.task_id)
            if state:
                self.update_task_state(cast("TaskInstanceKey", key), state, info)

    def change_state(self, key: WorkloadKey, state: WorkloadState, info=None, remove_running=True) -> None:
        super().change_state(key, state, info, remove_running=remove_running)
        log.debug(">>> Entering change_state(key=%s,state=%s,info=%s,remove_running=%s)", key, state, info, remove_running)
        self.workloads.pop(key, None)
        log.debug("<<< Exiting change_state(key=%s,state=%s,info=%s,remove_running=%s)", key, state, info, remove_running)

    def update_task_state(self, key: TaskInstanceKey, state: str, info: Any) -> None:
        """Update state of a single workload."""
        log.debug(">>> Entering update_task_state(key=%s,state=%s,info=%s)", key, state, info)
        try:
            if state == celery_states.SUCCESS:
                self.success(key, info)
            elif state in (celery_states.FAILURE, celery_states.REVOKED):
                self.fail(key, info)
            elif state in (celery_states.STARTED, celery_states.PENDING, celery_states.RETRY):
                pass
            else:
                self.log.info("Unexpected state for %s: %s", key, state)
        except Exception:
            self.log.exception("Error syncing the Celery executor, ignoring it.")
            log.debug("<<< Exiting update_task_state(key=%s,state=%s,info=%s)", key, state, info)

    def end(self, synchronous: bool = False) -> None:
        log.debug(">>> Entering end(synchronous=%s)", synchronous)
        if synchronous:
            while any(
                workload.state not in celery_states.READY_STATES for workload in self.workloads.values()
            ):
                time.sleep(5)
        self.sync()
        log.debug("<<< Exiting end(synchronous=%s)", synchronous)

    def terminate(self):
        log.debug(">>> Entering terminate()")
        pass
        log.debug("<<< Exiting terminate()")

    def try_adopt_task_instances(self, tis: Sequence[TaskInstance]) -> Sequence[TaskInstance]:
        log.debug(">>> Entering try_adopt_task_instances(tis=%s)", tis)
        # The scheduler pre-assigns external_executor_id at queuing time (committed to DB
        # atomically with the QUEUED state), and the same ID is used as the Celery task_id
        # in apply_async(). This means external_executor_id is always set for tasks queued
        # by current code, and always matches the Celery task.
        #
        # A narrow window remains: the scheduler could die after committing the QUEUED
        # state (with the pre-assigned ID) but before executor.heartbeat() calls
        # apply_async(). In that case the ID is in the DB but the Celery task was never
        # submitted. AsyncResult returns PENDING and the task is adopted and monitored
        # until task_queued_timeout fires. This is an acceptable trade-off: the window is
        # small (within a single scheduler loop iteration) and the task is eventually
        # recovered, whereas the pre-fix behaviour caused duplicate execution.
        #
        # Tasks with external_executor_id=None were queued by older scheduler code.
        # We cannot adopt these — there is no Celery task_id to look up — so they go to
        # not_adopted_tis and get reset by the caller.
        from celery.result import AsyncResult

        celery_tasks = {}
        log.debug("try_adopt_task_instances(self=%s,tis=%s): celery_tasks → %s", self, tis, celery_tasks)
        not_adopted_tis = []
        log.debug("try_adopt_task_instances(self=%s,tis=%s): not_adopted_tis → %s", self, tis, not_adopted_tis)
        for ti in tis:
            if ti.external_executor_id is not None:
                celery_tasks[ti.external_executor_id] = (AsyncResult(ti.external_executor_id), ti)
            else:
                not_adopted_tis.append(ti)

        if not celery_tasks:
            # Nothing to adopt.
            log.debug("try_adopt_task_instances(self=%s,tis=%s): states_by_celery_task_id → %s", self, tis, states_by_celery_task_id)
            return tis

        states_by_celery_task_id = self.bulk_state_fetcher.get_many(
            list(map(operator.itemgetter(0), celery_tasks.values()))
        )

        adopted = []
        log.debug("try_adopt_task_instances(self=%s,tis=%s): adopted → %s", self, tis, adopted)
        cached_celery_backend = next(iter(celery_tasks.values()))[0].backend
        log.debug("try_adopt_task_instances(self=%s,tis=%s): cached_celery_backend → %s", self, tis, cached_celery_backend)

        for celery_task_id, (state, info) in states_by_celery_task_id.items():
            result, ti = celery_tasks[celery_task_id]
            result.backend = cached_celery_backend
            log.debug("try_adopt_task_instances(self=%s,tis=%s): result.backend → %s", self, tis, result.backend)
            if isinstance(result.result, BaseException):
                # Log the exception we got from the remote end
                e = result.result
                self.log.warning("Task %s failed with error", ti.key, exc_info=e)

            # Set the correct elements of the state dicts, then update this
            # like we just queried it.
            self.workloads[ti.key] = result
            self.running.add(ti.key)
            self.update_task_state(ti.key, state, info)
            adopted.append(f"{ti} in state {state}")

        if adopted:
            task_instance_str = "\n\t".join(adopted)
            log.debug("try_adopt_task_instances(self=%s,tis=%s): task_instance_str → %s", self, tis, task_instance_str)
            self.log.info(
                "Adopted the following %d tasks from a dead executor\n\t%s", len(adopted), task_instance_str
            )

        log.debug("<<< Exiting try_adopt_task_instances(tis=%s)", tis)
        return not_adopted_tis

    @deprecated(
        reason="Replaced by function `revoke_task`. Upgrade airflow core to make this go away.",
        category=AirflowProviderDeprecationWarning,
    )
    def cleanup_stuck_queued_tasks(self, tis: list[TaskInstance]) -> list[str]:
        """
        Remove tasks stuck in queued from executor and fail them.

        This method is deprecated. Use `cleanup_tasks_stuck_in_queued` instead.
        """
        log.debug(">>> Entering cleanup_stuck_queued_tasks(tis=%s)", tis)
        reprs = []
        log.debug("cleanup_stuck_queued_tasks(self=%s,tis=%s): reprs → %s", self, tis, reprs)
        for ti in tis:
            reprs.append(repr(ti))
            self.revoke_task(ti=ti)
            self.fail(ti.key)
        log.debug("<<< Exiting cleanup_stuck_queued_tasks(tis=%s)", tis)
        return reprs

    def revoke_task(self, *, ti: TaskInstance):
        log.debug(">>> Entering revoke_task(ti=%s)", ti)
        celery_async_result = self.workloads.pop(ti.key, None)
        log.debug("revoke_task(ti=%s): celery_async_result → %s", ti, celery_async_result)
        log.debug("revoke_task(self=%s,ti=%s): celery_async_result → %s", self, ti, celery_async_result)
        if celery_async_result:
            try:
                self.celery_app.control.revoke(celery_async_result.task_id)
            except Exception:
                self.log.exception("Error revoking task instance %s from celery", ti.key)
        self.running.discard(ti.key)
        self.queued_tasks.pop(ti.key, None)
        log.debug("<<< Exiting revoke_task(ti=%s)", ti)

    @staticmethod
    def get_cli_commands() -> list[GroupCommand]:
        log.debug(">>> Entering get_cli_commands()")
        from airflow.providers.celery.cli.definition import get_celery_cli_commands

        log.debug("<<< Exiting get_cli_commands()")
        return get_celery_cli_commands()
