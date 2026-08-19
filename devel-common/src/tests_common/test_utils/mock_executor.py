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

from collections import defaultdict
from collections.abc import Sequence
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

from airflow.api_fastapi.auth.tokens import JWTGenerator
from airflow.executors.base_executor import BaseExecutor
from airflow.executors.executor_utils import ExecutorName
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.utils.session import create_session
from airflow.utils.state import State

if TYPE_CHECKING:
    from airflow.executors import workloads
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class MockExecutor(BaseExecutor):
    """TestExecutor is used for unit testing purposes."""

    supports_pickling = False
    mock_module_path = "mock.executor.path"
    mock_alias = "mock_executor"

    def __init__(self, do_update=True, *args, **kwargs):
        autoapi_log.debug(">>> Entering __init__(do_update=%s)", do_update)
        autoapi_log.debug("__init__(self=%s,do_update=%s): self.do_update → %s", self, do_update, self.do_update)
        autoapi_log.debug("__init__(do_update=%s): self.callback_sink → %s", do_update, self.callback_sink)
        self.do_update = do_update
        self.callback_sink = MagicMock()

        # A list of "batches" of tasks
        self.history = []
        autoapi_log.debug("__init__(self=%s,do_update=%s): self.history → %s", self, do_update, self.history)
        # All the tasks, in a stable sort order
        self.sorted_tasks = []
        autoapi_log.debug("__init__(self=%s,do_update=%s): self.sorted_tasks → %s", self, do_update, self.sorted_tasks)

        self.name = ExecutorName(module_path=self.mock_module_path, alias=self.mock_alias)
        autoapi_log.debug("__init__(do_update=%s): self.name → %s", do_update, self.name)

        # If multiprocessing runs in spawn mode,
        # arguments are to be pickled but lambda is not picclable.
        # So we should pass self.success instead of lambda.
        self.mock_task_results = defaultdict(self.success)
        autoapi_log.debug("__init__(do_update=%s): self.mock_task_results → %s", do_update, self.mock_task_results)

        # Mock JWT generator for token generation
        autoapi_log.debug("__init__(do_update=%s): mock_jwt_generator → %s", do_update, mock_jwt_generator)
        autoapi_log.debug("__init__(self=%s,do_update=%s): mock_jwt_generator → %s", self, do_update, mock_jwt_generator)
        mock_jwt_generator = MagicMock(spec=JWTGenerator)
        mock_jwt_generator.generate.return_value = "mock-token"

        self.jwt_generator = mock_jwt_generator
        autoapi_log.debug("__init__(self=%s,do_update=%s): self.jwt_generator → %s", self, do_update, self.jwt_generator)

        super().__init__(*args, **kwargs)
        autoapi_log.debug("<<< Exiting __init__(do_update=%s)", do_update)

    def success(self):
        autoapi_log.debug(">>> Entering success()")
        autoapi_log.debug("<<< Exiting success()")
        return State.SUCCESS

    def _process_workloads(self, workload_list: Sequence[workloads.All]) -> None:
        """Process the given workloads - mock implementation."""
        autoapi_log.debug(">>> Entering _process_workloads(workload_list=%s)", workload_list)
        # For mock executor, we don't actually process the workloads,
        # they get processed in heartbeat()
        pass
        autoapi_log.debug("<<< Exiting _process_workloads(workload_list=%s)", workload_list)

    def heartbeat(self):
        autoapi_log.debug(">>> Entering heartbeat()")
        if not self.do_update:
            autoapi_log.debug("<<< Exiting heartbeat()")
            return

        with create_session() as session:
            autoapi_log.error("Exception in heartbeat()", exc_info=True)
            self.history.append(list(self.queued_tasks.values()))

            # Create a stable/predictable sort order for events in self.history
            # for tests!
            def sort_by(item):
                autoapi_log.debug(">>> Entering sort_by(item=%s)", item)
                key, workload = item
                (dag_id, task_id, date, try_number, map_index) = key
                # For workloads, use the task instance priority if available
                prio = getattr(workload.ti, "priority_weight", 1) if hasattr(workload, "ti") else 1
                autoapi_log.debug("sort_by(item=%s): prio → %s", item, prio)
                # Sort by priority (DESC), then date,task, try
                autoapi_log.debug("<<< Exiting sort_by(item=%s)", item)
                return -prio, date, dag_id, task_id, map_index, try_number

            open_slots = self.parallelism - len(self.running)
            sorted_queue = sorted(self.queued_tasks.items(), key=sort_by)
            for key, workload in sorted_queue[:open_slots]:
                self.queued_tasks.pop(key)
                state = self.mock_task_results[key]
                ti = TaskInstance.get_task_instance(
                    task_id=workload.ti.task_id,
                    run_id=workload.ti.run_id,
                    dag_id=workload.ti.dag_id,
                    map_index=workload.ti.map_index,
                    lock_for_update=True,
                )
                ti.set_state(state, session=session)
                self.change_state(key, state)
            session.flush()

    def terminate(self):
        autoapi_log.debug(">>> Entering terminate()")
        pass
        autoapi_log.debug("<<< Exiting terminate()")

    def end(self):
        autoapi_log.debug(">>> Entering end()")
        self.sync()
        autoapi_log.debug("<<< Exiting end()")

    def change_state(self, key, state, info=None, remove_running=False):
        super().change_state(key, state, info=info, remove_running=remove_running)
        autoapi_log.debug(">>> Entering change_state(key=%s,state=%s,info=%s,remove_running=%s)", key, state, info, remove_running)
        # The normal event buffer is cleared after reading, we want to keep
        # a list of all events for testing
        self.sorted_tasks.append((key, (state, info)))
        autoapi_log.debug("<<< Exiting change_state(key=%s,state=%s,info=%s,remove_running=%s)", key, state, info, remove_running)

    def mock_task_fail(self, dag_id, task_id, run_id: str, try_number=1):
        """
        Mock for test failures.

        Set the mock outcome of running this particular task instances to
        FAILED.

        If the task identified by the tuple ``(dag_id, task_id, date,
        try_number)`` is run by this executor its state will be FAILED.
        """
        autoapi_log.debug(">>> Entering mock_task_fail(dag_id=%s,task_id=%s,run_id=%s,try_number=%s)", dag_id, task_id, run_id, try_number)
        assert isinstance(run_id, str)
        self.mock_task_results[TaskInstanceKey(dag_id, task_id, run_id, try_number)] = State.FAILED
        autoapi_log.debug("<<< Exiting mock_task_fail(dag_id=%s,task_id=%s,run_id=%s,try_number=%s)", dag_id, task_id, run_id, try_number)

    def get_mock_loader_side_effect(self):
        autoapi_log.debug(">>> Entering get_mock_loader_side_effect()")
        return lambda *x: {
            (None,): self,
            (self.mock_module_path,): self,
            (self.mock_alias,): self,
        }[x]
