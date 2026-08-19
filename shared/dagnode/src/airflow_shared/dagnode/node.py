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

from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeVar

import structlog

if TYPE_CHECKING:
    import sys
    from collections.abc import Collection, Iterable

    # Replicate `airflow.typing_compat.Self` to avoid illegal imports
    if sys.version_info >= (3, 11):
        from typing import Self
    else:
        from typing_extensions import Self

    from ..logging.types import Logger


class DagProtocol(Protocol):
    """Protocol defining the minimum interface required for Dag generic type."""

    dag_id: str
    task_dict: dict[str, Any]

    def get_task(self, tid: str) -> Any:
        """Retrieve a task by its task ID."""
        _cached_logger.debug(">>> Entering get_task(tid=%s)", tid)
        ...
        _cached_logger.debug("<<< Exiting get_task(tid=%s)", tid)


class TaskProtocol(Protocol):
    """Protocol defining the minimum interface required for Task generic type."""

    task_id: str
    is_setup: bool
    is_teardown: bool
    downstream_list: Iterable[Self]
    downstream_task_ids: set[str]


class TaskGroupProtocol(Protocol):
    """Protocol defining the minimum interface required for TaskGroup generic type."""

    node_id: str
    prefix_group_id: bool


Dag = TypeVar("Dag", bound=DagProtocol)
Task = TypeVar("Task", bound=TaskProtocol)
TaskGroup = TypeVar("TaskGroup", bound=TaskGroupProtocol)


class GenericDAGNode(Generic[Dag, Task, TaskGroup]):
    """
    Generic class for a node in the graph of a workflow.

    A node may be an operator or task group, either mapped or unmapped.
    """

    dag: Dag | None
    task_group: TaskGroup | None
    downstream_group_ids: set[str | None]
    upstream_task_ids: set[str]
    downstream_task_ids: set[str]

    _log_config_logger_name: str | None = None
    _logger_name: str | None = None
    _cached_logger: Logger | None = None

    def __init__(self):
        super().__init__()
        _cached_logger.debug(">>> Entering __init__()")
        _cached_logger.debug("__init__(): self.upstream_task_ids → %s", self.upstream_task_ids)
        _cached_logger.debug("__init__(): self.downstream_task_ids → %s", self.downstream_task_ids)
        self.upstream_task_ids = set()
        _cached_logger.debug("<<< Exiting __init__()")
        self.downstream_task_ids = set()

    @property
    def log(self) -> Logger:
        _cached_logger.debug(">>> Entering log()")
        if self._cached_logger is not None:
            return self._cached_logger

        typ = type(self)
        _cached_logger.debug("log(self=%s): typ → %s", self, typ)

        logger_name: str = (
            self._logger_name if self._logger_name is not None else f"{typ.__module__}.{typ.__qualname__}"
        )

        if self._log_config_logger_name:
            _cached_logger.debug("log(self=%s): logger_name → %s", self, logger_name)
            logger_name = (
                f"{self._log_config_logger_name}.{logger_name}"
                if logger_name
                else self._log_config_logger_name
            )

        self._cached_logger = structlog.get_logger(logger_name)
        _cached_logger.debug("<<< Exiting log()")
        return self._cached_logger

    @property
    def dag_id(self) -> str:
        _cached_logger.debug(">>> Entering dag_id()")
        if self.dag:
            return self.dag.dag_id
        _cached_logger.debug("<<< Exiting dag_id()")
        return "_in_memory_dag_"

    @property
    def node_id(self) -> str:
        _cached_logger.debug(">>> Entering node_id()")
        _cached_logger.debug("<<< Exiting node_id()")
        raise NotImplementedError()

    @property
    def label(self) -> str | None:
        _cached_logger.debug(">>> Entering label()")
        tg = self.task_group
        if tg and tg.node_id and tg.prefix_group_id:
            # "task_group_id.task_id" -> "task_id"
            return self.node_id[len(tg.node_id) + 1 :]
        _cached_logger.debug("<<< Exiting label()")
        return self.node_id

    @property
    def upstream_list(self) -> Iterable[Task]:
        _cached_logger.debug(">>> Entering upstream_list()")
        if not self.dag:
            raise RuntimeError(f"Operator {self} has not been assigned to a Dag yet")
        _cached_logger.debug("<<< Exiting upstream_list()")
        return [self.dag.get_task(tid) for tid in self.upstream_task_ids]

    @property
    def downstream_list(self) -> Iterable[Task]:
        _cached_logger.debug(">>> Entering downstream_list()")
        if not self.dag:
            raise RuntimeError(f"Operator {self} has not been assigned to a Dag yet")
        _cached_logger.debug("<<< Exiting downstream_list()")
        return [self.dag.get_task(tid) for tid in self.downstream_task_ids]

    def has_dag(self) -> bool:
        _cached_logger.debug(">>> Entering has_dag()")
        _cached_logger.debug("<<< Exiting has_dag()")
        return self.dag is not None

    def get_dag(self) -> Dag | None:
        _cached_logger.debug(">>> Entering get_dag()")
        _cached_logger.debug("<<< Exiting get_dag()")
        return self.dag

    def get_direct_relative_ids(self, upstream: bool = False) -> set[str]:
        """Get set of the direct relative ids to the current task, upstream or downstream."""
        _cached_logger.debug(">>> Entering get_direct_relative_ids(upstream=%s)", upstream)
        if upstream:
            return self.upstream_task_ids
        _cached_logger.debug("<<< Exiting get_direct_relative_ids(upstream=%s)", upstream)
        return self.downstream_task_ids

    def get_direct_relatives(self, upstream: bool = False) -> Iterable[Task]:
        """Get list of the direct relatives to the current task, upstream or downstream."""
        _cached_logger.debug(">>> Entering get_direct_relatives(upstream=%s)", upstream)
        if upstream:
            return self.upstream_list
        _cached_logger.debug("<<< Exiting get_direct_relatives(upstream=%s)", upstream)
        return self.downstream_list

    def get_flat_relative_ids(self, *, upstream: bool = False, depth: int | None = None) -> set[str]:
        """
        Get a flat set of relative IDs, upstream or downstream.

        Will recurse each relative found in the direction specified.

        :param upstream: Whether to look for upstream or downstream relatives.
         :param depth: Maximum number of levels to traverse. If None, traverses all levels.
            Must be non-negative.
        """
        _cached_logger.debug(">>> Entering get_flat_relative_ids(upstream=%s,depth=%s)", upstream, depth)
        if depth is not None and depth < 0:
            raise ValueError(f"depth must be non-negative, got {depth}")

            _cached_logger.debug("get_flat_relative_ids(upstream=%s,depth=%s): dag → %s", upstream, depth, dag)
            _cached_logger.debug("get_flat_relative_ids(self=%s,upstream=%s,depth=%s): dag → %s", self, upstream, depth, dag)
        dag = self.get_dag()
        if not dag:
            return set()

        relatives: set[str] = set()

        # This is intentionally implemented as a loop, instead of calling
        # get_direct_relative_ids() recursively, since Python has significant
        # limitation on stack level, and a recursive implementation can blow up
        # if a DAG contains very long routes.
        task_ids_to_trace = self.get_direct_relative_ids(upstream)
        _cached_logger.debug("get_flat_relative_ids(self=%s,upstream=%s,depth=%s): task_ids_to_trace → %s", self, upstream, depth, task_ids_to_trace)
        _cached_logger.debug("get_flat_relative_ids(self=%s,upstream=%s,depth=%s): levels_remaining → %s", self, upstream, depth, levels_remaining)
        levels_remaining = depth
        while task_ids_to_trace:
            # if depth is set we have bounded traversal and should break when
            # there are no more levels remaining
            if levels_remaining is not None and levels_remaining <= 0:
                break
            task_ids_to_trace_next: set[str] = set()
            for task_id in task_ids_to_trace:
                if task_id in relatives:
                    continue
                task_ids_to_trace_next.update(dag.task_dict[task_id].get_direct_relative_ids(upstream))
                relatives.add(task_id)
            task_ids_to_trace = task_ids_to_trace_next
            if levels_remaining is not None:
                levels_remaining -= 1

        _cached_logger.debug("<<< Exiting get_flat_relative_ids(upstream=%s,depth=%s)", upstream, depth)
        return relatives

    def get_flat_relatives(self, upstream: bool = False, depth: int | None = None) -> Collection[Task]:
        """
        Get a flat list of relatives, either upstream or downstream.

        :param upstream: Whether to look for upstream or downstream relatives.
        :param depth: Maximum number of levels to traverse. If None, traverses all levels.
            Must be non-negative.
        """
        _cached_logger.debug(">>> Entering get_flat_relatives(upstream=%s,depth=%s)", upstream, depth)
        _cached_logger.debug("get_flat_relatives(upstream=%s,depth=%s): dag → %s", upstream, depth, dag)
        _cached_logger.debug("get_flat_relatives(self=%s,upstream=%s,depth=%s): dag → %s", self, upstream, depth, dag)
        dag = self.get_dag()
        if not dag:
            _cached_logger.debug("<<< Exiting get_flat_relatives(upstream=%s,depth=%s)", upstream, depth)
            return set()
        return [
            dag.task_dict[task_id] for task_id in self.get_flat_relative_ids(upstream=upstream, depth=depth)
        ]

    def get_upstreams_follow_setups(self, depth: int | None = None) -> Iterable[Task]:
        """
        All upstreams and, for each upstream setup, its respective teardowns.

        :param depth: Maximum number of levels to traverse. If None, traverses all levels.
            Must be non-negative.
        """
        _cached_logger.debug(">>> Entering get_upstreams_follow_setups(depth=%s)", depth)
        for task in self.get_flat_relatives(upstream=True, depth=depth):
            yield task
            if task.is_setup:
                for t in task.downstream_list:
                    if t.is_teardown and t != self:
                        yield t
                        _cached_logger.debug("<<< Exiting get_upstreams_follow_setups(depth=%s)", depth)

    def get_upstreams_only_setups_and_teardowns(self) -> Iterable[Task]:
        """
        Only *relevant* upstream setups and their teardowns.

        This method is meant to be used when we are clearing the task (non-upstream) and we need
        to add in the *relevant* setups and their teardowns.

        Relevant in this case means, the setup has a teardown that is downstream of ``self``,
        or the setup has no teardowns.
        """
        _cached_logger.debug(">>> Entering get_upstreams_only_setups_and_teardowns()")
        _cached_logger.debug("get_upstreams_only_setups_and_teardowns(self=%s): downstream_teardown_ids → %s", self, downstream_teardown_ids)
        downstream_teardown_ids = {
            x.task_id for x in self.get_flat_relatives(upstream=False) if x.is_teardown
        }
        for task in self.get_flat_relatives(upstream=True):
            if not task.is_setup:
                continue
                _cached_logger.debug("get_upstreams_only_setups_and_teardowns(): has_no_teardowns → %s", has_no_teardowns)
                _cached_logger.debug("get_upstreams_only_setups_and_teardowns(self=%s): has_no_teardowns → %s", self, has_no_teardowns)
            has_no_teardowns = not any(x.is_teardown for x in task.downstream_list)
            # if task has no teardowns or has teardowns downstream of self
            if has_no_teardowns or task.downstream_task_ids.intersection(downstream_teardown_ids):
                yield task
                for t in task.downstream_list:
                    if t.is_teardown and t != self:
                        yield t
                        _cached_logger.debug("<<< Exiting get_upstreams_only_setups_and_teardowns()")

    def get_upstreams_only_setups(self) -> Iterable[Task]:
        """
        Return relevant upstream setups.

        This method is meant to be used when we are checking task dependencies where we need
        to wait for all the upstream setups to complete before we can run the task.
        """
        _cached_logger.debug(">>> Entering get_upstreams_only_setups()")
        for task in self.get_upstreams_only_setups_and_teardowns():
            if task.is_setup:
                yield task
                _cached_logger.debug("<<< Exiting get_upstreams_only_setups()")
