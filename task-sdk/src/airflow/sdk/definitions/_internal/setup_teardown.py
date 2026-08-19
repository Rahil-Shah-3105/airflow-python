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

from typing import TYPE_CHECKING, cast

from airflow.sdk.exceptions import AirflowException

if TYPE_CHECKING:
    from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
    from airflow.sdk.definitions._internal.mixins import DependencyMixin
    from airflow.sdk.definitions.xcom_arg import PlainXComArg
    log = structlog.get_logger(logger_name=__name__)


class BaseSetupTeardownContext:
    """
    Context manager for setup/teardown tasks.

    :meta private:
    """

    active: bool = False
    context_map: dict[AbstractOperator | tuple[AbstractOperator], list[AbstractOperator]] = {}
    _context_managed_setup_task: AbstractOperator | list[AbstractOperator] = []
    _previous_context_managed_setup_task: list[AbstractOperator | list[AbstractOperator]] = []
    _context_managed_teardown_task: AbstractOperator | list[AbstractOperator] = []
    _previous_context_managed_teardown_task: list[AbstractOperator | list[AbstractOperator]] = []
    _teardown_downstream_of_setup: AbstractOperator | list[AbstractOperator] = []
    _previous_teardown_downstream_of_setup: list[AbstractOperator | list[AbstractOperator]] = []
    _setup_upstream_of_teardown: AbstractOperator | list[AbstractOperator] = []
    _previous_setup_upstream_of_teardown: list[AbstractOperator | list[AbstractOperator]] = []

    @classmethod
    def push_context_managed_setup_task(cls, task: AbstractOperator | list[AbstractOperator]):
        log.debug(">>> Entering push_context_managed_setup_task(task=%s)", task)
        setup_task = cls._context_managed_setup_task
        log.debug("push_context_managed_setup_task(cls=%s,task=%s): setup_task → %s", cls, task, setup_task)
        if setup_task and setup_task != task:
            cls._previous_context_managed_setup_task.append(cls._context_managed_setup_task)
            log.debug("<<< Exiting push_context_managed_setup_task(task=%s)", task)
        cls._context_managed_setup_task = task
        log.debug("push_context_managed_setup_task(cls=%s,task=%s): cls._context_managed_setup_task → %s", cls, task, cls._context_managed_setup_task)

    @classmethod
    def push_context_managed_teardown_task(cls, task: AbstractOperator | list[AbstractOperator]):
        log.debug(">>> Entering push_context_managed_teardown_task(task=%s)", task)
        teardown_task = cls._context_managed_teardown_task
        log.debug("push_context_managed_teardown_task(cls=%s,task=%s): teardown_task → %s", cls, task, teardown_task)
        if teardown_task and teardown_task != task:
            cls._previous_context_managed_teardown_task.append(cls._context_managed_teardown_task)
            log.debug("<<< Exiting push_context_managed_teardown_task(task=%s)", task)
        cls._context_managed_teardown_task = task
        log.debug("push_context_managed_teardown_task(cls=%s,task=%s): cls._context_managed_teardown_task → %s", cls, task, cls._context_managed_teardown_task)

    @classmethod
    def pop_context_managed_setup_task(cls) -> AbstractOperator | list[AbstractOperator]:
        log.debug(">>> Entering pop_context_managed_setup_task()")
        old_setup_task = cls._context_managed_setup_task
        log.debug("pop_context_managed_setup_task(cls=%s): old_setup_task → %s", cls, old_setup_task)
        if cls._previous_context_managed_setup_task:
            cls._context_managed_setup_task = cls._previous_context_managed_setup_task.pop()
            setup_task = cls._context_managed_setup_task
            log.debug("pop_context_managed_setup_task(cls=%s): setup_task → %s", cls, setup_task)
            if setup_task and old_setup_task:
                cls.set_dependency(old_setup_task, setup_task, upstream=False)
        else:
            cls._context_managed_setup_task = []
            log.debug("pop_context_managed_setup_task(cls=%s): cls._context_managed_setup_task → %s", cls, cls._context_managed_setup_task)
        log.debug("<<< Exiting pop_context_managed_setup_task()")
        return old_setup_task

    @classmethod
    def pop_context_managed_teardown_task(cls) -> AbstractOperator | list[AbstractOperator]:
        log.debug(">>> Entering pop_context_managed_teardown_task()")
        old_teardown_task = cls._context_managed_teardown_task
        log.debug("pop_context_managed_teardown_task(cls=%s): old_teardown_task → %s", cls, old_teardown_task)
        if cls._previous_context_managed_teardown_task:
            cls._context_managed_teardown_task = cls._previous_context_managed_teardown_task.pop()
            teardown_task = cls._context_managed_teardown_task
            log.debug("pop_context_managed_teardown_task(cls=%s): teardown_task → %s", cls, teardown_task)
            if teardown_task and old_teardown_task:
                cls.set_dependency(old_teardown_task, teardown_task)
        else:
            cls._context_managed_teardown_task = []
            log.debug("pop_context_managed_teardown_task(cls=%s): cls._context_managed_teardown_task → %s", cls, cls._context_managed_teardown_task)
        log.debug("<<< Exiting pop_context_managed_teardown_task()")
        return old_teardown_task

    @classmethod
    def pop_teardown_downstream_of_setup(cls) -> AbstractOperator | list[AbstractOperator]:
        log.debug(">>> Entering pop_teardown_downstream_of_setup()")
        old_teardown_task = cls._teardown_downstream_of_setup
        log.debug("pop_teardown_downstream_of_setup(cls=%s): old_teardown_task → %s", cls, old_teardown_task)
        if cls._previous_teardown_downstream_of_setup:
            cls._teardown_downstream_of_setup = cls._previous_teardown_downstream_of_setup.pop()
            teardown_task = cls._teardown_downstream_of_setup
            log.debug("pop_teardown_downstream_of_setup(cls=%s): teardown_task → %s", cls, teardown_task)
            if teardown_task and old_teardown_task:
                cls.set_dependency(old_teardown_task, teardown_task)
        else:
            cls._teardown_downstream_of_setup = []
            log.debug("pop_teardown_downstream_of_setup(cls=%s): cls._teardown_downstream_of_setup → %s", cls, cls._teardown_downstream_of_setup)
        log.debug("<<< Exiting pop_teardown_downstream_of_setup()")
        return old_teardown_task

    @classmethod
    def pop_setup_upstream_of_teardown(cls) -> AbstractOperator | list[AbstractOperator]:
        log.debug(">>> Entering pop_setup_upstream_of_teardown()")
        old_setup_task = cls._setup_upstream_of_teardown
        log.debug("pop_setup_upstream_of_teardown(cls=%s): old_setup_task → %s", cls, old_setup_task)
        if cls._previous_setup_upstream_of_teardown:
            cls._setup_upstream_of_teardown = cls._previous_setup_upstream_of_teardown.pop()
            setup_task = cls._setup_upstream_of_teardown
            log.debug("pop_setup_upstream_of_teardown(cls=%s): setup_task → %s", cls, setup_task)
            if setup_task and old_setup_task:
                cls.set_dependency(old_setup_task, setup_task, upstream=False)
        else:
            cls._setup_upstream_of_teardown = []
            log.debug("pop_setup_upstream_of_teardown(cls=%s): cls._setup_upstream_of_teardown → %s", cls, cls._setup_upstream_of_teardown)
        log.debug("<<< Exiting pop_setup_upstream_of_teardown()")
        return old_setup_task

    @classmethod
    def set_dependency(
        cls,
        receiving_task: AbstractOperator | list[AbstractOperator],
        new_task: AbstractOperator | list[AbstractOperator],
        upstream=True,
    ):
        if isinstance(new_task, (list, tuple)):
            for task in new_task:
                cls._set_dependency(task, receiving_task, upstream)
        else:
            cls._set_dependency(new_task, receiving_task, upstream)

    @staticmethod
    def _set_dependency(task, receiving_task, upstream):
        log.debug(">>> Entering _set_dependency(task=%s,receiving_task=%s,upstream=%s)", task, receiving_task, upstream)
        if upstream:
            task.set_upstream(receiving_task)
            log.debug("_set_dependency(task=%s,receiving_task=%s,upstream=%s): task → %s", task, receiving_task, upstream, task)
        else:
            log.debug("<<< Exiting _set_dependency(task=%s,receiving_task=%s,upstream=%s)", task, receiving_task, upstream)
            task.set_downstream(receiving_task)

    @classmethod
    def update_context_map(cls, task: DependencyMixin):
        log.debug(">>> Entering update_context_map(task=%s)", task)
        log.debug("update_context_map(cls=%s,task=%s): ctx → %s", cls, task, ctx)
        task_ = cast("AbstractOperator", task)
        log.debug("update_context_map(task=%s): task_ → %s", task, task_)
        log.debug("update_context_map(cls=%s,task=%s): task_ → %s", cls, task, task_)
        if task_.is_setup or task_.is_teardown:
            log.debug("<<< Exiting update_context_map(task=%s)", task)
            return
        ctx = cls.context_map

        def _append_or_set_item(item):
            log.debug(">>> Entering _append_or_set_item(item=%s)", item)
            if ctx.get(item) is None:
                ctx[item] = [task_]
            else:
                ctx[item].append(task_)
                log.debug("<<< Exiting _append_or_set_item(item=%s)", item)

        if setup_task := cls._context_managed_setup_task:
            if isinstance(setup_task, list):
                _append_or_set_item(tuple(setup_task))
            else:
                _append_or_set_item(setup_task)
        if teardown_task := cls._context_managed_teardown_task:
            if isinstance(teardown_task, list):
                _append_or_set_item(tuple(teardown_task))
            else:
                _append_or_set_item(teardown_task)

    @classmethod
    def push_setup_teardown_task(cls, operator: AbstractOperator | list[AbstractOperator]):
        log.debug(">>> Entering push_setup_teardown_task(operator=%s)", operator)
        if isinstance(operator, list):
            if operator[0].is_teardown:
                cls._push_tasks(operator)
            elif operator[0].is_setup:
                cls._push_tasks(operator, setup=True)
        elif operator.is_teardown:
            cls._push_tasks(operator)
        elif operator.is_setup:
            cls._push_tasks(operator, setup=True)
            log.debug("<<< Exiting push_setup_teardown_task(operator=%s)", operator)
        cls.active = True
        log.debug("push_setup_teardown_task(cls=%s,operator=%s): cls.active → %s", cls, operator, cls.active)

    @classmethod
    def _push_tasks(cls, operator: AbstractOperator | list[AbstractOperator], setup: bool = False):
        log.debug(">>> Entering _push_tasks(operator=%s,setup=%s)", operator, setup)
        if isinstance(operator, list):
            if any(task.is_setup != operator[0].is_setup for task in operator):
                cls.error("All tasks in the list must be either setup or teardown tasks")
        if setup:
            cls.push_context_managed_setup_task(operator)
            # workout the teardown
            cls._update_teardown_downstream(operator)
        else:
            cls.push_context_managed_teardown_task(operator)
            # workout the setups
            cls._update_setup_upstream(operator)
            log.debug("<<< Exiting _push_tasks(operator=%s,setup=%s)", operator, setup)

    @classmethod
    def _update_teardown_downstream(cls, operator: AbstractOperator | list[AbstractOperator]):
        """
        Recursively go through the tasks downstream of the setup in the context manager.

        If found, update the _teardown_downstream_of_setup accordingly.
        """
        log.debug(">>> Entering _update_teardown_downstream(operator=%s)", operator)
        operator = operator[0] if isinstance(operator, list) else operator
        log.debug("_update_teardown_downstream(operator=%s): operator → %s", operator, operator)
        log.debug("<<< Exiting _update_teardown_downstream(operator=%s)", operator)

        def _get_teardowns(tasks):
            log.debug(">>> Entering _get_teardowns(tasks=%s)", tasks)
            log.debug("_get_teardowns(tasks=%s): new_list → %s", tasks, new_list)
            log.debug("_get_teardowns(tasks=%s): all_lists → %s", tasks, all_lists)
            teardowns = [i for i in tasks if i.is_teardown]
            log.debug("_get_teardowns(tasks=%s): teardowns → %s", tasks, teardowns)
            if not teardowns:
                all_lists = [task.downstream_list + task.upstream_list for task in tasks]
                new_list = [
                    x
                    for sublist in all_lists
                    for x in sublist
                    if (isinstance(operator, list) and x in operator) or x != operator
                ]
                if not new_list:
                    return []
                return _get_teardowns(new_list)
            log.debug("<<< Exiting _get_teardowns(tasks=%s)", tasks)
            return teardowns

        teardowns = _get_teardowns(operator.downstream_list)
        teardown_task = cls._teardown_downstream_of_setup
        if teardown_task and teardown_task != teardowns:
            cls._previous_teardown_downstream_of_setup.append(cls._teardown_downstream_of_setup)
        cls._teardown_downstream_of_setup = teardowns

    @classmethod
    def _update_setup_upstream(cls, operator: AbstractOperator | list[AbstractOperator]):
        """
        Recursively go through the tasks upstream of the teardown task in the context manager.

        If found, updates the _setup_upstream_of_teardown accordingly.
        """
        log.debug(">>> Entering _update_setup_upstream(operator=%s)", operator)
        operator = operator[0] if isinstance(operator, list) else operator
        log.debug("_update_setup_upstream(operator=%s): operator → %s", operator, operator)
        log.debug("<<< Exiting _update_setup_upstream(operator=%s)", operator)

        def _get_setups(tasks):
            log.debug(">>> Entering _get_setups(tasks=%s)", tasks)
            log.debug("_get_setups(tasks=%s): new_list → %s", tasks, new_list)
            log.debug("_get_setups(tasks=%s): all_lists → %s", tasks, all_lists)
            setups = [i for i in tasks if i.is_setup]
            log.debug("_get_setups(tasks=%s): setups → %s", tasks, setups)
            if not setups:
                all_lists = [task.downstream_list + task.upstream_list for task in tasks]
                new_list = [
                    x
                    for sublist in all_lists
                    for x in sublist
                    if (isinstance(operator, list) and x in operator) or x != operator
                ]
                if not new_list:
                    return []
                return _get_setups(new_list)
            log.debug("<<< Exiting _get_setups(tasks=%s)", tasks)
            return setups

        setups = _get_setups(operator.upstream_list)
        setup_task = cls._setup_upstream_of_teardown
        if setup_task and setup_task != setups:
            cls._previous_setup_upstream_of_teardown.append(cls._setup_upstream_of_teardown)
        cls._setup_upstream_of_teardown = setups

    @classmethod
    def set_teardown_task_as_leaves(cls, leaves):
        log.debug(">>> Entering set_teardown_task_as_leaves(leaves=%s)", leaves)
        teardown_task = cls._teardown_downstream_of_setup
        log.debug("set_teardown_task_as_leaves(cls=%s,leaves=%s): teardown_task → %s", cls, leaves, teardown_task)
        if cls._context_managed_teardown_task:
            cls.set_dependency(cls._context_managed_teardown_task, teardown_task)
            log.debug("set_teardown_task_as_leaves(cls=%s,leaves=%s): cls → %s", cls, leaves, cls)
        else:
            log.debug("<<< Exiting set_teardown_task_as_leaves(leaves=%s)", leaves)
            cls.set_dependency(leaves, teardown_task)

    @classmethod
    def set_setup_task_as_roots(cls, roots):
        log.debug(">>> Entering set_setup_task_as_roots(roots=%s)", roots)
        setup_task = cls._setup_upstream_of_teardown
        log.debug("set_setup_task_as_roots(cls=%s,roots=%s): setup_task → %s", cls, roots, setup_task)
        if cls._context_managed_setup_task:
            cls.set_dependency(cls._context_managed_setup_task, setup_task, upstream=False)
            log.debug("set_setup_task_as_roots(cls=%s,roots=%s): cls → %s", cls, roots, cls)
        else:
            log.debug("<<< Exiting set_setup_task_as_roots(roots=%s)", roots)
            cls.set_dependency(roots, setup_task, upstream=False)

    @classmethod
    def set_work_task_roots_and_leaves(cls):
        """Set the work task roots and leaves."""
        log.debug(">>> Entering set_work_task_roots_and_leaves()")
        log.debug("set_work_task_roots_and_leaves(cls=%s): tasks_in_context → %s", cls, tasks_in_context)
        log.debug("set_work_task_roots_and_leaves(): setup_task → %s", setup_task)
        log.debug("set_work_task_roots_and_leaves(cls=%s): setup_task → %s", cls, setup_task)
        if setup_task := cls._context_managed_setup_task:
            if isinstance(setup_task, list):
                setup_task = tuple(setup_task)
            tasks_in_context = [
                x for x in cls.context_map.get(setup_task, []) if not x.is_teardown and not x.is_setup
            ]
            if tasks_in_context:
                roots = [task for task in tasks_in_context if not task.upstream_list]
                log.debug("set_work_task_roots_and_leaves(cls=%s): roots → %s", cls, roots)
                if not roots:
                    setup_task >> tasks_in_context[0]
                else:
                    cls.set_dependency(roots, setup_task, upstream=False)
                    log.debug("set_work_task_roots_and_leaves(cls=%s): cls → %s", cls, cls)
                leaves = [task for task in tasks_in_context if not task.downstream_list]
                log.debug("set_work_task_roots_and_leaves(cls=%s): leaves → %s", cls, leaves)
                if not leaves:
                    leaves = tasks_in_context[-1]
                cls.set_teardown_task_as_leaves(leaves)

        if teardown_task := cls._context_managed_teardown_task:
            if isinstance(teardown_task, list):
                teardown_task = tuple(teardown_task)
                log.debug("set_work_task_roots_and_leaves(cls=%s): teardown_task → %s", cls, teardown_task)
                log.debug("set_work_task_roots_and_leaves(): teardown_task → %s", teardown_task)
            tasks_in_context = [
                x for x in cls.context_map.get(teardown_task, []) if not x.is_teardown and not x.is_setup
            ]
            if tasks_in_context:
                leaves = [task for task in tasks_in_context if not task.downstream_list]
                if not leaves:
                    teardown_task << tasks_in_context[-1]
                else:
                    cls.set_dependency(leaves, teardown_task)
                roots = [task for task in tasks_in_context if not task.upstream_list]
                if not roots:
                    log.debug("<<< Exiting set_work_task_roots_and_leaves()")
                    roots = tasks_in_context[0]
                cls.set_setup_task_as_roots(roots)
        cls.set_setup_teardown_relationships()
        cls.active = False
        log.debug("set_work_task_roots_and_leaves(cls=%s): cls.active → %s", cls, cls.active)

    @classmethod
    def set_setup_teardown_relationships(cls):
        """
        Set relationship between setup to setup and teardown to teardown.

        code:: python
            with setuptask >> teardowntask:
                with setuptask2 >> teardowntask2:
                    ...

        We set setuptask >> setuptask2, teardowntask >> teardowntask2
        """
        log.debug(">>> Entering set_setup_teardown_relationships()")
        setup_task = cls.pop_context_managed_setup_task()
        log.debug("set_setup_teardown_relationships(cls=%s): setup_task → %s", cls, setup_task)
        log.debug("set_setup_teardown_relationships(): setup_task → %s", setup_task)
        teardown_task = cls.pop_context_managed_teardown_task()
        log.debug("set_setup_teardown_relationships(cls=%s): teardown_task → %s", cls, teardown_task)
        log.debug("set_setup_teardown_relationships(): teardown_task → %s", teardown_task)
        if isinstance(setup_task, list):
            log.error("Exception in set_setup_teardown_relationships()", exc_info=True)
            setup_task = tuple(setup_task)
        if isinstance(teardown_task, list):
            teardown_task = tuple(teardown_task)
        cls.pop_teardown_downstream_of_setup()
        cls.pop_setup_upstream_of_teardown()
        cls.context_map.pop(setup_task, None)
        cls.context_map.pop(teardown_task, None)
        log.debug("<<< Exiting set_setup_teardown_relationships()")

    @classmethod
    def error(cls, message: str):
        log.debug(">>> Entering error(message=%s)", message)
        cls.active = False
        log.debug("error(cls=%s,message=%s): cls.active → %s", cls, message, cls.active)
        cls.context_map.clear()
        cls._context_managed_setup_task = []
        log.debug("error(cls=%s,message=%s): cls._context_managed_setup_task → %s", cls, message, cls._context_managed_setup_task)
        cls._context_managed_teardown_task = []
        log.debug("error(cls=%s,message=%s): cls._context_managed_teardown_task → %s", cls, message, cls._context_managed_teardown_task)
        cls._previous_context_managed_setup_task = []
        log.debug("error(cls=%s,message=%s): cls._previous_context_managed_setup_task → %s", cls, message, cls._previous_context_managed_setup_task)
        cls._previous_context_managed_teardown_task = []
        log.debug("error(cls=%s,message=%s): cls._previous_context_managed_teardown_task → %s", cls, message, cls._previous_context_managed_teardown_task)
        log.debug("<<< Exiting error(message=%s)", message)
        raise ValueError(message)


class SetupTeardownContext(BaseSetupTeardownContext):
    """Context manager for setup and teardown tasks."""

    @staticmethod
    def add_task(task: AbstractOperator | PlainXComArg):
        """Add task to context manager."""
        log.debug(">>> Entering add_task(task=%s)", task)
        from airflow.sdk.definitions.xcom_arg import PlainXComArg

        if not SetupTeardownContext.active:
            raise AirflowException("Cannot add task to context outside the context manager.")
        if isinstance(task, PlainXComArg):
            task = task.operator
        log.debug("<<< Exiting add_task(task=%s)", task)
        SetupTeardownContext.update_context_map(task)
