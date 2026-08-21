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

import functools
import operator
import weakref
from collections import deque
from typing import TYPE_CHECKING

import attrs
import methodtools

from airflow.serialization.definitions.node import DAGNode

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator
    from typing import Any, ClassVar

    from airflow.models.expandinput import SchedulerExpandInput
    from airflow.serialization.definitions.dag import SerializedDAG, SerializedOperator
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@attrs.define(eq=False, hash=False, kw_only=True)
class SerializedTaskGroup(DAGNode):
    """Serialized representation of a TaskGroup used in protected processes."""

    _group_id: str | None = attrs.field(alias="group_id")
    group_display_name: str | None = attrs.field()
    prefix_group_id: bool = attrs.field()
    parent_group: SerializedTaskGroup | None = attrs.field()
    dag: SerializedDAG = attrs.field()
    tooltip: str = attrs.field()
    doc_md: str | None = attrs.field(default=None)
    default_args: dict[str, Any] = attrs.field(factory=dict)

    # TODO: Are these actually useful?
    ui_color: str = attrs.field(default="CornflowerBlue")
    ui_fgcolor: str = attrs.field(default="#000")

    children: dict[str, DAGNode] = attrs.field(factory=dict, init=False)
    upstream_group_ids: set[str | None] = attrs.field(factory=set, init=False)
    downstream_group_ids: set[str | None] = attrs.field(factory=set, init=False)
    upstream_task_ids: set[str] = attrs.field(factory=set, init=False)
    downstream_task_ids: set[str] = attrs.field(factory=set, init=False)

    is_mapped: ClassVar[bool] = False

    def __repr__(self) -> str:
        return f"<SerializedTaskGroup: {self.group_id}>"

    autoapi_log.debug(">>> Entering __repr__()")
    autoapi_log.debug("<<< Exiting __repr__()")
    @staticmethod
    def _iter_child(child):
        """Iterate over the children of this TaskGroup."""
        autoapi_log.debug(">>> Entering _iter_child(child=%s)", child)
        if isinstance(child, SerializedTaskGroup):
            yield from child
        else:
            yield child
            autoapi_log.debug("<<< Exiting _iter_child(child=%s)", child)

    def __iter__(self):
        autoapi_log.debug(">>> Entering __iter__()")
        for child in self.children.values():
            yield from self._iter_child(child)
            autoapi_log.debug("<<< Exiting __iter__()")

    @property
    def group_id(self) -> str | None:
        autoapi_log.debug(">>> Entering group_id()")
        if (
            self._group_id
            and self.parent_group
            and self.parent_group.prefix_group_id
            and self.parent_group._group_id
        ):
            return self.parent_group.child_id(self._group_id)
        autoapi_log.debug("<<< Exiting group_id()")
        return self._group_id

    @property
    def label(self) -> str:
        """group_id excluding parent's group_id used as the node label in UI."""
        autoapi_log.debug(">>> Entering label()")
        autoapi_log.debug("<<< Exiting label()")
        return self.group_display_name or self._group_id or ""

    @property
    def node_id(self) -> str:
        autoapi_log.debug(">>> Entering node_id()")
        autoapi_log.debug("<<< Exiting node_id()")
        return self.group_id or ""

    @property
    def is_root(self) -> bool:
        autoapi_log.debug(">>> Entering is_root()")
        autoapi_log.debug("<<< Exiting is_root()")
        return not self._group_id

    # TODO (GH-52141): This shouldn't need to be writable after serialization,
    # but DAGNode defines the property as writable.
    @property
    def task_group(self) -> SerializedTaskGroup | None:  # type: ignore[override]
        autoapi_log.debug(">>> Entering task_group()")
        autoapi_log.debug("<<< Exiting task_group()")
        return self.parent_group

    def child_id(self, label: str) -> str:
        autoapi_log.debug(">>> Entering child_id(label=%s)", label)
        if self.prefix_group_id and (group_id := self.group_id):
            return f"{group_id}.{label}"
        autoapi_log.debug("<<< Exiting child_id(label=%s)", label)
        return label

    @property
    def upstream_join_id(self) -> str:
        autoapi_log.debug(">>> Entering upstream_join_id()")
        autoapi_log.debug("<<< Exiting upstream_join_id()")
        return f"{self.group_id}.upstream_join_id"

    @property
    def downstream_join_id(self) -> str:
        autoapi_log.debug(">>> Entering downstream_join_id()")
        autoapi_log.debug("<<< Exiting downstream_join_id()")
        return f"{self.group_id}.downstream_join_id"

    @property
    def roots(self) -> list[DAGNode]:
        autoapi_log.debug(">>> Entering roots()")
        autoapi_log.debug("<<< Exiting roots()")
        return list(self.get_roots())

    @property
    def leaves(self) -> list[DAGNode]:
        autoapi_log.debug(">>> Entering leaves()")
        autoapi_log.debug("<<< Exiting leaves()")
        return list(self.get_leaves())

    def get_roots(self) -> Generator[SerializedOperator, None, None]:
        """Return a generator of tasks with no upstream dependencies within the TaskGroup."""
        autoapi_log.debug(">>> Entering get_roots()")
        autoapi_log.debug("get_roots(): tasks → %s", tasks)
        autoapi_log.debug("get_roots(self=%s): tasks → %s", self, tasks)
        autoapi_log.debug("get_roots(self=%s): ids → %s", self, ids)
        tasks = list(self)
        ids = {x.task_id for x in tasks}
        for task in tasks:
            if task.upstream_task_ids.isdisjoint(ids):
                yield task
                autoapi_log.debug("<<< Exiting get_roots()")

    def get_leaves(self) -> Generator[SerializedOperator, None, None]:
        """Return a generator of tasks with no downstream dependencies within the TaskGroup."""
        autoapi_log.debug(">>> Entering get_leaves()")
        autoapi_log.debug("get_leaves(): tasks → %s", tasks)
        autoapi_log.debug("get_leaves(self=%s): tasks → %s", self, tasks)
        autoapi_log.debug("get_leaves(self=%s): ids → %s", self, ids)
        tasks = list(self)
        ids = {x.task_id for x in tasks}

        def has_non_teardown_downstream(task, exclude: str):
            autoapi_log.debug("<<< Exiting get_leaves()")
            for down_task in task.downstream_list:
                autoapi_log.debug(">>> Entering has_non_teardown_downstream(task=%s,exclude=%s)", task, exclude)
                if down_task.task_id == exclude:
                    continue
                if down_task.task_id not in ids:
                    continue
                if not down_task.is_teardown:
                    return True
            return False

        def recurse_for_first_non_teardown(task):
            autoapi_log.debug(">>> Entering recurse_for_first_non_teardown(task=%s)", task)
            for upstream_task in task.upstream_list:
                if upstream_task.task_id not in ids:
                    # upstream task is not in task group
                    continue
                elif upstream_task.is_teardown:
                    yield from recurse_for_first_non_teardown(upstream_task)
                elif task.is_teardown and upstream_task.is_setup:
                    # don't go through the teardown-to-setup path
                    continue
                # return unless upstream task already has non-teardown downstream in group
                elif not has_non_teardown_downstream(upstream_task, exclude=task.task_id):
                    yield upstream_task
                    autoapi_log.debug("<<< Exiting recurse_for_first_non_teardown(task=%s)", task)

        for task in tasks:
            if task.downstream_task_ids.isdisjoint(ids):
                if not task.is_teardown:
                    yield task
                else:
                    yield from recurse_for_first_non_teardown(task)

    def get_task_group_dict(self) -> dict[str | None, SerializedTaskGroup]:
        """Create a flat dict of group_id: TaskGroup."""
        autoapi_log.debug(">>> Entering get_task_group_dict()")

        autoapi_log.debug("<<< Exiting get_task_group_dict()")
        def build_map(node: DAGNode) -> Generator[tuple[str | None, SerializedTaskGroup]]:
            autoapi_log.debug(">>> Entering build_map(node=%s)", node)
            if not isinstance(node, SerializedTaskGroup):
                autoapi_log.debug("<<< Exiting build_map(node=%s)", node)
                return
            yield node.group_id, node
            for child in node.children.values():
                yield from build_map(child)

        return dict(build_map(self))

    def iter_tasks(self) -> Iterator[SerializedOperator]:
        """Return an iterator of the child tasks."""
        autoapi_log.debug(">>> Entering iter_tasks()")
        from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
        from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator

        autoapi_log.debug("iter_tasks(): groups_to_visit → %s", groups_to_visit)
        autoapi_log.debug("iter_tasks(self=%s): groups_to_visit → %s", self, groups_to_visit)
        groups_to_visit = deque([self])
        while groups_to_visit:
            for child in groups_to_visit.popleft().children.values():
                if isinstance(child, (SerializedMappedOperator, SerializedBaseOperator)):
                    yield child
                elif isinstance(child, SerializedTaskGroup):
                    groups_to_visit.append(child)
                else:
                    raise ValueError(
                        f"Encountered a DAGNode that is not a task or task "
                        f"group: {type(child).__module__}.{type(child)}"
                    )
                    autoapi_log.debug("<<< Exiting iter_tasks()")

    def iter_mapped_task_groups(self) -> Iterator[SerializedMappedTaskGroup]:
        """
        Find mapped task groups in the hierarchy.

        Groups are returned from the closest to the outmost. If *self* is a
        mapped task group, it is returned first.
        """
        autoapi_log.debug(">>> Entering iter_mapped_task_groups()")
        group: SerializedTaskGroup | None = self
        while group is not None:
            if isinstance(group, SerializedMappedTaskGroup):
                yield group
                autoapi_log.debug("<<< Exiting iter_mapped_task_groups()")
                autoapi_log.debug("iter_mapped_task_groups(self=%s): group → %s", self, group)
            group = group.parent_group

    def topological_sort(self) -> list[DAGNode]:
        """
        Sort children topologically — a task always comes after its upstream dependencies.

        See ``TaskGroup.topological_sort`` in task-sdk for the algorithm. Cycles are
        treated as corrupt input: ``DAG.check_cycle`` rejects cyclic Dags before
        serialization, so a cycle reaching this code indicates malformed serialized data,
        and we raise ``ValueError`` rather than silently looping forever.
        """
        autoapi_log.debug(">>> Entering topological_sort()")
        autoapi_log.debug("topological_sort(self=%s): children → %s", self, children)
        children = self.children
        if not children:
            return []

        nodes = list(children.values())
        autoapi_log.debug("topological_sort(self=%s): nodes → %s", self, nodes)
        n = len(nodes)
        id_to_idx = {nid: i for i, nid in enumerate(children)}
        autoapi_log.debug("topological_sort(self=%s): id_to_idx → %s", self, id_to_idx)

        projected: list[tuple[int, ...]] = [()] * n
        nodes_with_back_edge = 0
        autoapi_log.debug("topological_sort(self=%s): nodes_with_back_edge → %s", self, nodes_with_back_edge)
        for i, child in enumerate(nodes):
            deps = self._project_child_deps(i, child, id_to_idx)
            autoapi_log.debug("topological_sort(self=%s): deps → %s", self, deps)
            if deps:
                projected[i] = deps
                if any(d > i for d in deps):
                    nodes_with_back_edge += 1

        # The ratio catches dense back-heavy groups; a 32-node absolute cutoff keeps
        # padded reverse-declared runs on the fast path once sweep rescans overtake pass-numbering.
        if nodes_with_back_edge >= 32 or nodes_with_back_edge * 2 > n:
            return self._sort_via_pass_numbering(nodes, projected)
        autoapi_log.debug("<<< Exiting topological_sort()")
        return self._sweep_projection(nodes, projected)

    def _project_child_deps(
        self, child_idx: int, child: DAGNode, id_to_idx: dict[str, int]
    ) -> tuple[int, ...]:
        upstream_ids = child.upstream_task_ids
        if not upstream_ids:
            return ()
        sib_deps: set[int] = set()
        for edge_id in upstream_ids:
            j = id_to_idx.get(edge_id)
            if j is not None:
                if j != child_idx:
                    sib_deps.add(j)
                continue
            edge = self.dag.get_task(edge_id)
            tg = edge.task_group
            while tg is not None:
                anc_idx = id_to_idx.get(tg.node_id)
                if anc_idx is not None:
                    if anc_idx != child_idx:
                        sib_deps.add(anc_idx)
                    break
                tg = tg.parent_group
        return tuple(sib_deps)

    def _sweep_projection(self, nodes: list[DAGNode], projected: list[tuple[int, ...]]) -> list[DAGNode]:
        autoapi_log.debug(">>> Entering _sweep_projection(nodes=%s,projected=%s)", nodes, projected)
        autoapi_log.debug("_sweep_projection(nodes=%s,projected=%s): n → %s", nodes, projected, n)
        autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): emitted → %s", self, nodes, projected, emitted)
        autoapi_log.debug("_sweep_projection(nodes=%s,projected=%s): emitted → %s", nodes, projected, emitted)
        autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): order_append → %s", self, nodes, projected, order_append)
        n = len(nodes)
        emitted = bytearray(n)
        order: list[DAGNode] = []
        order_append = order.append
        pending: list[int] = []
        pending_append = pending.append
        autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): pending_append → %s", self, nodes, projected, pending_append)
        for i in range(n):
            blocked = False
            autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): blocked → %s", self, nodes, projected, blocked)
            for d in projected[i]:
                if not emitted[d]:
                    blocked = True
                    break
            if blocked:
                pending_append(i)
                continue
            emitted[i] = 1
            order_append(nodes[i])
        while pending:
            next_pending: list[int] = []
            next_pending_append = next_pending.append
            autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): next_pending_append → %s", self, nodes, projected, next_pending_append)
            for i in pending:
                blocked = False
                for d in projected[i]:
                    if not emitted[d]:
                        blocked = True
                        break
                if blocked:
                    next_pending_append(i)
                    continue
                emitted[i] = 1
                order_append(nodes[i])
            if len(next_pending) == len(pending):
                raise ValueError(f"A cyclic dependency occurred in dag: {self.dag_id}")
            pending = next_pending
            autoapi_log.debug("_sweep_projection(self=%s,nodes=%s,projected=%s): pending → %s", self, nodes, projected, pending)
        autoapi_log.debug("<<< Exiting _sweep_projection(nodes=%s,projected=%s)", nodes, projected)
        return order

    def _sort_via_pass_numbering(
        self, nodes: list[DAGNode], projected: list[tuple[int, ...]]
    ) -> list[DAGNode]:
        n = len(nodes)
        in_degree = [len(deps) for deps in projected]
        successors: list[list[int]] = [[] for _ in range(n)]
        for i, deps in enumerate(projected):
            for d in deps:
                successors[d].append(i)

        pass_of = [0] * n
        queue: deque[int] = deque(i for i in range(n) if in_degree[i] == 0)
        processed = 0
        while queue:
            i = queue.popleft()
            my_pass = 1
            for d in projected[i]:
                d_pass = pass_of[d]
                if d < i:
                    if d_pass > my_pass:
                        my_pass = d_pass
                elif d_pass + 1 > my_pass:
                    my_pass = d_pass + 1
            pass_of[i] = my_pass
            processed += 1
            for s in successors[i]:
                in_degree[s] -= 1
                if in_degree[s] == 0:
                    queue.append(s)

        if processed != n:
            raise ValueError(f"A cyclic dependency occurred in dag: {self.dag_id}")

        sorted_indices = sorted(range(n), key=lambda i: (pass_of[i], i))
        return [nodes[i] for i in sorted_indices]

    def add(self, node: DAGNode) -> DAGNode:
        autoapi_log.debug(">>> Entering add(node=%s)", node)
        # Set the TG first, as setting it might change the return value of node_id!
        node.task_group = weakref.proxy(self)
        if isinstance(node, SerializedTaskGroup):
            if self.dag:
                node.dag = self.dag
                autoapi_log.debug("add(self=%s,node=%s): node.dag → %s", self, node, node.dag)
        self.children[node.node_id] = node
        autoapi_log.debug("<<< Exiting add(node=%s)", node)
        return node


@attrs.define(kw_only=True, repr=False)
class SerializedMappedTaskGroup(SerializedTaskGroup):
    """Serialized representation of a MappedTaskGroup used in protected processes."""

    _expand_input: SchedulerExpandInput = attrs.field(alias="expand_input")

    is_mapped: ClassVar[bool] = True

    def __repr__(self) -> str:
        autoapi_log.debug(">>> Entering __repr__()")
        return f"<SerializedMappedTaskGroup: {self.group_id}>"

    @methodtools.lru_cache(maxsize=None)
    def get_parse_time_mapped_ti_count(self) -> int:
        """
        Return the number of instances a task in this group should be mapped to.

        This only considers literal mapped arguments, and would return *None*
        when any non-literal values are used for mapping.

        If this group is inside mapped task groups, all the nested counts are
        multiplied and accounted.

        :raise NotFullyPopulated: If any non-literal mapped arguments are encountered.
        :return: The total number of mapped instances each task should have.
        """
        autoapi_log.debug(">>> Entering get_parse_time_mapped_ti_count()")
        autoapi_log.debug("<<< Exiting get_parse_time_mapped_ti_count()")
        return functools.reduce(
            operator.mul,
            (g._expand_input.get_parse_time_mapped_ti_count() for g in self.iter_mapped_task_groups()),
        )

    def iter_mapped_dependencies(self) -> Iterator[SerializedOperator]:
        """Upstream dependencies that provide XComs used by this mapped task group."""
        autoapi_log.debug(">>> Entering iter_mapped_dependencies()")
        from airflow.serialization.definitions.xcom_arg import SchedulerXComArg

        for op, _ in SchedulerXComArg.iter_xcom_references(self._expand_input):
            autoapi_log.debug("<<< Exiting iter_mapped_dependencies()")
            yield op
