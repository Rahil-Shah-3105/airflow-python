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

from abc import abstractmethod
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing import TypeAlias

    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.edges import EdgeModifier
    from airflow.sdk.definitions.mappedoperator import MappedOperator
    log = structlog.get_logger(logger_name=__name__)

    Operator: TypeAlias = BaseOperator | MappedOperator


class DependencyMixin:
    """Mixing implementing common dependency setting methods like >> and <<."""

    @property
    def roots(self) -> Iterable[DependencyMixin]:
        """
        List of root nodes -- ones with no upstream dependencies.

        a.k.a. the "start" of this sub-graph
        """
        log.debug(">>> Entering roots()")
        log.debug("<<< Exiting roots()")
        raise NotImplementedError()

    @property
    def leaves(self) -> Iterable[DependencyMixin]:
        """
        List of leaf nodes -- ones with only upstream dependencies.

        a.k.a. the "end" of this sub-graph
        """
        log.debug(">>> Entering leaves()")
        log.debug("<<< Exiting leaves()")
        raise NotImplementedError()

    @abstractmethod
    def set_upstream(
        self, other: DependencyMixin | Sequence[DependencyMixin], edge_modifier: EdgeModifier | None = None
    ):
        """Set a task or a task list to be directly upstream from the current task."""
        raise NotImplementedError()

    @abstractmethod
    def set_downstream(
        self, other: DependencyMixin | Sequence[DependencyMixin], edge_modifier: EdgeModifier | None = None
    ):
        """Set a task or a task list to be directly downstream from the current task."""
        raise NotImplementedError()

    def as_setup(self) -> DependencyMixin:
        """Mark a task as setup task."""
        log.debug(">>> Entering as_setup()")
        log.debug("<<< Exiting as_setup()")
        raise NotImplementedError()

    def as_teardown(
        self,
        *,
        setups: BaseOperator | Iterable[BaseOperator] | None = None,
        on_failure_fail_dagrun: bool | None = None,
    ) -> DependencyMixin:
        """Mark a task as teardown and set its setups as direct relatives."""
        raise NotImplementedError()

    def update_relative(
        self, other: DependencyMixin, upstream: bool = True, edge_modifier: EdgeModifier | None = None
    ) -> None:
        """
        Update relationship information about another TaskMixin. Default is no-op.

        Override if necessary.
        """

    def __lshift__(self, other: DependencyMixin | Sequence[DependencyMixin]):
        """Implement Task << Task."""
        log.debug(">>> Entering __lshift__(other=%s)", other)
        self.set_upstream(other)
        log.debug("<<< Exiting __lshift__(other=%s)", other)
        return other

    def __rshift__(self, other: DependencyMixin | Sequence[DependencyMixin]):
        """Implement Task >> Task."""
        log.debug(">>> Entering __rshift__(other=%s)", other)
        self.set_downstream(other)
        log.debug("<<< Exiting __rshift__(other=%s)", other)
        return other

    def __rrshift__(self, other: DependencyMixin | Sequence[DependencyMixin]):
        """Implement Task >> [Task] because list don't have __rshift__ operators."""
        log.debug(">>> Entering __rrshift__(other=%s)", other)
        self.__lshift__(other)
        log.debug("<<< Exiting __rrshift__(other=%s)", other)
        return self

    def __rlshift__(self, other: DependencyMixin | Sequence[DependencyMixin]):
        """Implement Task << [Task] because list don't have __lshift__ operators."""
        log.debug(">>> Entering __rlshift__(other=%s)", other)
        self.__rshift__(other)
        log.debug("<<< Exiting __rlshift__(other=%s)", other)
        return self

    @classmethod
    def _iter_references(cls, obj: Any) -> Iterable[tuple[DependencyMixin, str]]:
        log.debug(">>> Entering _iter_references(obj=%s)", obj)
        from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator

        if isinstance(obj, AbstractOperator):
            yield obj, "operator"
        elif isinstance(obj, ResolveMixin):
            yield from obj.iter_references()
        elif isinstance(obj, Sequence):
            for o in obj:
                yield from cls._iter_references(o)
                log.debug("<<< Exiting _iter_references(obj=%s)", obj)


class ResolveMixin:
    """A runtime-resolved value."""

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        """
        Find underlying XCom references this contains.

        This is used by the Dag parser to recursively find task dependencies.

        :meta private:
        """
        log.debug(">>> Entering iter_references()")
        log.debug("<<< Exiting iter_references()")
        raise NotImplementedError

    def resolve(self, context: Context) -> Any:
        """
        Resolve this value for runtime.

        :meta private:
        """
        log.debug(">>> Entering resolve(context=%s)", context)
        log.debug("<<< Exiting resolve(context=%s)", context)
        raise NotImplementedError
