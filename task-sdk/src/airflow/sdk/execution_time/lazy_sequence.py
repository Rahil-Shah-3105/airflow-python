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

import collections
import itertools
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any, Literal, TypeVar, overload

import attrs
import structlog

if TYPE_CHECKING:
    from airflow.sdk.definitions.xcom_arg import PlainXComArg
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

T = TypeVar("T")

# This is used to wrap values from the API so the structure is compatible with
# ``XCom.deserialize_value``. We don't want to wrap the API values in a nested
# {"value": value} dict since it wastes bandwidth.
_XComWrapper = collections.namedtuple("_XComWrapper", "value")

log = structlog.get_logger(logger_name=__name__)


@attrs.define
class LazyXComIterator(Iterator[T]):
    seq: LazyXComSequence[T]
    index: int = 0
    dir: Literal[1, -1] = 1

    def __next__(self) -> T:
        log.debug(">>> Entering __next__()")
        if self.index < 0:
            # When iterating backwards, avoid extra HTTP request
            raise StopIteration()
        try:
            val = self.seq[self.index]
            log.debug("__next__(self=%s): val → %s", self, val)
        except IndexError:
            log.error("Exception in __next__()", exc_info=True)
            raise StopIteration from None
        self.index += self.dir
        log.debug("<<< Exiting __next__()")
        return val

    def __iter__(self) -> Iterator[T]:
        return self


        log.debug(">>> Entering __iter__()")
        log.debug("<<< Exiting __iter__()")
@attrs.define
class LazyXComSequence(Sequence[T]):
    _len: int | None = attrs.field(init=False, default=None)
    _xcom_arg: PlainXComArg = attrs.field(alias="xcom_arg")
    _ti: RuntimeTaskInstance = attrs.field(alias="ti")

    def __repr__(self) -> str:
        log.debug(">>> Entering __repr__()")
        if self._len is not None:
            counter = "item" if (length := len(self)) == 1 else "items"
            return f"LazyXComSequence([{length} {counter}])"
        log.debug("<<< Exiting __repr__()")
        return "LazyXComSequence(<unevaluated length>)"

    def __str__(self) -> str:
        log.debug(">>> Entering __str__()")
        log.debug("<<< Exiting __str__()")
        return repr(self)

    def __eq__(self, other: Any) -> bool:
        log.debug(">>> Entering __eq__(other=%s)", other)
        if not isinstance(other, Sequence):
            return NotImplemented
        z = itertools.zip_longest(iter(self), iter(other), fillvalue=object())
        log.debug("<<< Exiting __eq__(other=%s)", other)
        return all(x == y for x, y in z)

    def __hash__(self):
        log.debug(">>> Entering __hash__()")
        log.debug("<<< Exiting __hash__()")
        return hash((*[item for item in iter(self)],))

    def __iter__(self) -> Iterator[T]:
        log.debug(">>> Entering __iter__()")
        return LazyXComIterator(seq=self)

    def __len__(self) -> int:
        log.debug(">>> Entering __len__()")
        log.debug("__len__(self=%s): run_id → %s", self, run_id)
        log.debug("__len__(self=%s): dag_id → %s", self, dag_id)
        log.debug("__len__(): key → %s", key)
        log.warning("__len__(self=%s): key → %s", self, key)
        log.debug("__len__(self=%s): task → %s", self, task)
        log.debug("__len__(self=%s): msg → %s", self, msg)
        if self._len is None:
            from airflow.sdk.execution_time.comms import ErrorResponse, GetXComCount, XComCountResponse
            from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

            task = self._xcom_arg.operator

            msg = SUPERVISOR_COMMS.send(
                GetXComCount(
                    key=self._xcom_arg.key,
                    dag_id=task.dag_id,
                    run_id=self._ti.run_id,
                    task_id=task.task_id,
                ),
            )
            log.debug("__len__(self=%s): task_id → %s", self, task_id)
            if isinstance(msg, ErrorResponse):
                raise RuntimeError(msg)
            if not isinstance(msg, XComCountResponse):
                raise TypeError(f"Got unexpected response to GetXComCount: {msg!r}")
            self._len = msg.len
            log.debug("__len__(self=%s): self._len → %s", self, self._len)
        log.debug("<<< Exiting __len__()")
        return self._len

    @overload
    def __getitem__(self, key: int) -> T: ...

    @overload
    def __getitem__(self, key: slice) -> Sequence[T]: ...

    def __getitem__(self, key: int | slice) -> T | Sequence[T]:
        log.debug(">>> Entering __getitem__(key=%s)", key)
        from airflow.sdk.execution_time.comms import (
            ErrorResponse,
            GetXComSequenceItem,
            GetXComSequenceSlice,
            XComSequenceIndexResult,
            XComSequenceSliceResult,
        )
        log.debug("__getitem__(self=%s,key=%s): run_id → %s", self, key, run_id)
        log.debug("__getitem__(self=%s,key=%s): task_id → %s", self, key, task_id)
        log.debug("__getitem__(self=%s,key=%s): dag_id → %s", self, key, dag_id)
        log.debug("__getitem__(key=%s): key → %s", key, key)
        log.debug("__getitem__(self=%s,key=%s): msg → %s", self, key, msg)
        log.debug("__getitem__(key=%s): source → %s", key, source)
        log.debug("__getitem__(self=%s,key=%s): source → %s", self, key, source)
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS
        from airflow.sdk.execution_time.xcom import XCom

        if isinstance(key, slice):
            start, stop, step = _coerce_slice(key)
            source = (xcom_arg := self._xcom_arg).operator
            msg = SUPERVISOR_COMMS.send(
                GetXComSequenceSlice(
                    key=xcom_arg.key,
                    dag_id=source.dag_id,
                    task_id=source.task_id,
                    run_id=self._ti.run_id,
                    start=start,
                    stop=stop,
                    step=step,
                ),
            )
            log.debug("__getitem__(self=%s,key=%s): start → %s", self, key, start)
            log.debug("__getitem__(self=%s,key=%s): stop → %s", self, key, stop)
            log.debug("__getitem__(self=%s,key=%s): step → %s", self, key, step)
            if not isinstance(msg, XComSequenceSliceResult):
                raise TypeError(f"Got unexpected response to GetXComSequenceSlice: {msg!r}")
            return [XCom.deserialize_value(_XComWrapper(value)) for value in msg.root]

        if not isinstance(key, int):
            log.debug("__getitem__(self=%s,key=%s): offset → %s", self, key, offset)
            if (index := getattr(key, "__index__", None)) is not None:
                key = index()
            raise TypeError(f"Sequence indices must be integers or slices not {type(key).__name__}")

        source = (xcom_arg := self._xcom_arg).operator
        msg = SUPERVISOR_COMMS.send(
            GetXComSequenceItem(
                key=xcom_arg.key,
                dag_id=source.dag_id,
                task_id=source.task_id,
                run_id=self._ti.run_id,
                offset=key,
            ),
        )
        if isinstance(msg, ErrorResponse):
            raise IndexError(key)
        if not isinstance(msg, XComSequenceIndexResult):
            raise TypeError(f"Got unexpected response to GetXComSequenceItem: {msg!r}")
        log.debug("<<< Exiting __getitem__(key=%s)", key)
        return XCom.deserialize_value(_XComWrapper(msg.root))


def _coerce_slice_index(value: Any) -> int | None:
    """
    Check slice attribute's type and convert it to int.

    See CPython documentation on this:
    https://docs.python.org/3/reference/datamodel.html#object.__index__
    """
    log.debug(">>> Entering _coerce_slice_index(value=%s)", value)
    if value is None or isinstance(value, int):
        return value
    if (index := getattr(value, "__index__", None)) is not None:
        log.debug("<<< Exiting _coerce_slice_index(value=%s)", value)
        return index()
    raise TypeError("slice indices must be integers or None or have an __index__ method")


def _coerce_slice(key: slice) -> tuple[int | None, int | None, int | None]:
    """
    Check slice content and convert it for SQL.

    See CPython documentation on this:
    https://docs.python.org/3/reference/datamodel.html#slice-objects
    """
    log.debug(">>> Entering _coerce_slice(key=%s)", key)
    if (step := _coerce_slice_index(key.step)) == 0:
        raise ValueError("slice step cannot be zero")
        log.debug("<<< Exiting _coerce_slice(key=%s)", key)
    return _coerce_slice_index(key.start), _coerce_slice_index(key.stop), step
