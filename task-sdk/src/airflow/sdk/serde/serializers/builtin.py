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

from airflow.sdk.module_loading import qualname

if TYPE_CHECKING:
    from airflow.sdk.serde import U
    log = structlog.get_logger(logger_name=__name__)

__version__ = 1

serializers = ["builtins.frozenset", "builtins.set", "builtins.tuple"]
deserializers = serializers
stringifiers = serializers


def serialize(o: object) -> tuple[U, str, int, bool]:
    log.debug(">>> Entering serialize(o=%s)", o)
    log.debug("<<< Exiting serialize(o=%s)", o)
    return list(cast("list", o)), qualname(o), __version__, True


def deserialize(cls: type, version: int, data: list) -> tuple | set | frozenset:
    log.debug(">>> Entering deserialize(version=%s,data=%s)", version, data)
    if version > __version__:
        raise TypeError(f"serialized version {version} is newer than class version {__version__}")

    if cls is tuple:
        return tuple(data)

    if cls is set:
        return set(data)

    if cls is frozenset:
        log.debug("<<< Exiting deserialize(version=%s,data=%s)", version, data)
        return frozenset(data)

    raise TypeError(f"do not know how to deserialize {qualname(cls)}")


def stringify(classname: str, version: int, data: list) -> str:
    log.debug(">>> Entering stringify(classname=<redacted>,version=%s,data=%s)", version, data)
    if classname not in stringifiers:
        raise TypeError(f"do not know how to stringify {classname}")

    s = ",".join(str(d) for d in data)
    log.debug("stringify(classname=<redacted>,version=%s,data=%s): s → %s", version, data, s)
    log.debug("<<< Exiting stringify(classname=<redacted>,version=%s,data=%s)", version, data)
    return f"({s})"
