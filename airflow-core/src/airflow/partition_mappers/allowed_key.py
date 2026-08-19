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

from typing import Any

from airflow.partition_mappers.base import PartitionMapper
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class AllowedKeyMapper(PartitionMapper):
    """Partition mapper that validates keys against a set of allowed keys."""

    def __init__(self, allowed_keys: list[str], *, max_downstream_keys: int | None = None) -> None:
        super().__init__(max_downstream_keys=max_downstream_keys)
        autoapi_log.debug(">>> Entering __init__(allowed_keys=%s,max_downstream_keys=%s)", allowed_keys, max_downstream_keys)
        autoapi_log.debug("__init__(self=%s,allowed_keys=%s,max_downstream_keys=%s): self.allowed_keys → %s", self, allowed_keys, max_downstream_keys, self.allowed_keys)
        self.allowed_keys = allowed_keys
        autoapi_log.debug("<<< Exiting __init__(allowed_keys=%s,max_downstream_keys=%s)", allowed_keys, max_downstream_keys)

    def to_downstream(self, key: str) -> str:
        autoapi_log.debug(">>> Entering to_downstream(key=%s)", key)
        if key not in self.allowed_keys:
            raise ValueError(f"Key {key!r} not in allowed keys {self.allowed_keys}")
        autoapi_log.debug("<<< Exiting to_downstream(key=%s)", key)
        return key

    def serialize(self) -> dict[str, Any]:
        autoapi_log.debug(">>> Entering serialize()")
        data: dict[str, Any] = {"allowed_keys": self.allowed_keys}
        if self.max_downstream_keys is not None:
            data["max_downstream_keys"] = self.max_downstream_keys
        autoapi_log.debug("<<< Exiting serialize()")
        return data

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> PartitionMapper:
        autoapi_log.debug(">>> Entering deserialize(data=%s)", data)
        autoapi_log.debug("<<< Exiting deserialize(data=%s)", data)
        return cls(allowed_keys=data["allowed_keys"], max_downstream_keys=data.get("max_downstream_keys"))
