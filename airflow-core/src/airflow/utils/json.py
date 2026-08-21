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

import json
from typing import Any
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class XComEncoder(json.JSONEncoder):
    """This encoder serializes any object that has attr, dataclass or a custom serializer."""

    def default(self, o: object) -> Any:
        autoapi_log.debug(">>> Entering default(o=%s)", o)
        try:
            from airflow.sdk.serde import serialize
        except ImportError as e:
            autoapi_log.error("Exception in default(o=%s): %s", o, str(e), exc_info=True)
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomEncoder."
            ) from e
        try:
            return serialize(o)
        except TypeError:
            autoapi_log.debug("<<< Exiting default(o=%s)", o)
            return super().default(o)

    def encode(self, o: Any) -> str:
        autoapi_log.debug(">>> Entering encode(o=%s)", o)
        try:
            from airflow.sdk.serde import CLASSNAME, SCHEMA_ID
        except ImportError as e:
            autoapi_log.error("Exception in encode(o=%s): %s", o, str(e), exc_info=True)
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomEncoder."
            ) from e
        # checked here and in serialize
        if isinstance(o, dict) and (CLASSNAME in o or SCHEMA_ID in o):
            raise AttributeError(f"reserved key {CLASSNAME} found in dict to serialize")

        # tuples are not preserved by std python serializer
        if isinstance(o, tuple):
            o = self.default(o)
            autoapi_log.debug("encode(o=%s): o → %s", o, o)

        autoapi_log.debug("<<< Exiting encode(o=%s)", o)
        return super().encode(o)


class XComDecoder(json.JSONDecoder):
    """Deserialize dicts to objects if they contain the `__classname__` key, otherwise return the dict."""

    def __init__(self, *args, **kwargs) -> None:
        autoapi_log.debug(">>> Entering __init__()")
        try:
            import airflow.sdk.serde  # noqa: F401
        except (ImportError, AttributeError, ModuleNotFoundError) as e:
            autoapi_log.error("Exception in __init__(): %s", str(e), exc_info=True)
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        if not kwargs.get("object_hook"):
            kwargs["object_hook"] = self.object_hook

        super().__init__(*args, **kwargs)
        autoapi_log.debug("<<< Exiting __init__()")

    def object_hook(self, dct: dict) -> object:
        autoapi_log.debug(">>> Entering object_hook(dct=%s)", dct)
        try:
            from airflow.sdk.serde import deserialize
        except ImportError as e:
            autoapi_log.error("Exception in object_hook(dct=%s): %s", dct, str(e), exc_info=True)
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        autoapi_log.debug("<<< Exiting object_hook(dct=%s)", dct)
        return deserialize(dct)

    @staticmethod
    def orm_object_hook(dct: dict) -> object:
        """Create a readable representation of a serialized object."""
        autoapi_log.debug(">>> Entering orm_object_hook(dct=%s)", dct)
        try:
            from airflow.sdk.serde import deserialize
        except ImportError as e:
            autoapi_log.error("Exception in orm_object_hook(dct=%s): %s", dct, str(e), exc_info=True)
            raise ImportError(
                "apache-airflow-task-sdk is required for XCom serialization. "
                "Install the package to use XcomDecoder."
            ) from e
        autoapi_log.debug("<<< Exiting orm_object_hook(dct=%s)", dct)
        return deserialize(dct, False)
