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

import logging
from collections.abc import Sequence
from typing import Any

import attrs

from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.log import mask_secret

log = logging.getLogger(__name__)


@attrs.define
class Variable:
    """
    A generic way to store and retrieve arbitrary content or settings as a simple key/value store.

    :param key: The variable key.
    :param value: The variable value.
    :param description: The variable description.

    """

    key: str
    # keeping as any for supporting deserialize_json
    value: Any | None = None
    description: str | None = None

    @classmethod
    def get(cls, key: str, default: Any = NOTSET, deserialize_json: bool = False):
        log.debug(">>> Entering get(key=%s,default=%s,deserialize_json=%s)", key, default, deserialize_json)
        from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
        from airflow.sdk.execution_time.context import _get_variable

        try:
            return _get_variable(key, deserialize_json=deserialize_json)
        except AirflowRuntimeError as e:
            log.error("Exception in get(key=%s,default=%s,deserialize_json=%s): %s", key, default, deserialize_json, str(e), exc_info=True)
            if e.error.error == ErrorType.VARIABLE_NOT_FOUND and default is not NOTSET:
                mask_secret(default, name=key)
                log.debug("<<< Exiting get(key=%s,default=%s,deserialize_json=%s)", key, default, deserialize_json)
                return default
            raise

    @classmethod
    def set(cls, key: str, value: Any, description: str | None = None, serialize_json: bool = False) -> None:
        log.debug(">>> Entering set(key=%s,value=%s,description=%s,serialize_json=%s)", key, value, description, serialize_json)
        from airflow.sdk.execution_time.context import _set_variable

        _set_variable(key, value, description, serialize_json=serialize_json)
        log.debug("<<< Exiting set(key=%s,value=%s,description=%s,serialize_json=%s)", key, value, description, serialize_json)

    @classmethod
    def keys(cls, prefix: str | None = None) -> Sequence[str]:
        """
        Return Variable keys that start with the given prefix.

        The keys are fetched lazily on first access (iteration, indexing, len, etc.)
        and cached for subsequent access.

        .. note::
            Only keys stored in the metadata database are returned — secrets backends
            are **not** consulted. This asymmetry with :meth:`get` (which does consult
            secrets backends) is a deliberate design decision: most secrets backends
            either do not expose a listing API at all, or do so inefficiently and
            without prefix filtering. See
            https://github.com/apache/airflow/issues/61166 for context.

        :param prefix: Optional key prefix to filter by. If None, all keys are returned.
        """
        log.debug(">>> Entering keys(prefix=%s)", prefix)
        import lazy_object_proxy

        from airflow.sdk.execution_time.context import _get_variable_keys

        log.debug("<<< Exiting keys(prefix=%s)", prefix)
        return lazy_object_proxy.Proxy(lambda: _get_variable_keys(prefix=prefix))

    @classmethod
    def delete(cls, key: str) -> None:
        log.debug(">>> Entering delete(key=%s)", key)
        from airflow.sdk.execution_time.context import _delete_variable

        log.debug("<<< Exiting delete(key=%s)", key)
        _delete_variable(key=key)
