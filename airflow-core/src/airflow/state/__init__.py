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

import threading

from airflow._shared.state import (
    AssetScope as AssetScope,
    BaseStoreBackend as BaseStoreBackend,
    StoreScope as StoreScope,
    TaskScope as TaskScope,
)
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def resolve_state_backend() -> type[BaseStoreBackend]:
    autoapi_log.debug(">>> Entering resolve_state_backend()")
    from airflow.configuration import conf

    clazz = conf.getimport("state_store", "backend")
    autoapi_log.debug("resolve_state_backend(): clazz → %s", clazz)
    if clazz is None:
        raise ValueError("state_store.backend is not configured or resolved to None.")
    if not issubclass(clazz, BaseStoreBackend):
        raise TypeError(
            f"Your custom state backend `{clazz.__name__}` is not a subclass of `BaseStoreBackend`."
        )
    autoapi_log.debug("<<< Exiting resolve_state_backend()")
    return clazz


_backend_instance: BaseStoreBackend | None = None
_backend_lock = threading.Lock()


def get_state_backend() -> BaseStoreBackend:
    """Return a cached instance of the configured state backend."""
    autoapi_log.debug(">>> Entering get_state_backend()")
    global _backend_instance
    if _backend_instance is None:
        with _backend_lock:
            autoapi_log.error("Exception in get_state_backend()", exc_info=True)
            if _backend_instance is None:
                _backend_instance = resolve_state_backend()()
                autoapi_log.debug("get_state_backend(): _backend_instance → %s", _backend_instance)
    autoapi_log.debug("<<< Exiting get_state_backend()")
    return _backend_instance
