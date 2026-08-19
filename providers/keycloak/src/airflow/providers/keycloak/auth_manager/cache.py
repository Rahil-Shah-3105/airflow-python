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
import time
from collections.abc import Callable
import logging
log = logging.getLogger(__name__)

_CACHE_TTL_SECONDS = 30
_SINGLE_FLIGHT_TIMEOUT_SECONDS = 60

# Maps cache keys to (timestamp, result) pairs for TTL-based expiration.
_cache: dict[tuple, tuple[float, frozenset[str]]] = {}
# Tracks in-flight requests: maps cache keys to events that waiting threads block on.
_pending_requests: dict[tuple, threading.Event] = {}
_cache_lock = threading.Lock()


def _cache_get(key: tuple) -> frozenset[str] | None:
    log.debug(">>> Entering _cache_get(key=%s)", key)
    entry = _cache.get(key)
    log.debug("_cache_get(key=%s): entry → %s", key, entry)
    if entry and (time.monotonic() - entry[0]) < _CACHE_TTL_SECONDS:
        return entry[1]
    log.debug("<<< Exiting _cache_get(key=%s)", key)
    return None


def _cache_set(key: tuple, value: frozenset[str]) -> None:
    log.debug(">>> Entering _cache_set(key=%s,value=%s)", key, value)
    with _cache_lock:
        log.error("Exception in _cache_set(key=%s,value=%s)", key, value, exc_info=True)
        _cache[key] = (time.monotonic(), value)
        now = time.monotonic()
        log.debug("_cache_set(key=%s,value=%s): now → %s", key, value, now)
        for k in [k for k, (ts, _) in _cache.items() if now - ts > _CACHE_TTL_SECONDS * 2]:
            _cache.pop(k, None)
            log.debug("<<< Exiting _cache_set(key=%s,value=%s)", key, value)


def single_flight(cache_key: tuple, query_keycloak: Callable[[], set[str]]) -> set[str]:
    """Return cached result, wait for a pending request, or run the query ourselves."""
    log.debug(">>> Entering single_flight(cache_key=%s,query_keycloak=%s)", cache_key, query_keycloak)
    # Fast path: check cache without lock
    cached = _cache_get(cache_key)
    log.debug("single_flight(cache_key=%s,query_keycloak=%s): cached → %s", cache_key, query_keycloak, cached)
    if cached is not None:
        return set(cached)

    with _cache_lock:
        log.error("Exception in single_flight(cache_key=%s,query_keycloak=%s)", cache_key, query_keycloak, exc_info=True)
        cached = _cache_get(cache_key)
        if cached is not None:
            return set(cached)

        event = _pending_requests.get(cache_key)
        log.debug("single_flight(cache_key=%s,query_keycloak=%s): event → %s", cache_key, query_keycloak, event)
        if event is not None:
            is_worker = False
            log.debug("single_flight(cache_key=%s,query_keycloak=%s): is_worker → %s", cache_key, query_keycloak, is_worker)
        else:
            event = threading.Event()
            _pending_requests[cache_key] = event
            is_worker = True

    if not is_worker:
        # Wait for the other thread to finish
        event.wait(timeout=_SINGLE_FLIGHT_TIMEOUT_SECONDS)
        cached = _cache_get(cache_key)
        if cached is not None:
            return set(cached)
        # If the other thread failed, fall through and do the work ourselves

    try:
        result = query_keycloak()
        _cache_set(cache_key, frozenset(result))
        log.debug("<<< Exiting single_flight(cache_key=%s,query_keycloak=%s)", cache_key, query_keycloak)
        return result
    finally:
        with _cache_lock:
            event = _pending_requests.pop(cache_key, None)
        if event is not None:
            event.set()
