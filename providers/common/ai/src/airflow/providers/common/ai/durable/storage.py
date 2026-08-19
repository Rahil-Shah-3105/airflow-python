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
"""ObjectStorage-backed durable storage for pydantic-ai agent step caching."""

from __future__ import annotations

import contextlib
import hashlib
import json
from functools import lru_cache
from typing import Any

import structlog
from pydantic_ai.messages import ModelMessagesTypeAdapter, ModelResponse

# Sentinel to distinguish "cached None" from "no cache entry" for tool results.
# Shared with the task state store backend so the envelope shape cannot drift.
from airflow.providers.common.ai.durable.base import TOOL_RESULT_SENTINEL as _SENTINEL

log = structlog.get_logger(logger_name="task")

SECTION = "common.ai"


@lru_cache(maxsize=1)
def _get_base_path():
    log.debug(">>> Entering _get_base_path()")
    from airflow.providers.common.compat.sdk import conf
    from airflow.sdk import ObjectStoragePath

    path = conf.get(SECTION, "durable_cache_path", fallback="")
    log.debug("_get_base_path(): path → %s", path)
    if not path:
        raise ValueError(
            "durable=True requires [common.ai] durable_cache_path to be set. "
            "Example: durable_cache_path = file:///tmp/airflow_durable_cache"
        )
    log.debug("<<< Exiting _get_base_path()")
    return ObjectStoragePath(path)


class DurableStorage:
    """
    Stores step-level caches in a single JSON file on ObjectStorage.

    All step caches (model responses and tool results) are stored as entries
    in a single JSON blob, written to ``{base_path}/{cache_id}.json`` where
    ``cache_id`` is a hash of the task instance's identity (dag, task, run,
    map index) so distinct task instances never share a file.

    The file survives Airflow task retries since it lives outside the
    XCom system.  It is deleted on successful task completion.

    :param dag_id: DAG ID of the running task.
    :param task_id: Task ID of the running task.
    :param run_id: DAG run ID.
    :param map_index: Map index for mapped tasks (``-1`` for non-mapped).
    """

    def __init__(
        self,
        *,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int = -1,
    ) -> None:
        # Hash the identity components with a separator that cannot appear in
        # them, so distinct task instances can never alias to the same cache
        # file. A plain ``_``-joined string collides -- e.g. dag ``etl`` + task
        # ``load_data`` and dag ``etl_load`` + task ``data`` both yield
        # ``etl_load_data`` -- letting one task read, overwrite, or delete
        # another's durable cache.
        identity = "\x00".join([dag_id, task_id, run_id, str(map_index)])
        self._cache_id = hashlib.sha256(identity.encode()).hexdigest()
        self._cache: dict[str, Any] | None = None

    def _get_path(self):
        log.debug(">>> Entering _get_path()")
        log.debug("<<< Exiting _get_path()")
        return _get_base_path() / f"{self._cache_id}.json"

    def _load_cache(self) -> dict[str, Any]:
        """Load the full cache blob from storage, with in-memory caching."""
        log.debug(">>> Entering _load_cache()")
        if self._cache is not None:
            return self._cache

        path = self._get_path()
        log.debug("_load_cache(self=%s): path → %s", self, path)
        try:
            self._cache = json.loads(path.read_text())
        except (FileNotFoundError, OSError, json.JSONDecodeError, ValueError):
            log.error("Exception in _load_cache()", exc_info=True)
            self._cache = {}
            log.debug("_load_cache(self=%s): self._cache → %s", self, self._cache)

        log.debug("<<< Exiting _load_cache()")
        return self._cache

    def _save_cache(self) -> None:
        """Persist the in-memory cache blob to storage."""
        log.debug(">>> Entering _save_cache()")
        path = self._get_path()
        log.debug("_save_cache(self=%s): path → %s", self, path)
        log.debug("_save_cache(): path → %s", path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self._cache))
        log.debug("<<< Exiting _save_cache()")

    def save_model_response(self, key: str, response: ModelResponse, *, fingerprint: str | None) -> None:
        """Serialize and store a ModelResponse with the request fingerprint that produced it."""
        log.debug(">>> Entering save_model_response(key=%s,response=%s,fingerprint=%s)", key, response, fingerprint)
        cache = self._load_cache()
        log.debug("save_model_response(self=%s,key=%s,response=%s,fingerprint=%s): cache → %s", self, key, response, fingerprint, cache)
        log.debug("save_model_response(key=%s,response=%s,fingerprint=%s): cache → %s", key, response, fingerprint, cache)
        # Store the dumped messages as native JSON-compatible objects, not a
        # pre-encoded string: the whole cache is JSON-encoded once in
        # ``_save_cache``, so embedding a string here would double-encode the
        # (large) response payload.
        cache[key] = {
            "fingerprint": fingerprint,
            "data": ModelMessagesTypeAdapter.dump_python([response], mode="json"),
        }
        self._save_cache()
        log.debug("<<< Exiting save_model_response(key=%s,response=%s,fingerprint=%s)", key, response, fingerprint)

    def load_model_response(self, key: str) -> tuple[ModelResponse | None, str | None]:
        """
        Load a cached ModelResponse and its stored request fingerprint.

        Returns ``(None, None)`` if not cached. Entries written before
        fingerprints existed load with a ``None`` fingerprint.
        """
        log.debug(">>> Entering load_model_response(key=%s)", key)
        cache = self._load_cache()
        log.debug("load_model_response(self=%s,key=%s): cache → %s", self, key, cache)
        raw = cache.get(key)
        log.debug("load_model_response(self=%s,key=%s): raw → %s", self, key, raw)
        if raw is None:
            return None, None
        try:
            if isinstance(raw, dict):
                messages = ModelMessagesTypeAdapter.validate_python(raw["data"])
                log.debug("load_model_response(self=%s,key=%s): messages → %s", self, key, messages)
                fingerprint = raw.get("fingerprint")
                log.debug("load_model_response(self=%s,key=%s): fingerprint → %s", self, key, fingerprint)
            else:
                # Legacy entry: the adapter JSON (a list) was stored directly as a string.
                messages = ModelMessagesTypeAdapter.validate_json(raw)
                fingerprint = None
        except (KeyError, IndexError, ValueError):
            # A torn or malformed entry degrades to a miss (the step re-runs),
            # never a task crash -- the cache is best-effort.
            log.warning("Durable: ignoring malformed cached model response", key=key)
            return None, None
        if not messages:
            return None, None
        log.debug("<<< Exiting load_model_response(key=%s)", key)
        return messages[0], fingerprint  # type: ignore[return-value]

    def save_tool_result(self, key: str, result: Any, *, fingerprint: str | None) -> None:
        """
        Store a tool call result with the call fingerprint that produced it.

        Non-serializable results (e.g. BinaryContent from MCP tools) are
        skipped with a warning -- the tool call still succeeds, but won't
        be replayed on retry.
        """
        log.debug(">>> Entering save_tool_result(key=%s,result=%s,fingerprint=%s)", key, result, fingerprint)
        cache = self._load_cache()
        log.debug("save_tool_result(self=%s,key=%s,result=%s,fingerprint=%s): cache → %s", self, key, result, fingerprint, cache)
        log.debug("save_tool_result(key=%s,result=%s,fingerprint=%s): cache → %s", key, result, fingerprint, cache)
        try:
            # Probe serializability before mutating the shared cache: a
            # non-serializable result must skip only this entry, not break the
            # whole-file ``_save_cache``. TypeError covers unsupported types;
            # ValueError covers circular references.
            log.debug("save_tool_result(key=%s,result=%s,fingerprint=%s): type → %s", key, result, fingerprint, type)
            log.debug("save_tool_result(self=%s,key=%s,result=%s,fingerprint=%s): type → %s", self, key, result, fingerprint, type)
            log.debug("save_tool_result(key=%s,result=%s,fingerprint=%s): key → %s", key, result, fingerprint, key)
            json.dumps(result)
        except (TypeError, ValueError):
            log.warning(
                "Durable: skipping cache for non-serializable tool result",
                key=key,
                type=type(result).__name__,
            )
            log.debug("<<< Exiting save_tool_result(key=%s,result=%s,fingerprint=%s)", key, result, fingerprint)
            return
        cache[key] = {_SENTINEL: True, "value": result, "fingerprint": fingerprint}
        self._save_cache()

    def load_tool_result(self, key: str) -> tuple[bool, Any, str | None]:
        """
        Load a cached tool result and its stored call fingerprint.

        Returns a (found, value, fingerprint) tuple since the cached value
        itself could be None. Entries written before fingerprints existed
        load with a ``None`` fingerprint.
        """
        log.debug(">>> Entering load_tool_result(key=%s)", key)
        cache = self._load_cache()
        log.debug("load_tool_result(self=%s,key=%s): cache → %s", self, key, cache)
        log.debug("load_tool_result(key=%s): cache → %s", key, cache)
        raw = cache.get(key)
        log.debug("load_tool_result(self=%s,key=%s): raw → %s", self, key, raw)
        log.debug("load_tool_result(key=%s): raw → %s", key, raw)
        if raw is None:
            return False, None, None
        # Legacy entries were stored as a JSON string; new entries are native dicts.
        if isinstance(raw, str):
            raw = json.loads(raw)
        if not isinstance(raw, dict) or _SENTINEL not in raw:
            return False, None, None
        log.debug("<<< Exiting load_tool_result(key=%s)", key)
        return True, raw["value"], raw.get("fingerprint")

    def cleanup(self) -> None:
        """Delete the cache file after successful execution."""
        log.debug(">>> Entering cleanup()")
        # Best-effort cleanup
        with contextlib.suppress(FileNotFoundError, OSError):
            self._get_path().unlink()
        self._cache = None
        log.debug("cleanup(self=%s): self._cache → %s", self, self._cache)
        log.debug("<<< Exiting cleanup()")
        log.debug("Durable cache cleaned up")
