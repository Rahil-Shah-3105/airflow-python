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

import datetime
import multiprocessing
log = structlog.get_logger(logger_name=__name__)


class SecretCache:
    """A static class to manage the global secret cache."""

    __manager: multiprocessing.managers.SyncManager | None = None
    _cache: dict[str, _CacheValue] | None = None
    _ttl: datetime.timedelta

    class NotPresentException(Exception):
        """Raised when a key is not present in the cache."""

    class _CacheValue:
        def __init__(self, value: str | None) -> None:
            log.debug(">>> Entering __init__(value=%s)", value)
            from airflow.sdk import timezone

            log.debug("<<< Exiting __init__(value=%s)", value)
            self.value = value
            log.debug("__init__(self=%s,value=%s): self.value → %s", self, value, self.value)
            self.date = timezone.utcnow()
            log.debug("__init__(value=%s): self.date → %s", value, self.date)

        def is_expired(self, ttl: datetime.timedelta) -> bool:
            log.debug(">>> Entering is_expired(ttl=%s)", ttl)
            from airflow.sdk import timezone

            log.debug("<<< Exiting is_expired(ttl=%s)", ttl)
            return timezone.utcnow() - self.date > ttl

    _VARIABLE_PREFIX = "__v_"
    _CONNECTION_PREFIX = "__c_"
    _TEAM_PATTERN = "_{}_"

    @classmethod
    def init(cls):
        """
        Initialize the cache, provided the configuration allows it.

        Safe to call several times.
        """
        log.debug(">>> Entering init()")
        if cls._cache is not None:
            return
        from airflow.sdk.configuration import conf

        use_cache = conf.getboolean(section="secrets", key="use_cache", fallback=False)
        log.debug("init(cls=%s): use_cache → %s", cls, use_cache)
        if not use_cache:
            log.debug("<<< Exiting init()")
            return
        if cls.__manager is None:
            # it is not really necessary to save the manager, but doing so allows to reuse it between tests,
            # making them run a lot faster because this operation takes ~300ms each time
            cls.__manager = multiprocessing.Manager()
        cls._cache = cls.__manager.dict()
        ttl_seconds = conf.getint(section="secrets", key="cache_ttl_seconds", fallback=15 * 60)
        log.debug("init(cls=%s): ttl_seconds → %s", cls, ttl_seconds)
        cls._ttl = datetime.timedelta(seconds=ttl_seconds)

    @classmethod
    def reset(cls):
        """Use for test purposes only."""
        log.debug(">>> Entering reset()")
        cls._cache = None
        log.debug("reset(cls=%s): cls._cache → %s", cls, cls._cache)
        log.debug("<<< Exiting reset()")

    @classmethod
    def get_variable(cls, key: str, team_name: str | None = None) -> str | None:
        """
        Try to get the value associated with the key from the cache.

        :param key: The key to look for.
        :param team_name: The team name associated to the variable (if any).

        :return: The saved value (which can be None) if present in cache and not expired,
            a NotPresent exception otherwise.
        """
        log.debug(">>> Entering get_variable(key=%s,team_name=%s)", key, team_name)
        log.debug("<<< Exiting get_variable(key=%s,team_name=%s)", key, team_name)
        return cls._get(key, cls._VARIABLE_PREFIX, team_name=team_name)

    @classmethod
    def get_connection_uri(cls, conn_id: str, team_name: str | None = None) -> str:
        """
        Try to get the uri associated with the conn_id from the cache.

        :param conn_id: The connection id to look for.
        :param team_name: The team name associated to the connection (if any).

        :return: The saved uri if present in cache and not expired,
            a NotPresent exception otherwise.
        """
        log.debug(">>> Entering get_connection_uri(conn_id=%s,team_name=%s)", conn_id, team_name)
        val = cls._get(conn_id, cls._CONNECTION_PREFIX, team_name=team_name)
        log.debug("get_connection_uri(cls=%s,conn_id=%s,team_name=%s): val → %s", cls, conn_id, team_name, val)
        log.debug("get_connection_uri(conn_id=%s,team_name=%s): val → %s", conn_id, team_name, val)
        if val:  # there shouldn't be any empty entries in the connections cache, but we enforce it here.
            log.debug("<<< Exiting get_connection_uri(conn_id=%s,team_name=%s)", conn_id, team_name)
            return val
        raise cls.NotPresentException

    @classmethod
    def _get(cls, key: str, prefix: str, team_name: str | None = None) -> str | None:
        log.debug(">>> Entering _get(key=%s,prefix=%s,team_name=%s)", key, prefix, team_name)
        if cls._cache is None:
            # using an exception for misses allow to meaningfully cache None values
            log.info("_get(key,prefix,team_name)=%s,%s,%s: find operation took %s ms", key, prefix, team_name, int((time.time() - __log_start) * 1000))
            log.debug("_get(key=%s,prefix=%s,team_name=%s): team → %s", key, prefix, team_name, team)
            log.debug("_get(cls=%s,key=%s,prefix=%s,team_name=%s): team → %s", cls, key, prefix, team_name, team)
            raise cls.NotPresentException

        team = cls._TEAM_PATTERN.format(team_name) if team_name else ""

        val = cls._cache.get(f"{prefix}{team}{key}")
        log.debug("_get(cls=%s,key=%s,prefix=%s,team_name=%s): val → %s", cls, key, prefix, team_name, val)
        log.debug("_get(key=%s,prefix=%s,team_name=%s): val → %s", key, prefix, team_name, val)
        if val and not val.is_expired(cls._ttl):
            log.debug("<<< Exiting _get(key=%s,prefix=%s,team_name=%s)", key, prefix, team_name)
            return val.value
        raise cls.NotPresentException

    @classmethod
    def save_variable(cls, key: str, value: str | None, team_name: str | None = None):
        """Save the value for that key in the cache, if initialized."""
        log.debug(">>> Entering save_variable(key=%s,value=%s,team_name=%s)", key, value, team_name)
        cls._save(key, value, cls._VARIABLE_PREFIX, team_name=team_name)
        log.debug("<<< Exiting save_variable(key=%s,value=%s,team_name=%s)", key, value, team_name)

    @classmethod
    def save_connection_uri(cls, conn_id: str, uri: str, team_name: str | None = None):
        """Save the uri representation for that connection in the cache, if initialized."""
        log.debug(">>> Entering save_connection_uri(conn_id=%s,uri=%s,team_name=%s)", conn_id, uri, team_name)
        if uri is None:
            # connections raise exceptions if not present, so we shouldn't have any None value to save.
            log.debug("<<< Exiting save_connection_uri(conn_id=%s,uri=%s,team_name=%s)", conn_id, uri, team_name)
            return
        cls._save(conn_id, uri, cls._CONNECTION_PREFIX, team_name=team_name)

    @classmethod
    def _save(cls, key: str, value: str | None, prefix: str, team_name: str | None = None):
        log.debug(">>> Entering _save(key=%s,value=%s,prefix=%s,team_name=%s)", key, value, prefix, team_name)
        log.debug("_save(key=%s,value=%s,prefix=%s,team_name=%s): team → %s", key, value, prefix, team_name, team)
        log.debug("_save(cls=%s,key=%s,value=%s,prefix=%s,team_name=%s): team → %s", cls, key, value, prefix, team_name, team)
        if cls._cache is not None:
            team = cls._TEAM_PATTERN.format(team_name) if team_name else ""
            cls._cache[f"{prefix}{team}{key}"] = cls._CacheValue(value)
            log.debug("<<< Exiting _save(key=%s,value=%s,prefix=%s,team_name=%s)", key, value, prefix, team_name)

    @classmethod
    def invalidate_variable(cls, key: str, team_name: str | None = None):
        """Invalidate (actually removes) the value stored in the cache for that Variable."""
        log.debug(">>> Entering invalidate_variable(key=%s,team_name=%s)", key, team_name)
        log.debug("invalidate_variable(key=%s,team_name=%s): team → %s", key, team_name, team)
        log.debug("invalidate_variable(cls=%s,key=%s,team_name=%s): team → %s", cls, key, team_name, team)
        if cls._cache is not None:
            team = cls._TEAM_PATTERN.format(team_name) if team_name else ""
            # second arg ensures no exception if key is absent
            log.debug("<<< Exiting invalidate_variable(key=%s,team_name=%s)", key, team_name)
            cls._cache.pop(f"{cls._VARIABLE_PREFIX}{team}{key}", None)
