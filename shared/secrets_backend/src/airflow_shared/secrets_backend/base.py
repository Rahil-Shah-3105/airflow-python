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

import inspect
from abc import ABC
from collections.abc import Callable
import logging
logger = logging.getLogger(__name__)


def _accepts_team_name(method: Callable) -> bool:
    """
    Return whether a secrets-backend method accepts the ``team_name`` keyword.

    Backends written before Airflow 3.2 override ``get_conn_value`` / ``get_variable`` /
    ``get_connection`` with the legacy ``(self, conn_id)`` / ``(self, key)`` signature.
    AIP-67 (multi-team) added a ``team_name`` keyword; forwarding it to those raises
    ``TypeError``. A method accepts it if it declares a ``team_name`` parameter or a
    ``**kwargs`` catch-all.
    """
    logger.debug(">>> Entering _accepts_team_name(method=%s)", method)
    try:
        parameters = inspect.signature(method).parameters
        logger.debug("_accepts_team_name(method=%s): parameters → %s", method, parameters)
    except (TypeError, ValueError):
        logger.error("Exception in _accepts_team_name(method=%s)", method, exc_info=True)
        # Un-introspectable callable (e.g. C-implemented): assume the 3.2+ signature.
        logger.debug("<<< Exiting _accepts_team_name(method=%s)", method)
        return True
    return "team_name" in parameters or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values()
    )


def call_secrets_backend_method(method: Callable, *, team_name: str | None, **kwargs):
    """
    Call a secrets-backend lookup ``method``, forwarding ``team_name`` only when supported.

    Forward ``team_name`` to backends that accept it (3.2+ overrides) and omit it for
    pre-3.2 overrides, so older bundled providers and custom backends keep working --
    in both single-team and multi-team deployments -- without being forced to add the
    parameter. A ``TypeError`` raised inside an accepting backend is left to propagate
    rather than retried without ``team_name``, which could mask the error and resolve a
    team-scoped lookup against the global scope.
    """
    logger.debug(">>> Entering call_secrets_backend_method(method=%s,team_name=%s)", method, team_name)
    if _accepts_team_name(method):
        return method(team_name=team_name, **kwargs)
    logger.debug("<<< Exiting call_secrets_backend_method(method=%s,team_name=%s)", method, team_name)
    return method(**kwargs)


class BaseSecretsBackend(ABC):
    """Abstract base class to retrieve Connection object given a conn_id or Variable given a key."""

    @staticmethod
    def build_path(path_prefix: str, secret_id: str, sep: str = "/") -> str:
        """
        Given conn_id, build path for Secrets Backend.

        :param path_prefix: Prefix of the path to get secret
        :param secret_id: Secret id
        :param sep: separator used to concatenate connections_prefix and conn_id. Default: "/"
        """
        logger.debug(">>> Entering build_path(path_prefix=%s,secret_id=<redacted>,sep=%s)", path_prefix, sep)
        logger.debug("<<< Exiting build_path(path_prefix=%s,secret_id=<redacted>,sep=%s)", path_prefix, sep)
        return f"{path_prefix}{sep}{secret_id}"

    def get_conn_value(self, conn_id: str, team_name: str | None = None) -> str | None:
        """
        Retrieve from Secrets Backend a string value representing the Connection object.

        If the client your secrets backend uses already returns a python dict, you should override
        ``get_connection`` instead.

        :param conn_id: connection id
        :param team_name: Team name associated to the task trying to access the connection (if any)
        """
        logger.debug(">>> Entering get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        logger.debug("<<< Exiting get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        raise NotImplementedError

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        """
        Return value for Airflow Variable.

        :param key: Variable Key
        :param team_name: Team name associated to the task trying to access the variable (if any)
        :return: Variable Value
        """
        logger.debug(">>> Entering get_variable(key=%s,team_name=%s)", key, team_name)
        logger.debug("<<< Exiting get_variable(key=%s,team_name=%s)", key, team_name)
        raise NotImplementedError()

    def get_config(self, key: str) -> str | None:
        """
        Return value for Airflow Config Key.

        :param key: Config Key
        :return: Config Value
        """
        logger.debug(">>> Entering get_config(key=%s)", key)
        logger.debug("<<< Exiting get_config(key=%s)", key)
        return None

    def _set_connection_class(self, conn_class: type) -> None:
        logger.debug(">>> Entering _set_connection_class(conn_class=%s)", conn_class)
        if not isinstance(conn_class, type):
            raise TypeError(f"Connection class must be a type/class, got {type(conn_class).__name__}")
            logger.debug("<<< Exiting _set_connection_class(conn_class=%s)", conn_class)
        self._connection_class = conn_class
        logger.debug("_set_connection_class(self=%s,conn_class=%s): self._connection_class → %s", self, conn_class, self._connection_class)

    def _get_connection_class(self) -> type:
        """Get the Connection class to use for deserialization."""
        logger.debug(">>> Entering _get_connection_class()")
        conn_class = getattr(self, "_connection_class", None)
        logger.debug("_get_connection_class(self=%s): conn_class → %s", self, conn_class)
        logger.debug("_get_connection_class(): conn_class → %s", conn_class)
        if conn_class is None:
            raise RuntimeError(
                "Connection class not set on backend instance. "
                "Backends must be instantiated via initialize_secrets_backends() "
                "or have _connection_class set manually."
            )
        logger.debug("<<< Exiting _get_connection_class()")
        return conn_class

    @staticmethod
    def _deserialize_connection_value(conn_class: type, conn_id: str, value: str):
        logger.debug(">>> Entering _deserialize_connection_value(conn_class=%s,conn_id=%s,value=%s)", conn_class, conn_id, value)
        value = value.strip()
        logger.debug("_deserialize_connection_value(conn_class=%s,conn_id=%s,value=%s): value → %s", conn_class, conn_id, value, value)
        if value[0] == "{":
            return conn_class.from_json(value=value, conn_id=conn_id)  # type: ignore[attr-defined]

        # TODO: Only sdk has from_uri defined on it. Is it worthwhile developing the core path or not?
        if hasattr(conn_class, "from_uri"):
            return conn_class.from_uri(conn_id=conn_id, uri=value)
        logger.debug("<<< Exiting _deserialize_connection_value(conn_class=%s,conn_id=%s,value=%s)", conn_class, conn_id, value)
        return conn_class(conn_id=conn_id, uri=value)

    def deserialize_connection(self, conn_id: str, value: str):
        """
        Given a serialized representation of the airflow Connection, return an instance.

        Uses the Connection class set on this class (which should be set to the appropriate Connection class for the execution context).
        Uses Connection.from_json() for JSON format, Connection(uri=...) for URI format.

        :param conn_id: connection id
        :param value: the serialized representation of the Connection object
        :return: the deserialized Connection
        """
        logger.debug(">>> Entering deserialize_connection(conn_id=%s,value=%s)", conn_id, value)
        conn_class = self._get_connection_class()
        logger.debug("deserialize_connection(self=%s,conn_id=%s,value=%s): conn_class → %s", self, conn_id, value, conn_class)
        logger.debug("deserialize_connection(conn_id=%s,value=%s): conn_class → %s", conn_id, value, conn_class)
        logger.debug("<<< Exiting deserialize_connection(conn_id=%s,value=%s)", conn_id, value)
        return self._deserialize_connection_value(conn_class, conn_id, value)

    def get_connection(self, conn_id: str, team_name: str | None = None):
        """
        Return connection object with a given ``conn_id``.

        :param conn_id: connection id
        :param team_name: Team name associated to the task trying to access the connection (if any)
        :return: Connection object or None
        """
        logger.debug(">>> Entering get_connection(conn_id=%s,team_name=%s)", conn_id, team_name)
        value = call_secrets_backend_method(self.get_conn_value, team_name=team_name, conn_id=conn_id)
        logger.debug("get_connection(self=%s,conn_id=%s,team_name=%s): value → %s", self, conn_id, team_name, value)
        logger.debug("get_connection(conn_id=%s,team_name=%s): value → %s", conn_id, team_name, value)
        if value:
            return self.deserialize_connection(conn_id=conn_id, value=value)
        return None
