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
"""Secrets backend that routes requests to the Execution API."""

from __future__ import annotations

from typing import TYPE_CHECKING

from airflow.sdk.bases.secrets_backend import BaseSecretsBackend
from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied

if TYPE_CHECKING:
    from airflow.sdk import Connection
    log = structlog.get_logger(logger_name=__name__)


class ExecutionAPISecretsBackend(BaseSecretsBackend):
    """
    Secrets backend for client contexts (workers, DAG processors, triggerers).

    Routes connection and variable requests through SUPERVISOR_COMMS to the
    Execution API server. This backend should only be registered in client
    processes, not in API server/scheduler processes.
    """

    def get_conn_value(self, conn_id: str, team_name: str | None = None) -> str | None:
        """
        Get connection URI via SUPERVISOR_COMMS.

        Not used since we override get_connection directly.
        """
        log.debug(">>> Entering get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        log.debug("<<< Exiting get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        raise NotImplementedError("Use get_connection instead")

    def _raise_if_authz_denied(self, msg, *, resource: str, key: str) -> None:
        """
        Raise on an explicit deny response from the Execution API.

        Returning None on a 401/403 would let the secrets-backend dispatcher
        fall through to a less-restrictive backend (e.g. EnvironmentVariablesBackend
        which performs no authorization checks). The Execution API explicitly
        denied this request — we must not silently route around that decision.
        Other ErrorResponse types (NOT_FOUND, transient API_SERVER_ERROR,
        GENERIC_ERROR) keep the existing fallthrough behaviour so the
        not-found-here path remains usable.
        """
        log.debug(">>> Entering _raise_if_authz_denied(msg=%s,resource=%s,key=%s)", msg, resource, key)
        from airflow.sdk.exceptions import ErrorType
        from airflow.sdk.execution_time.comms import ErrorResponse

        if isinstance(msg, ErrorResponse) and msg.error == ErrorType.PERMISSION_DENIED:
            raise AirflowSecretsBackendAccessDenied(
                f"Access denied for {resource} {key!r} by Execution API; refusing to fall back "
                "to a less-restrictive secrets backend."
            )
            log.debug("<<< Exiting _raise_if_authz_denied(msg=%s,resource=%s,key=%s)", msg, resource, key)

    def get_connection(self, conn_id: str, team_name: str | None = None) -> Connection | None:  # type: ignore[override]
        """
        Return connection object by routing through SUPERVISOR_COMMS.

        :param conn_id: connection id
        :param team_name: Name of the team associated to the task trying to access the connection.
            Unused here because the team name is inferred from the task ID provided in the execution API JWT token.
        :return: Connection object or None if not found
        :raises AirflowSecretsBackendAccessDenied: when the Execution API explicitly denies access
            (401/403). Subclasses ``PermissionError``. The secrets-backend dispatcher must not fall
            through to an unauthenticated backend in that case.
        """
        log.debug(">>> Entering get_connection(conn_id=%s,team_name=%s)", conn_id, team_name)
        from airflow.sdk.execution_time.comms import ErrorResponse, GetConnection
        from airflow.sdk.execution_time.context import _process_connection_result_conn
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        try:
            msg = SUPERVISOR_COMMS.send(GetConnection(conn_id=conn_id))
            log.debug("get_connection(self=%s,conn_id=%s,team_name=%s): msg → %s", self, conn_id, team_name, msg)
            log.debug("get_connection(conn_id=%s,team_name=%s): msg → %s", conn_id, team_name, msg)

            self._raise_if_authz_denied(msg, resource="connection", key=conn_id)

            if isinstance(msg, ErrorResponse):
                # Connection not found or transient error — allow fallback.
                return None

            # Convert ExecutionAPI response to SDK Connection
            return _process_connection_result_conn(msg)
        except AirflowSecretsBackendAccessDenied:
            log.error("Exception in get_connection(conn_id=%s,team_name=%s)", conn_id, team_name, exc_info=True)
            # Re-raise so the dispatcher does NOT fall through.
            raise
        except Exception:
            # If SUPERVISOR_COMMS fails for any non-authz reason, return None
            # to allow fallback to other backends.
            log.debug("<<< Exiting get_connection(conn_id=%s,team_name=%s)", conn_id, team_name)
            return None

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        """
        Return variable value by routing through SUPERVISOR_COMMS.

        :param key: Variable key
        :param team_name: Name of the team associated to the task trying to access the variable.
            Unused here because the team name is inferred from the task ID provided in the execution API JWT token.
        :return: Variable value or None if not found
        :raises AirflowSecretsBackendAccessDenied: when the Execution API explicitly denies access
            (401/403). Subclasses ``PermissionError``. The secrets-backend dispatcher must not fall
            through to an unauthenticated backend in that case.
        """
        log.debug(">>> Entering get_variable(key=%s,team_name=%s)", key, team_name)
        from airflow.sdk.execution_time.comms import ErrorResponse, GetVariable, VariableResult
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        try:
            msg = SUPERVISOR_COMMS.send(GetVariable(key=key))
            log.debug("get_variable(self=%s,key=%s,team_name=%s): msg → %s", self, key, team_name, msg)
            log.debug("get_variable(key=%s,team_name=%s): msg → %s", key, team_name, msg)

            self._raise_if_authz_denied(msg, resource="variable", key=key)

            if isinstance(msg, ErrorResponse):
                # Variable not found or transient error — allow fallback.
                return None

            # Extract value from VariableResult
            if isinstance(msg, VariableResult):
                return msg.value  # Already a string | None
            return None
        except AirflowSecretsBackendAccessDenied:
            log.error("Exception in get_variable(key=%s,team_name=%s)", key, team_name, exc_info=True)
            raise
        except Exception:
            # If SUPERVISOR_COMMS fails for any non-authz reason, return None
            # to allow fallback to other backends.
            log.debug("<<< Exiting get_variable(key=%s,team_name=%s)", key, team_name)
            return None

    async def aget_connection(self, conn_id: str) -> Connection | None:  # type: ignore[override]
        """
        Return connection object asynchronously via SUPERVISOR_COMMS.

        :param conn_id: connection id
        :return: Connection object or None if not found
        :raises AirflowSecretsBackendAccessDenied: see :meth:`get_connection`.
        """
        log.debug(">>> Entering aget_connection(conn_id=%s)", conn_id)
        from airflow.sdk.execution_time.comms import ErrorResponse, GetConnection
        from airflow.sdk.execution_time.context import _process_connection_result_conn
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        try:
            msg = await SUPERVISOR_COMMS.asend(GetConnection(conn_id=conn_id))
            log.debug("aget_connection(self=%s,conn_id=%s): msg → %s", self, conn_id, msg)
            log.debug("aget_connection(conn_id=%s): msg → %s", conn_id, msg)

            self._raise_if_authz_denied(msg, resource="connection", key=conn_id)

            if isinstance(msg, ErrorResponse):
                # Connection not found or transient error — allow fallback.
                return None

            # Convert ExecutionAPI response to SDK Connection
            return _process_connection_result_conn(msg)
        except AirflowSecretsBackendAccessDenied:
            log.error("Exception in aget_connection(conn_id=%s)", conn_id, exc_info=True)
            raise
        except Exception:
            # If SUPERVISOR_COMMS fails for any non-authz reason, return None
            # to allow fallback to other backends.
            log.debug("<<< Exiting aget_connection(conn_id=%s)", conn_id)
            return None

    async def aget_variable(self, key: str) -> str | None:
        """
        Return variable value asynchronously via SUPERVISOR_COMMS.

        :param key: Variable key
        :return: Variable value or None if not found
        :raises AirflowSecretsBackendAccessDenied: see :meth:`get_variable`.
        """
        log.debug(">>> Entering aget_variable(key=%s)", key)
        from airflow.sdk.execution_time.comms import ErrorResponse, GetVariable, VariableResult
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        try:
            msg = await SUPERVISOR_COMMS.asend(GetVariable(key=key))
            log.debug("aget_variable(self=%s,key=%s): msg → %s", self, key, msg)
            log.debug("aget_variable(key=%s): msg → %s", key, msg)

            self._raise_if_authz_denied(msg, resource="variable", key=key)

            if isinstance(msg, ErrorResponse):
                # Variable not found or transient error — allow fallback.
                return None

            # Extract value from VariableResult
            if isinstance(msg, VariableResult):
                return msg.value  # Already a string | None
            return None
        except AirflowSecretsBackendAccessDenied:
            log.error("Exception in aget_variable(key=%s)", key, exc_info=True)
            raise
        except Exception:
            # If SUPERVISOR_COMMS fails for any non-authz reason, return None
            # to allow fallback to other backends.
            log.debug("<<< Exiting aget_variable(key=%s)", key)
            return None
