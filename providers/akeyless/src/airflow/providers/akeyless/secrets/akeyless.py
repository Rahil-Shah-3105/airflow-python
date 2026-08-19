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
"""Secrets Backend for sourcing Connections, Variables, and Config from Akeyless."""

from __future__ import annotations

import json
import time
from functools import cached_property
from typing import TYPE_CHECKING, Any

import akeyless

from airflow.providers.common.compat.sdk import conf
from airflow.secrets import BaseSecretsBackend
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from airflow.models.connection import Connection
    import logging
logger = logging.getLogger(__name__)

_SUPPORTED_BACKEND_AUTH_TYPES = ("api_key", "uid", "aws_iam", "gcp", "azure_ad")
_CLOUD_AUTH_TYPES = ("aws_iam", "gcp", "azure_ad")
_DEFAULT_TOKEN_TTL = 600  # 10 minutes


class AkeylessBackend(BaseSecretsBackend, LoggingMixin):
    """
    Retrieve Connections, Variables, and Configuration from Akeyless.

    Configurable via ``airflow.cfg``:

    .. code-block:: ini

        [secrets]
        backend = airflow.providers.akeyless.secrets.akeyless.AkeylessBackend
        backend_kwargs = {
            "connections_path": "/airflow/connections",
            "variables_path": "/airflow/variables",
            "api_url": "https://api.akeyless.io",
            "access_id": "p-xxxx",
            "access_key": "xxxx"
        }

    Secrets are looked up by joining ``<base_path>/<key>``.

    In multi-team deployments (``core.multi_team = True``), secrets are first
    looked up under ``{base_path}/{team_name}/{key}``.  If not found, the
    backend falls back to a global path: ``{base_path}/{global_secrets_path}/{key}``
    (when ``global_secrets_path`` is set) or ``{base_path}/{key}`` (default).
    Team-scoped lookup can be disabled with ``use_team_secrets_path = False``.

    Supported authentication types:

    * ``api_key`` -- authenticate with Access ID + Access Key.
    * ``uid`` -- use a pre-existing Universal Identity token.
    * ``aws_iam`` -- authenticate using the host's AWS IAM role (ideal for
      Amazon MWAA and EC2/ECS/EKS workloads).
    * ``gcp`` -- authenticate using GCP workload identity (ideal for Google
      Managed Service for Apache Airflow and GCE/GKE workloads).
    * ``azure_ad`` -- authenticate using Azure AD identity (ideal for Azure
      workloads).

    Cloud-based auth types (``aws_iam``, ``gcp``, ``azure_ad``) require the
    optional ``akeyless_cloud_id`` package::

        pip install apache-airflow-providers-akeyless[cloud_id]

    :param connections_path: Akeyless path prefix for Connections (None to disable).
    :param variables_path: Akeyless path prefix for Variables (None to disable).
    :param config_path: Akeyless path prefix for Config (None to disable).
    :param sep: Separator between base path and key.
    :param use_team_secrets_path: When True (default), look up secrets under
        ``{base_path}/{team_name}/{key}`` in multi-team mode before falling back.
    :param global_secrets_path: Optional path segment inserted between base path
        and key for the global fallback in multi-team mode (e.g. ``"global"``).
    :param api_url: Akeyless API endpoint.
    :param access_id: Access ID.
    :param access_key: Access Key (for ``api_key`` auth).
    :param access_type: Auth type (``api_key``, ``uid``, ``aws_iam``, ``gcp``,
        or ``azure_ad``).
    :param gcp_audience: GCP audience for ``gcp`` auth (optional).
    :param azure_object_id: Azure AD Object ID for ``azure_ad`` auth (optional).
    :param token_ttl: Seconds to cache the API token before refreshing (default 600).
    """

    def __init__(
        self,
        connections_path: str | None = "/airflow/connections",
        variables_path: str | None = "/airflow/variables",
        config_path: str | None = "/airflow/config",
        sep: str = "/",
        use_team_secrets_path: bool = True,
        global_secrets_path: str | None = None,
        api_url: str = "https://api.akeyless.io",
        access_id: str | None = None,
        access_key: str | None = None,
        access_type: str = "api_key",
        token_ttl: int = _DEFAULT_TOKEN_TTL,
        **kwargs: Any,
    ) -> None:
        super().__init__()
        if access_type not in _SUPPORTED_BACKEND_AUTH_TYPES:
            raise ValueError(
                f"Unsupported access_type {access_type!r} for AkeylessBackend. "
                f"Must be one of: {', '.join(_SUPPORTED_BACKEND_AUTH_TYPES)}. "
                "For other auth methods, use AkeylessHook directly."
            )
        self.connections_path = connections_path.rstrip("/") if connections_path else None
        self.variables_path = variables_path.rstrip("/") if variables_path else None
        self.config_path = config_path.rstrip("/") if config_path else None
        self.sep = sep
        self.use_team_secrets_path = use_team_secrets_path
        self.global_secrets_path = (
            global_secrets_path.rstrip("/") if global_secrets_path is not None else None
        )
        self._api_url = api_url
        self._access_id = access_id
        self._access_key = access_key
        self._access_type = access_type
        self._extra = kwargs
        self._token_ttl = token_ttl
        self._cached_token: str | None = None
        self._token_expiry: float = 0.0

    @cached_property
    def _client(self) -> akeyless.V2Api:
        logger.debug(">>> Entering _client()")
        logger.debug("<<< Exiting _client()")
        return akeyless.V2Api(akeyless.ApiClient(akeyless.Configuration(host=self._api_url)))

    def _authenticate(self) -> str:
        """Return an API token, reusing a cached value when still valid."""
        logger.debug(">>> Entering _authenticate()")
        logger.debug("_authenticate(self=%s): cloud_id → %s", self, cloud_id)
        logger.debug("_authenticate(self=%s): access_type → %s", self, access_type)
        logger.debug("_authenticate(self=%s): access_id → %s", self, access_id)
        logger.warning("_authenticate(self=%s): token → %s", self, token)
        logger.debug("_authenticate(self=%s): body → %s", self, body)
        now = time.monotonic()
        logger.debug("_authenticate(self=%s): now → %s", self, now)
        logger.debug("_authenticate(): now → %s", now)
        if self._cached_token and now < self._token_expiry:
            return self._cached_token

        if self._access_type == "uid":
            token = self._extra["uid_token"]
        elif self._access_type in _CLOUD_AUTH_TYPES:
            body = akeyless.Auth(
                access_id=self._access_id,
                access_type=self._access_type,
                cloud_id=self._get_cloud_id(),
            )
            token = self._client.auth(body).token
        else:
            body = akeyless.Auth(access_id=self._access_id, access_key=self._access_key)
            token = self._client.auth(body).token

        self._cached_token = token
        logger.debug("_authenticate(self=%s): self._cached_token → %s", self, self._cached_token)
        self._token_expiry = now + self._token_ttl
        logger.debug("_authenticate(self=%s): self._token_expiry → %s", self, self._token_expiry)
        logger.debug("<<< Exiting _authenticate()")
        logger.debug("_get_cloud_id(): cid → %s", cid)
        logger.debug("_get_cloud_id(self=%s): cid → %s", self, cid)
        return token

    def _get_cloud_id(self) -> str:
        """Generate a cloud identity token for AWS IAM / GCP / Azure AD auth."""
        logger.debug(">>> Entering _get_cloud_id()")
        try:
            from akeyless_cloud_id import CloudId
        except ImportError:
            logger.error("Exception in _get_cloud_id()", exc_info=True)
            raise ImportError(
                f"`akeyless_cloud_id` is required for {self._access_type} authentication. "
                "Install it with: pip install apache-airflow-providers-akeyless[cloud_id]"
            )
        cid = CloudId()
        if self._access_type == "aws_iam":
            return cid.generate()
        if self._access_type == "gcp":
            return cid.generateGcp(self._extra.get("gcp_audience"))
        if self._access_type == "azure_ad":
            logger.debug("<<< Exiting _get_cloud_id()")
            return cid.generateAzure(self._extra.get("azure_object_id"))
        raise ValueError(f"No cloud-id generator for {self._access_type!r}")

    def _get_secret(self, base_path: str | None, key: str) -> str | None:
        logger.debug(">>> Entering _get_secret(base_path=%s,key=%s)", base_path, key)
        if base_path is None:
            return None
        path = f"{base_path}{self.sep}{key}"
        logger.debug("_get_secret(self=%s,base_path=%s,key=%s): path → %s", self, base_path, key, path)
        try:
            token = self._authenticate()
            logger.warning("_get_secret(self=%s,base_path=%s,key=%s): token → %s", self, base_path, key, token)
            res = self._client.get_secret_value(akeyless.GetSecretValue(names=[path], token=token))
            logger.debug("_get_secret(self=%s,base_path=%s,key=%s): res → %s", self, base_path, key, res)
            return res.get(path)
        except akeyless.ApiException:
            self.log.debug("Secret not found: %s", path)
            logger.debug("<<< Exiting _get_secret(base_path=%s,key=%s)", base_path, key)
            return None

    def _get_team_or_global_secret(
        self, base_path: str | None, team_name: str | None, key: str
    ) -> str | None:
        """Look up a secret with team-scoped path, falling back to global."""
        if base_path is None:
            return None
        multi_team = conf.get("core", "multi_team", fallback=False)
        if multi_team and self.use_team_secrets_path and team_name is not None:
            team_path = f"{base_path}{self.sep}{team_name}"
            response = self._get_secret(team_path, key)
            if response is not None:
                return response
        if multi_team and self.global_secrets_path is not None:
            return self._get_secret(f"{base_path}{self.sep}{self.global_secrets_path}", key)
        return self._get_secret(base_path, key)

    # ------------------------------------------------------------------
    # BaseSecretsBackend interface
    # ------------------------------------------------------------------

    def get_connection(self, conn_id: str, team_name: str | None = None) -> Connection | None:
        """Build a ``Connection`` from an Akeyless secret (URI or JSON dict)."""
        logger.debug(">>> Entering get_connection(conn_id=%s,team_name=%s)", conn_id, team_name)
        from airflow.models.connection import Connection

        raw = self._get_team_or_global_secret(self.connections_path, team_name, conn_id)
        logger.debug("get_connection(self=%s,conn_id=%s,team_name=%s): raw → %s", self, conn_id, team_name, raw)
        logger.debug("get_connection(conn_id=%s,team_name=%s): raw → %s", conn_id, team_name, raw)
        if raw is None:
            return None
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            logger.error("Exception in get_connection(conn_id=%s,team_name=%s)", conn_id, team_name, exc_info=True)
            return Connection(conn_id, uri=raw)
        if isinstance(data, dict):
            uri = data.pop("conn_uri", None)
            logger.debug("get_connection(self=%s,conn_id=%s,team_name=%s): uri → %s", self, conn_id, team_name, uri)
            return Connection(conn_id, uri=uri) if uri else Connection(conn_id, **data)
        logger.debug("<<< Exiting get_connection(conn_id=%s,team_name=%s)", conn_id, team_name)
        return Connection(conn_id, uri=str(data))

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        """Retrieve an Airflow Variable from Akeyless."""
        logger.debug(">>> Entering get_variable(key=%s,team_name=%s)", key, team_name)
        raw = self._get_team_or_global_secret(self.variables_path, team_name, key)
        logger.debug("get_variable(self=%s,key=%s,team_name=%s): raw → %s", self, key, team_name, raw)
        logger.debug("get_variable(key=%s,team_name=%s): raw → %s", key, team_name, raw)
        if raw is None:
            return None
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data.get("value", raw)
        except (json.JSONDecodeError, TypeError):
            logger.error("Exception in get_variable(key=%s,team_name=%s)", key, team_name, exc_info=True)
            pass
        logger.debug("<<< Exiting get_variable(key=%s,team_name=%s)", key, team_name)
        return raw

    def get_config(self, key: str) -> str | None:
        """Retrieve an Airflow Configuration option from Akeyless."""
        logger.debug(">>> Entering get_config(key=%s)", key)
        raw = self._get_secret(self.config_path, key)
        logger.debug("get_config(self=%s,key=%s): raw → %s", self, key, raw)
        logger.debug("get_config(key=%s): raw → %s", key, raw)
        if raw is None:
            return None
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data.get("value", raw)
        except (json.JSONDecodeError, TypeError):
            logger.error("Exception in get_config(key=%s)", key, exc_info=True)
            pass
        logger.debug("<<< Exiting get_config(key=%s)", key)
        return raw
