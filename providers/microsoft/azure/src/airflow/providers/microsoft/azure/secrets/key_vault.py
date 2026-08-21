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
"""
This module contains Azure Key Vault Backend.

.. spelling:word-list::

    Entra
"""

from __future__ import annotations

import logging
import os
import re
from functools import cached_property

from azure.core.exceptions import ResourceNotFoundError
from azure.identity import ClientSecretCredential, DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

from airflow.providers.microsoft.azure.utils import get_sync_default_azure_credential
from airflow.secrets import BaseSecretsBackend
from airflow.utils.log.logging_mixin import LoggingMixin

TEAM_SEP = "--"


class AzureKeyVaultBackend(BaseSecretsBackend, LoggingMixin):
    """
    Retrieves Airflow Connections or Variables from Azure Key Vault secrets.

    The Azure Key Vault can be configured as a secrets backend in the ``airflow.cfg``:

    .. code-block:: ini

        [secrets]
        backend = airflow.providers.microsoft.azure.secrets.key_vault.AzureKeyVaultBackend
        backend_kwargs = {"connections_prefix": "airflow-connections", "vault_url": "<azure_key_vault_uri>"}

    For example, if the secrets prefix is ``airflow-connections-smtp-default``, this would be accessible
    if you provide ``{"connections_prefix": "airflow-connections"}`` and request conn_id ``smtp-default``.
    And if variables prefix is ``airflow-variables-hello``, this would be accessible
    if you provide ``{"variables_prefix": "airflow-variables"}`` and request variable key ``hello``.

    For client authentication, the ``DefaultAzureCredential`` from the Azure Python SDK is used as
    credential provider, which supports service principal, managed identity and user credentials

    For example, to specify a service principal with secret you can set the environment variables
    ``AZURE_TENANT_ID``, ``AZURE_CLIENT_ID`` and ``AZURE_CLIENT_SECRET``.

    .. seealso::
        For more details on client authentication refer to the ``DefaultAzureCredential`` Class reference:
        https://docs.microsoft.com/en-us/python/api/azure-identity/azure.identity.defaultazurecredential?view=azure-python

    :param connections_prefix: Specifies the prefix of the secret to read to get Connections
        If set to None (null), requests for connections will not be sent to Azure Key Vault
    :param variables_prefix: Specifies the prefix of the secret to read to get Variables
        If set to None (null), requests for variables will not be sent to Azure Key Vault
    :param config_prefix: Specifies the prefix of the secret to read to get Variables.
        If set to None (null), requests for configurations will not be sent to Azure Key Vault
    :param vault_url: The URL of an Azure Key Vault to use
    :param sep: separator used to concatenate secret_prefix and secret_id. Default: "-"
    :param tenant_id: The tenant id of an Azure Key Vault to use.
        If not given, it falls back to ``DefaultAzureCredential``
    :param client_id: The client id of an Azure Key Vault to use.
        If not given, it falls back to ``DefaultAzureCredential``
    :param managed_identity_client_id: The client ID of a user-assigned managed identity.
        If provided with `workload_identity_tenant_id`, they'll pass to ``DefaultAzureCredential``.
    :param workload_identity_tenant_id: ID of the application's Microsoft Entra tenant.
        Also called its "directory" ID.
        If provided with `managed_identity_client_id`, they'll pass to ``DefaultAzureCredential``.
    """

    def __init__(
        self,
        connections_prefix: str = "airflow-connections",
        variables_prefix: str = "airflow-variables",
        config_prefix: str = "airflow-config",
        vault_url: str = "",
        sep: str = "-",
        *,
        tenant_id: str = "",
        client_id: str = "",
        client_secret: str = "",
        managed_identity_client_id: str = "",
        workload_identity_tenant_id: str = "",
        **kwargs,
    ) -> None:
        super().__init__()
        self.vault_url = vault_url
        self.connections_prefix: str | None
        if connections_prefix:
            self.connections_prefix = connections_prefix.rstrip(sep)
        else:
            self.connections_prefix = connections_prefix
        self.variables_prefix: str | None
        if variables_prefix:
            self.variables_prefix = variables_prefix.rstrip(sep)
        else:
            self.variables_prefix = variables_prefix
        self.config_prefix: str | None
        if config_prefix:
            self.config_prefix = config_prefix.rstrip(sep)
        else:
            self.config_prefix = config_prefix

        logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")
        try:
            logger.setLevel(os.environ.get("AZURE_HTTP_LOGGING_LEVEL", logging.WARNING))
        except ValueError:
            logger.setLevel(logging.WARNING)

        self.sep = sep
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.managed_identity_client_id = managed_identity_client_id
        self.workload_identity_tenant_id = workload_identity_tenant_id
        self.kwargs = kwargs

    @cached_property
    def client(self) -> SecretClient:
        """Create a Azure Key Vault client."""
        logger.debug(">>> Entering client()")
        logger.debug("client(self=%s): workload_identity_tenant_id → %s", self, workload_identity_tenant_id)
        logger.debug("client(self=%s): managed_identity_client_id → %s", self, managed_identity_client_id)
        logger.debug("client(self=%s): credential → %s", self, credential)
        credential: ClientSecretCredential | DefaultAzureCredential
        if all([self.tenant_id, self.client_id, self.client_secret]):
            credential = ClientSecretCredential(self.tenant_id, self.client_id, self.client_secret)
        else:
            credential = get_sync_default_azure_credential(
                managed_identity_client_id=self.managed_identity_client_id,
                workload_identity_tenant_id=self.workload_identity_tenant_id,
            )
        client = SecretClient(vault_url=self.vault_url, credential=credential, **self.kwargs)
        logger.debug("client(self=%s): client → %s", self, client)
        logger.debug("client(): client → %s", client)
        logger.debug("<<< Exiting client()")
        return client

    def get_conn_value(self, conn_id: str, team_name: str | None = None) -> str | None:
        """
        Get a serialized representation of Airflow Connection from an Azure Key Vault secret.

        :param conn_id: The Airflow connection id to retrieve
        :param team_name: Team name associated to the task trying to access the connection (if any)
        """
        logger.debug(">>> Entering get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        if self.connections_prefix is None:
            return None

        if self._is_team_specific_accessed_as_global(conn_id, team_name):
            return None

        logger.debug("<<< Exiting get_conn_value(conn_id=%s,team_name=%s)", conn_id, team_name)
        return self._get_secret(self.connections_prefix, conn_id, team_name=team_name)

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        """
        Get an Airflow Variable from an Azure Key Vault secret.

        :param key: Variable Key
        :param team_name: Team name associated to the task trying to access the variable (if any)
        :return: Variable Value
        """
        logger.debug(">>> Entering get_variable(key=%s,team_name=%s)", key, team_name)
        if self.variables_prefix is None:
            return None

        if self._is_team_specific_accessed_as_global(key, team_name):
            return None

        logger.debug("<<< Exiting get_variable(key=%s,team_name=%s)", key, team_name)
        return self._get_secret(self.variables_prefix, key, team_name=team_name)

    def get_config(self, key: str) -> str | None:
        """
        Get Airflow Configuration.

        :param key: Configuration Option Key
        :return: Configuration Option Value
        """
        logger.debug(">>> Entering get_config(key=%s)", key)
        if self.config_prefix is None:
            return None

        logger.debug("<<< Exiting get_config(key=%s)", key)
        return self._get_secret(self.config_prefix, key)

    @staticmethod
    def build_path(path_prefix: str, secret_id: str, sep: str = "-") -> str:
        """
        Given a path_prefix and secret_id, build a valid secret name for the Azure Key Vault Backend.

        Also replaces underscore in the path with dashes to support easy switching between
        environment variables, so ``connection_default`` becomes ``connection-default``.

        :param path_prefix: The path prefix of the secret to retrieve
        :param secret_id: Name of the secret
        :param sep: Separator used to concatenate path_prefix and secret_id
        """
        logger.debug(">>> Entering build_path(path_prefix=%s,secret_id=<redacted>,sep=%s)", path_prefix, sep)
        # When an empty prefix is given, do not add a separator to the secret name
        if path_prefix == "":
            path = f"{secret_id}"
            logger.debug("build_path(path_prefix=%s,secret_id=<redacted>,sep=%s): path → %s", path_prefix, sep, path)
        else:
            path = f"{path_prefix}{sep}{secret_id}"
        logger.debug("<<< Exiting build_path(path_prefix=%s,secret_id=<redacted>,sep=%s)", path_prefix, sep)
        return path.replace("_", sep)

    def _build_team_secret_name(self, path_prefix: str, team_name: str, secret_id: str) -> str:
        """Build a team-scoped secret name using a dedicated separator before the secret id."""
        logger.debug(">>> Entering _build_team_secret_name(path_prefix=%s,team_name=%s,secret_id=<redacted>)", path_prefix, team_name)
        team_prefix = self.build_path(path_prefix, team_name, self.sep)
        logger.debug("_build_team_secret_name(self=%s,path_prefix=%s,team_name=%s,secret_id=<redacted>): team_prefix → %s", self, path_prefix, team_name, team_prefix)
        logger.debug("_build_team_secret_name(path_prefix=%s,team_name=%s,secret_id=<redacted>): team_prefix → %s", path_prefix, team_name, team_prefix)
        normalized_secret_id = secret_id.replace("_", self.sep)
        logger.debug("_build_team_secret_name(path_prefix=%s,team_name=%s,secret_id=<redacted>): normalized_secret_id → <redacted>", path_prefix, team_name)
        logger.debug("_build_team_secret_name(self=%s,path_prefix=%s,team_name=%s,secret_id=<redacted>): normalized_secret_id → %s", self, path_prefix, team_name, normalized_secret_id)
        logger.debug("<<< Exiting _build_team_secret_name(path_prefix=%s,team_name=%s,secret_id=<redacted>)", path_prefix, team_name)
        return f"{team_prefix}{TEAM_SEP}{normalized_secret_id}"

    def _is_team_specific_accessed_as_global(self, secret_id: str, team_name: str | None = None) -> bool:
        normalized_secret_id = self.build_path("", secret_id, self.sep)
        logger.debug(">>> Entering _is_team_specific_accessed_as_global(secret_id=<redacted>,team_name=%s)", team_name)
        logger.debug("_is_team_specific_accessed_as_global(self=%s,secret_id=<redacted>,team_name=%s): normalized_secret_id → %s", self, team_name, normalized_secret_id)
        logger.debug("_is_team_specific_accessed_as_global(secret_id=<redacted>,team_name=%s): normalized_secret_id → <redacted>", team_name)
        logger.debug("<<< Exiting _is_team_specific_accessed_as_global(secret_id=<redacted>,team_name=%s)", team_name)
        return team_name is None and bool(re.fullmatch(rf".+{re.escape(TEAM_SEP)}.+", normalized_secret_id))

    def _get_secret(self, path_prefix: str, secret_id: str, team_name: str | None = None) -> str | None:
        """
        Get an Azure Key Vault secret value.

        :param path_prefix: Prefix for the Path to get Secret
        :param secret_id: Secret Key
        """
        logger.debug(">>> Entering _get_secret(path_prefix=%s,secret_id=<redacted>,team_name=%s)", path_prefix, team_name)
        logger.debug("_get_secret(self=%s,path_prefix=%s,secret_id=<redacted>,team_name=%s): team_secret → %s", self, path_prefix, team_name, team_secret)
        if team_name:
            team_secret = self._get_secret_value(
                path_prefix, self._build_team_secret_name("", team_name, secret_id)
            )
            if team_secret is not None:
                return team_secret

        logger.debug("<<< Exiting _get_secret(path_prefix=%s,secret_id=<redacted>,team_name=%s)", path_prefix, team_name)
        return self._get_secret_value(path_prefix, secret_id)

    def _get_secret_value(self, path_prefix: str, secret_id: str) -> str | None:
        """Get an Azure Key Vault secret value for the given prefix and key."""
        logger.debug(">>> Entering _get_secret_value(path_prefix=%s,secret_id=<redacted>)", path_prefix)
        name = self.build_path(path_prefix, secret_id, self.sep)
        logger.debug("_get_secret_value(self=%s,path_prefix=%s,secret_id=<redacted>): name → %s", self, path_prefix, name)
        # Azure Key Vault secret names must be 1-127 characters, containing only 0-9, a-z, A-Z, and -.
        # https://learn.microsoft.com/en-us/azure/key-vault/general/about-keys-secrets-certificates#object-identifiers
        if not re.fullmatch(r"[0-9a-zA-Z-]{1,127}", name):
            self.log.warning(
                "Secret name %r is not valid. "
                "Azure Key Vault secret names must be 1-127 characters long "
                "and contain only alphanumeric characters and dashes.",
                name,
            )
            return None
        try:
            secret = self.client.get_secret(name=name)
            logger.warning("_get_secret_value(self=%s,path_prefix=%s,secret_id=<redacted>): secret → %s", self, path_prefix, secret)
            return secret.value
        except ResourceNotFoundError as ex:
            self.log.debug("Secret %s not found: %s", name, ex)
            logger.debug("<<< Exiting _get_secret_value(path_prefix=%s,secret_id=<redacted>)", path_prefix)
            return None
