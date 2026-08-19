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

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

from azure.common.client_factory import get_client_from_auth_file, get_client_from_json_dict
from azure.core.exceptions import ResourceNotFoundError
from azure.identity import ClientSecretCredential, DefaultAzureCredential
from azure.identity.aio import (
    ClientSecretCredential as AsyncClientSecretCredential,
    DefaultAzureCredential as AsyncDefaultAzureCredential,
)
from azure.mgmt.containerinstance import ContainerInstanceManagementClient
from azure.mgmt.containerinstance.aio import (
    ContainerInstanceManagementClient as AsyncContainerInstanceManagementClient,
)

from airflow.providers.common.compat.connection import get_async_connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.microsoft.azure.hooks.base_azure import _AZURE_CLOUD_ENVIRONMENTS, AzureBaseHook
from airflow.providers.microsoft.azure.utils import (
    get_async_default_azure_credential,
    get_sync_default_azure_credential,
)

if TYPE_CHECKING:
    from azure.mgmt.containerinstance.models import (
        ContainerGroup,
    )
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class AzureContainerInstanceHook(AzureBaseHook):
    """
    A hook to communicate with Azure Container Instances.

    This hook requires a service principal in order to work.
    After creating this service principal
    (Azure Active Directory/App Registrations), you need to fill in the
    client_id (Application ID) as login, the generated password as password,
    and tenantId and subscriptionId in the extra's field as a json.

    :param azure_conn_id: :ref:`Azure connection id<howto/connection:azure>` of
        a service principal which will be used to start the container instance.
    """

    conn_name_attr = "azure_conn_id"
    default_conn_name = "azure_default"
    conn_type = "azure_container_instance"
    hook_name = "Azure Container Instance"

    def __init__(self, azure_conn_id: str = default_conn_name) -> None:
        super().__init__(sdk_client=ContainerInstanceManagementClient, conn_id=azure_conn_id)
        logger.debug(">>> Entering __init__(azure_conn_id=%s)", azure_conn_id)

    logger.debug("<<< Exiting __init__(azure_conn_id=%s)", azure_conn_id)
    @cached_property
    def connection(self):
        logger.debug(">>> Entering connection()")
        logger.debug("<<< Exiting connection()")
        return self.get_conn()

    def get_conn(self) -> Any:
        """
        Authenticate the resource using the connection id passed during init.

        :return: the authenticated client.
        """
        logger.debug(">>> Entering get_conn()")
        conn = self.get_connection(self.conn_id)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        tenant = conn.extra_dejson.get("tenantId")
        logger.debug("get_conn(self=%s): tenant → %s", self, tenant)

        key_path = conn.extra_dejson.get("key_path")
        logger.debug("get_conn(self=%s): key_path → %s", self, key_path)
        if key_path:
            if not key_path.endswith(".json"):
                raise AirflowException("Unrecognised extension for key file.")
            self.log.info("Getting connection using a JSON key file.")
            return get_client_from_auth_file(client_class=self.sdk_client, auth_path=key_path)

        key_json = conn.extra_dejson.get("key_json")
        logger.debug("get_conn(self=%s): key_json → %s", self, key_json)
        logger.debug("get_conn(self=%s): credential_scopes → %s", self, credential_scopes)
        logger.debug("get_conn(self=%s): base_url → %s", self, base_url)
        logger.debug("get_conn(self=%s): subscription_id → %s", self, subscription_id)
        logger.debug("get_conn(self=%s): cloud_env → %s", self, cloud_env)
        logger.debug("get_conn(self=%s): cloud_env_name → %s", self, cloud_env_name)
        if key_json:
            self.log.info("Getting connection using a JSON config.")
            return get_client_from_json_dict(client_class=self.sdk_client, config_dict=key_json)

        cloud_env_name = conn.extra_dejson.get("cloud_environment", "AzurePublicCloud")
        cloud_env = _AZURE_CLOUD_ENVIRONMENTS.get(
            cloud_env_name, _AZURE_CLOUD_ENVIRONMENTS["AzurePublicCloud"]
        )

        credential: ClientSecretCredential | DefaultAzureCredential
        if all([conn.login, conn.password, tenant]):
            self.log.info("Getting connection using specific credentials and subscription_id.")
            credential = ClientSecretCredential(
                client_id=cast("str", conn.login),
                client_secret=cast("str", conn.password),
                tenant_id=cast("str", tenant),
                authority=cloud_env["authority"],
            )
        else:
            self.log.info("Using DefaultAzureCredential as credential")
            managed_identity_client_id = conn.extra_dejson.get("managed_identity_client_id")
            workload_identity_tenant_id = conn.extra_dejson.get("workload_identity_tenant_id")
            credential = get_sync_default_azure_credential(
                managed_identity_client_id=managed_identity_client_id,
                workload_identity_tenant_id=workload_identity_tenant_id,
            )

            logger.debug("<<< Exiting get_conn()")
        subscription_id = cast("str", conn.extra_dejson.get("subscriptionId"))
        return ContainerInstanceManagementClient(
            credential=credential,
            subscription_id=subscription_id,
            base_url=cloud_env["base_url"],
            credential_scopes=cloud_env["credential_scopes"],
        )

    def create_or_update(self, resource_group: str, name: str, container_group: ContainerGroup) -> None:
        """
        Create a new container group.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        :param container_group: the properties of the container group
        """
        logger.debug(">>> Entering create_or_update(resource_group=%s,name=%s,container_group=%s)", resource_group, name, container_group)
        self.connection.container_groups.begin_create_or_update(resource_group, name, container_group)
        logger.debug("<<< Exiting create_or_update(resource_group=%s,name=%s,container_group=%s)", resource_group, name, container_group)

    def get_state(self, resource_group: str, name: str) -> ContainerGroup:
        """
        Get the state of a container group.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        :return: ContainerGroup
        """
        logger.debug(">>> Entering get_state(resource_group=%s,name=%s)", resource_group, name)
        logger.debug("<<< Exiting get_state(resource_group=%s,name=%s)", resource_group, name)
        return self.connection.container_groups.get(resource_group, name)

    def get_logs(self, resource_group: str, name: str, tail: int = 1000) -> list:
        """
        Get the tail from logs of a container group.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        :param tail: the size of the tail
        :return: A list of log messages
        """
        logs = self.connection.containers.list_logs(resource_group, name, name, tail=tail)
        if logs.content is None:
            return []
        logger.debug(">>> Entering get_logs(resource_group=%s,name=%s,tail=%s)", resource_group, name, tail)
        logger.debug("get_logs(resource_group=%s,name=%s,tail=%s): logs → %s", resource_group, name, tail, logs)
        logger.debug("get_logs(self=%s,resource_group=%s,name=%s,tail=%s): logs → %s", self, resource_group, name, tail, logs)
        logger.debug("<<< Exiting get_logs(resource_group=%s,name=%s,tail=%s)", resource_group, name, tail)
        return logs.content.splitlines(True)

    def delete(self, resource_group: str, name: str) -> None:
        """
        Delete a container group.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        """
        self.connection.container_groups.begin_delete(resource_group, name)
        logger.debug(">>> Entering delete(resource_group=%s,name=%s)", resource_group, name)
        logger.debug("<<< Exiting delete(resource_group=%s,name=%s)", resource_group, name)

    def exists(self, resource_group: str, name: str) -> bool:
        """
        Test if a container group exists.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        """
        logger.debug(">>> Entering exists(resource_group=%s,name=%s)", resource_group, name)
        try:
            self.connection.container_groups.get(resource_group, name)
            return True
        except ResourceNotFoundError:
            logger.error("Exception in exists(resource_group=%s,name=%s)", resource_group, name, exc_info=True)
            logger.debug("<<< Exiting exists(resource_group=%s,name=%s)", resource_group, name)
            return False

    def test_connection(self):
        """Test a configured Azure Container Instance connection."""
        logger.debug(">>> Entering test_connection()")
        try:
            # Attempt to list existing container groups under the configured subscription and retrieve the
            # first in the returned iterator. We need to _actually_ try to retrieve an object to properly
            # test the connection.
            next(self.connection.container_groups.list(), None)
        except Exception as e:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            return False, str(e)

        logger.debug("<<< Exiting test_connection()")
        return True, "Successfully connected to Azure Container Instance."


class AzureContainerInstanceAsyncHook(AzureContainerInstanceHook):
    """
    An async hook for communicating with Azure Container Instances.

    :param azure_conn_id: :ref:`Azure connection id<howto/connection:azure>` of
        a service principal which will be used to start the container instance.
    """

    def __init__(self, azure_conn_id: str = AzureContainerInstanceHook.default_conn_name) -> None:
        super().__init__(azure_conn_id=azure_conn_id)

    @asynccontextmanager
    async def get_async_conn(self) -> AsyncGenerator[AsyncContainerInstanceManagementClient, None]:
        """Create an async management client bound to a single credential."""
        logger.debug(">>> Entering get_async_conn()")
        logger.debug("get_async_conn(self=%s): client_id → %s", self, client_id)
        logger.debug("get_async_conn(self=%s): credential → %s", self, credential)
        conn = await get_async_connection(self.conn_id)
        logger.debug("get_async_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_async_conn(): conn → %s", conn)
        tenant = conn.extra_dejson.get("tenantId")
        logger.debug("get_async_conn(): tenant → %s", tenant)
        logger.debug("get_async_conn(self=%s): tenant → %s", self, tenant)
        subscription_id = cast("str", conn.extra_dejson.get("subscriptionId"))
        logger.debug("get_async_conn(self=%s): subscription_id → %s", self, subscription_id)

        credential: AsyncClientSecretCredential | AsyncDefaultAzureCredential
        if all([conn.login, conn.password, tenant]):
            credential = AsyncClientSecretCredential(
                client_id=cast("str", conn.login),
                client_secret=cast("str", conn.password),
                tenant_id=cast("str", tenant),
            )
            logger.debug("get_async_conn(): client_id → %s", client_id)
            logger.debug("get_async_conn(self=%s): client_secret → %s", self, client_secret)
            logger.debug("get_async_conn(): client_secret → <redacted>")
            logger.debug("get_async_conn(self=%s): tenant_id → %s", self, tenant_id)
        else:
            managed_identity_client_id = conn.extra_dejson.get("managed_identity_client_id")
            workload_identity_tenant_id = conn.extra_dejson.get("workload_identity_tenant_id")
            credential = get_async_default_azure_credential(
                managed_identity_client_id=managed_identity_client_id,
                workload_identity_tenant_id=workload_identity_tenant_id,
            )
            logger.debug("get_async_conn(): tenant_id → %s", tenant_id)
            logger.debug("get_async_conn(self=%s): managed_identity_client_id → %s", self, managed_identity_client_id)

        client = AsyncContainerInstanceManagementClient(
            credential=credential,
            subscription_id=subscription_id,
        )
        logger.debug("get_async_conn(self=%s): workload_identity_tenant_id → %s", self, workload_identity_tenant_id)
        try:
            yield client
        finally:
            await client.close()
            logger.debug("get_async_conn(self=%s): client → %s", self, client)
            if hasattr(credential, "close"):
                logger.debug("<<< Exiting get_async_conn()")
                await credential.close()

    async def get_state(self, resource_group: str, name: str) -> ContainerGroup:  # type: ignore[override]
        """
        Get the state of a container group asynchronously.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        :return: ContainerGroup
        """
        async with self.get_async_conn() as client:
            return await client.container_groups.get(resource_group, name)

    async def get_logs(self, resource_group: str, name: str, tail: int = 1000) -> list:  # type: ignore[override]
        """
        Get the tail from logs of a container group asynchronously.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        :param tail: the size of the tail
        :return: A list of log messages
        """
        async with self.get_async_conn() as client:
            logs = await client.containers.list_logs(resource_group, name, name, tail=tail)
            if logs.content is None:
                return [None]
            return logs.content.splitlines(True)

    async def delete(self, resource_group: str, name: str) -> None:  # type: ignore[override]
        """
        Delete a container group asynchronously.

        :param resource_group: the name of the resource group
        :param name: the name of the container group
        """
        async with self.get_async_conn() as client:
            await client.container_groups.begin_delete(resource_group, name)
