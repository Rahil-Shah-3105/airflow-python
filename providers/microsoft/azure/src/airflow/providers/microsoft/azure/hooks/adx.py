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
"""
This module contains Azure Data Explorer hook.

.. spelling:word-list::

    KustoResponseDataSet
    kusto
"""

from __future__ import annotations

import warnings
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

from azure.kusto.data import ClientRequestProperties, KustoClient, KustoConnectionStringBuilder
from azure.kusto.data.exceptions import KustoServiceError

from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.microsoft.azure.utils import (
    add_managed_identity_connection_widgets,
    get_sync_default_azure_credential,
)

if TYPE_CHECKING:
    from azure.kusto.data.response import KustoResponseDataSet
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class AzureDataExplorerHook(BaseHook):
    """
    Interact with Azure Data Explorer (Kusto).

    **Cluster**:

    Azure Data Explorer cluster is specified by a URL, for example: "https://help.kusto.windows.net".
    The parameter must be provided through the Data Explorer Cluster URL connection detail.

    **Tenant ID**:

    To learn about tenants refer to: https://docs.microsoft.com/en-us/onedrive/find-your-office-365-tenant-id

    **Authentication methods**:

    Available authentication methods are:

      - AAD_APP: Authentication with AAD application certificate. A Tenant ID is required when using this
        method. Provide application ID and application key through Username and Password parameters.

      - AAD_APP_CERT: Authentication with AAD application certificate. Tenant ID, Application PEM Certificate,
        and Application Certificate Thumbprint are required when using this method.

      - AAD_CREDS: Authentication with AAD username and password. A Tenant ID is required when using this
        method. Username and Password parameters are used for authentication with AAD.

      - AAD_DEVICE: Authenticate with AAD device code. Please note that if you choose this option, you'll need
        to authenticate for every new instance that is initialized. It is highly recommended to create one
        instance and use it for all queries.

    :param azure_data_explorer_conn_id: Reference to the
        :ref:`Azure Data Explorer connection<howto/connection:azure_data_explorer>`.
    """

    conn_name_attr = "azure_data_explorer_conn_id"
    default_conn_name = "azure_data_explorer_default"
    conn_type = "azure_data_explorer"
    hook_name = "Azure Data Explorer"

    @classmethod
    @add_managed_identity_connection_widgets
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        from flask_appbuilder.fieldwidgets import BS3PasswordFieldWidget, BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import PasswordField, StringField

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "tenant": StringField(lazy_gettext("Tenant ID"), widget=BS3TextFieldWidget()),
            "auth_method": StringField(lazy_gettext("Authentication Method"), widget=BS3TextFieldWidget()),
            "certificate": PasswordField(
                lazy_gettext("Application PEM Certificate"), widget=BS3PasswordFieldWidget()
            ),
            "thumbprint": PasswordField(
                lazy_gettext("Application Certificate Thumbprint"), widget=BS3PasswordFieldWidget()
            ),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "port", "extra"],
            "relabeling": {
                "login": "Username",
                "host": "Data Explorer Cluster URL",
            },
            "placeholders": {
                "login": "Varies with authentication method",
                "password": "Varies with authentication method",
                "auth_method": "AAD_APP/AAD_APP_CERT/AAD_CREDS/AAD_DEVICE/AZURE_TOKEN_CRED",
                "tenant": "Used with AAD_APP/AAD_APP_CERT/AAD_CREDS",
                "certificate": "Used with AAD_APP_CERT",
                "thumbprint": "Used with AAD_APP_CERT",
            },
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def __init__(self, azure_data_explorer_conn_id: str = default_conn_name) -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(azure_data_explorer_conn_id=%s)", azure_data_explorer_conn_id)
        logger.debug("<<< Exiting __init__(azure_data_explorer_conn_id=%s)", azure_data_explorer_conn_id)
        self.conn_id = azure_data_explorer_conn_id
        logger.debug("__init__(self=%s,azure_data_explorer_conn_id=%s): self.conn_id → %s", self, azure_data_explorer_conn_id, self.conn_id)

    @cached_property
    def connection(self) -> KustoClient:
        """Return a KustoClient object (cached)."""
        logger.debug(">>> Entering connection()")
        logger.debug("<<< Exiting connection()")
        return self.get_conn()

    def get_conn(self) -> KustoClient:
        """Return a KustoClient object."""
        logger.debug(">>> Entering get_conn()")
        conn = self.get_connection(self.conn_id)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_conn(): conn → %s", conn)
        extras = conn.extra_dejson
        logger.debug("get_conn(self=%s): extras → %s", self, extras)
        cluster = conn.host
        logger.debug("get_conn(self=%s): cluster → %s", self, cluster)
        if not cluster:
            raise AirflowException("Host connection option is required")
            logger.debug("<<< Exiting get_conn()")

        def warn_if_collison(key, backcompat_key):
            logger.debug(">>> Entering warn_if_collison(key=%s,backcompat_key=%s)", key, backcompat_key)
            logger.debug("warn_if_collison(key=%s,backcompat_key=%s): stacklevel → %s", key, backcompat_key, stacklevel)
            if backcompat_key in extras:
                warnings.warn(
                    f"Conflicting params `{key}` and `{backcompat_key}` found in extras for conn "
                    f"{self.conn_id}. Using value for `{key}`.  Please ensure this is the correct value "
                    f"and remove the backcompat key `{backcompat_key}`.",
                    UserWarning,
                    stacklevel=2,
                )
                logger.debug("<<< Exiting warn_if_collison(key=%s,backcompat_key=%s)", key, backcompat_key)

        def get_required_param(name: str) -> str:
            """
            Extract required parameter value from connection, raise exception if not found.

            Warns if both ``foo`` and ``extra__azure_data_explorer__foo`` found in conn extra.

            Prefers unprefixed field.
            """
            logger.debug(">>> Entering get_required_param(name=%s)", name)
            backcompat_prefix = "extra__azure_data_explorer__"
            logger.debug("get_required_param(name=%s): backcompat_prefix → %s", name, backcompat_prefix)
            backcompat_key = f"{backcompat_prefix}{name}"
            logger.debug("get_required_param(name=%s): backcompat_key → %s", name, backcompat_key)
            value = extras.get(name)
            logger.debug("get_required_param(name=%s): value → %s", name, value)
            if value:
                warn_if_collison(name, backcompat_key)
            if not value:
                raise AirflowException(f"Required connection parameter is missing: `{name}`")
            logger.debug("<<< Exiting get_required_param(name=%s)", name)
            return value

        auth_method = get_required_param("auth_method")

        if auth_method == "AAD_APP":
            tenant = get_required_param("tenant")
            kcsb = KustoConnectionStringBuilder.with_aad_application_key_authentication(
                cluster, cast("str", conn.login), cast("str", conn.password), tenant
            )
        elif auth_method == "AAD_APP_CERT":
            certificate = get_required_param("certificate")
            thumbprint = get_required_param("thumbprint")
            tenant = get_required_param("tenant")
            kcsb = KustoConnectionStringBuilder.with_aad_application_certificate_authentication(
                cluster,
                cast("str", conn.login),
                certificate,
                thumbprint,
                tenant,
            )
        elif auth_method == "AAD_CREDS":
            tenant = get_required_param("tenant")
            kcsb = KustoConnectionStringBuilder.with_aad_user_password_authentication(
                cluster, cast("str", conn.login), cast("str", conn.password), tenant
            )
        elif auth_method == "AAD_DEVICE":
            kcsb = KustoConnectionStringBuilder.with_aad_device_authentication(cluster)
        elif auth_method == "AZURE_TOKEN_CRED":
            managed_identity_client_id = conn.extra_dejson.get("managed_identity_client_id")
            workload_identity_tenant_id = conn.extra_dejson.get("workload_identity_tenant_id")
            credential = get_sync_default_azure_credential(
                managed_identity_client_id=managed_identity_client_id,
                workload_identity_tenant_id=workload_identity_tenant_id,
            )
            kcsb = KustoConnectionStringBuilder.with_azure_token_credential(
                connection_string=cluster,
                credential=credential,
            )
        else:
            raise AirflowException(f"Unknown authentication method: {auth_method}")

        return KustoClient(kcsb)

    def run_query(self, query: str, database: str, options: dict | None = None) -> KustoResponseDataSet:
        """
        Run KQL query using provided configuration, and return KustoResponseDataSet instance.

        See: azure.kusto.data.response.KustoResponseDataSet
        If query is unsuccessful AirflowException is raised.

        :param query: KQL query to run
        :param database: Database to run the query on.
        :param options: Optional query options. See:
           https://docs.microsoft.com/en-us/azure/kusto/api/netfx/request-properties#list-of-clientrequestproperties
        :return: dict
        """
        logger.debug(">>> Entering run_query(query=%s,database=%s,options=%s)", database, options)
        properties = ClientRequestProperties()
        logger.debug("run_query(self=%s,query=%s,database=%s,options=%s): properties → %s", self, database, options, properties)
        logger.debug("run_query(query=%s,database=%s,options=%s): properties → %s", database, options, properties)
        if options:
            for k, v in options.items():
                properties.set_option(k, v)
        try:
            logger.debug("<<< Exiting run_query(query=%s,database=%s,options=%s)", database, options)
            return self.connection.execute(database, query, properties=properties)
        except KustoServiceError as error:
            logger.error("Exception in run_query(query=%s,database=%s,options=%s): %s", database, options, str(error), exc_info=True)
            raise AirflowException(f"Error running Kusto query: {error}")
