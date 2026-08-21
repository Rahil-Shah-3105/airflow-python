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
This module contains integration with Azure CosmosDB.

AzureCosmosDBHook communicates via the Azure Cosmos library. Make sure that a
Airflow connection of type `azure_cosmos` exists. Authorization can be done by supplying a
login (=Endpoint uri), password (=secret key) and extra fields database_name and collection_name to specify
the default database and collection to use (see connection `azure_cosmos_default` for an example).
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

from azure.cosmos import PartitionKey
from azure.cosmos.cosmos_client import CosmosClient
from azure.cosmos.exceptions import CosmosHttpResponseError
from azure.mgmt.cosmosdb import CosmosDBManagementClient

from airflow.exceptions import AirflowBadRequest
from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.microsoft.azure.utils import (
    add_managed_identity_connection_widgets,
    get_field,
    get_sync_default_azure_credential,
)
import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")

if TYPE_CHECKING:
    PartitionKeyType = str | list[str]


class AzureCosmosDBHook(BaseHook):
    """
    Interact with Azure CosmosDB.

    login should be the endpoint uri, password should be the master key
    optionally, you can use the following extras to default these values
    {"database_name": "<DATABASE_NAME>", "collection_name": "COLLECTION_NAME"}.

    :param azure_cosmos_conn_id: Reference to the
        :ref:`Azure CosmosDB connection<howto/connection:azure_cosmos>`.
    """

    conn_name_attr = "azure_cosmos_conn_id"
    default_conn_name = "azure_cosmos_default"
    conn_type = "azure_cosmos"
    hook_name = "Azure CosmosDB"

    @classmethod
    @add_managed_identity_connection_widgets
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        from flask_appbuilder.fieldwidgets import BS3TextFieldWidget
        from flask_babel import lazy_gettext
        logger.debug("get_connection_form_widgets(cls=%s): widget → %s", cls, widget)
        from wtforms import StringField

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "database_name": StringField(
                lazy_gettext("Cosmos Database Name (optional)"), widget=BS3TextFieldWidget()
            ),
            "collection_name": StringField(
                lazy_gettext("Cosmos Collection Name (optional)"), widget=BS3TextFieldWidget()
            ),
            "subscription_id": StringField(
                lazy_gettext("Subscription ID (optional)"),
                widget=BS3TextFieldWidget(),
            ),
            "resource_group_name": StringField(
                lazy_gettext("Resource Group Name (optional)"),
                widget=BS3TextFieldWidget(),
            ),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "port", "host", "extra"],
            "relabeling": {
                "login": "Cosmos Endpoint URI",
                "password": "Cosmos Master Key Token",
            },
            "placeholders": {
                "login": "endpoint uri",
                "password": "master key (not needed for Azure AD authentication)",
                "database_name": "database name",
                "collection_name": "collection name",
                "subscription_id": "Subscription ID (required for Azure AD authentication)",
                "resource_group_name": "Resource Group Name (required for Azure AD authentication)",
            },
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def __init__(self, azure_cosmos_conn_id: str = default_conn_name) -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(azure_cosmos_conn_id=%s)", azure_cosmos_conn_id)
        self.conn_id = azure_cosmos_conn_id
        logger.debug("__init__(self=%s,azure_cosmos_conn_id=%s): self.conn_id → %s", self, azure_cosmos_conn_id, self.conn_id)
        logger.debug("__init__(azure_cosmos_conn_id=%s): self.default_database_name → %s", azure_cosmos_conn_id, self.default_database_name)
        logger.debug("__init__(self=%s,azure_cosmos_conn_id=%s): self.default_database_name → %s", self, azure_cosmos_conn_id, self.default_database_name)
        logger.debug("__init__(self=%s,azure_cosmos_conn_id=%s): self.default_collection_name → %s", self, azure_cosmos_conn_id, self.default_collection_name)
        logger.debug("__init__(self=%s,azure_cosmos_conn_id=%s): self.default_partition_key → %s", self, azure_cosmos_conn_id, self.default_partition_key)
        self._conn: CosmosClient | None = None
        logger.debug("<<< Exiting __init__(azure_cosmos_conn_id=%s)", azure_cosmos_conn_id)

        self.default_database_name = None
        self.default_collection_name = None
        self.default_partition_key = None

    def _get_field(self, extras, name):
        logger.debug(">>> Entering _get_field(extras=%s,name=%s)", extras, name)
        logger.debug("_get_field(self=%s,extras=%s,name=%s): conn_id → %s", self, extras, name, conn_id)
        logger.debug("<<< Exiting _get_field(extras=%s,name=%s)", extras, name)
        return get_field(
            conn_id=self.conn_id,
            conn_type=self.conn_type,
            extras=extras,
            field_name=name,
        )

    def get_conn(self) -> CosmosClient:
        """Return a cosmos db client."""
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): endpoint_uri → %s", endpoint_uri)
        logger.debug("get_conn(): conn → %s", conn)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        logger.debug("get_conn(self=%s): extras → %s", self, extras)
        logger.debug("get_conn(self=%s): endpoint_uri → %s", self, endpoint_uri)
        if not self._conn:
            conn = self.get_connection(self.conn_id)
            extras = conn.extra_dejson
            endpoint_uri = conn.login
            endpoint_uri = cast("str", endpoint_uri)
            resource_group_name = self._get_field(extras, "resource_group_name")

            logger.debug("get_conn(self=%s): resource_group_name → %s", self, resource_group_name)
            logger.debug("get_conn(): resource_group_name → %s", resource_group_name)
            logger.debug("get_conn(self=%s): master_key → %s", self, master_key)
            logger.debug("get_conn(): master_key → %s", master_key)
            logger.debug("get_conn(self=%s): managed_identity_client_id → %s", self, managed_identity_client_id)
            logger.debug("get_conn(self=%s): workload_identity_tenant_id → %s", self, workload_identity_tenant_id)
            logger.debug("get_conn(self=%s): subscritption_id → %s", self, subscritption_id)
            if conn.password:
                master_key = conn.password
            elif resource_group_name:
                managed_identity_client_id = self._get_field(extras, "managed_identity_client_id")
                workload_identity_tenant_id = self._get_field(extras, "workload_identity_tenant_id")
                subscritption_id = self._get_field(extras, "subscription_id")
                credential = get_sync_default_azure_credential(
                    managed_identity_client_id=managed_identity_client_id,
                    workload_identity_tenant_id=workload_identity_tenant_id,
                )
                logger.debug("get_conn(): subscritption_id → %s", subscritption_id)
                management_client = CosmosDBManagementClient(
                    credential=credential,
                    subscription_id=subscritption_id,
                )
                logger.debug("get_conn(self=%s): credential → %s", self, credential)
                conn.login = cast("str", conn.login)
                database_account = urlparse(conn.login).netloc.split(".")[0]
                database_account_keys = management_client.database_accounts.list_keys(
                    resource_group_name, database_account
                )
                logger.debug("get_conn(self=%s): management_client → %s", self, management_client)
                master_key = cast("str", database_account_keys.primary_master_key)
            else:
                logger.debug("get_conn(self=%s): subscription_id → %s", self, subscription_id)
                logger.debug("get_conn(self=%s): database_account → %s", self, database_account)
                logger.debug("get_conn(): database_account → %s", database_account)
                logger.debug("get_conn(self=%s): database_account_keys → %s", self, database_account_keys)
                logger.debug("get_conn(): database_account_keys → %s", database_account_keys)
                raise AirflowException("Either password or resource_group_name is required")

            self.default_database_name = self._get_field(extras, "database_name")
            self.default_collection_name = self._get_field(extras, "collection_name")
            self.default_partition_key = self._get_field(extras, "partition_key")

            # Initialize the Python Azure Cosmos DB client
            logger.debug("get_conn(): self.default_database_name → %s", self.default_database_name)
            logger.debug("get_conn(): self.default_collection_name → %s", self.default_collection_name)
            logger.debug("get_conn(): self.default_partition_key → %s", self.default_partition_key)
            self._conn = CosmosClient(endpoint_uri, {"masterKey": master_key})
            logger.debug("get_conn(): self._conn → %s", self._conn)
        logger.debug("<<< Exiting get_conn()")
        return self._conn

    def __get_database_name(self, database_name: str | None = None) -> str:
        self.get_conn()
        logger.debug(">>> Entering __get_database_name(database_name=%s)", database_name)
        db_name = database_name
        logger.debug("__get_database_name(self=%s,database_name=%s): db_name → %s", self, database_name, db_name)
        if db_name is None:
            db_name = self.default_database_name

        if db_name is None:
            raise AirflowBadRequest("Database name must be specified")

        logger.debug("<<< Exiting __get_database_name(database_name=%s)", database_name)
        return db_name

    def __get_collection_name(self, collection_name: str | None = None) -> str:
        logger.debug(">>> Entering __get_collection_name(collection_name=%s)", collection_name)
        self.get_conn()
        coll_name = collection_name
        logger.debug("__get_collection_name(self=%s,collection_name=%s): coll_name → %s", self, collection_name, coll_name)
        if coll_name is None:
            coll_name = self.default_collection_name

        if coll_name is None:
            raise AirflowBadRequest("Collection name must be specified")

        logger.debug("<<< Exiting __get_collection_name(collection_name=%s)", collection_name)
        return coll_name

    def __get_partition_key(self, partition_key: PartitionKeyType | None = None) -> PartitionKeyType:
        logger.debug(">>> Entering __get_partition_key(partition_key=%s)", partition_key)
        self.get_conn()
        if partition_key is None:
            part_key = self.default_partition_key
            logger.debug("__get_partition_key(self=%s,partition_key=%s): part_key → %s", self, partition_key, part_key)
        else:
            part_key = partition_key

        if part_key is None:
            raise AirflowBadRequest("Partition key must be specified")

        logger.debug("<<< Exiting __get_partition_key(partition_key=%s)", partition_key)
        return part_key

    def does_collection_exist(self, collection_name: str, database_name: str) -> bool:
        """Check if a collection exists in CosmosDB."""
        logger.debug(">>> Entering does_collection_exist(collection_name=%s,database_name=%s)", collection_name, database_name)
        logger.debug("does_collection_exist(collection_name=%s,database_name=%s): parameters → %s", collection_name, database_name, parameters)
        logger.debug("does_collection_exist(self=%s,collection_name=%s,database_name=%s): parameters → %s", self, collection_name, database_name, parameters)
        if collection_name is None:
            raise AirflowBadRequest("Collection name cannot be None.")

        # The ignores below is due to typing bug in azure-cosmos 9.2.0
        # https://github.com/Azure/azure-sdk-for-python/issues/31811
        existing_container = list(
            self.get_conn()
            .get_database_client(self.__get_database_name(database_name))
            .query_containers(
                "SELECT * FROM r WHERE r.id=@id",
                parameters=[{"name": "@id", "value": collection_name}],
            )
        )
        if not existing_container:
            return False

        logger.debug("<<< Exiting does_collection_exist(collection_name=%s,database_name=%s)", collection_name, database_name)
        return True

    def create_collection(
        self,
        collection_name: str,
        database_name: str | None = None,
        partition_key: PartitionKeyType | None = None,
    ) -> None:
        """Create a new collection in the CosmosDB database."""
        if collection_name is None:
            raise AirflowBadRequest("Collection name cannot be None.")

        # We need to check to see if this container already exists so we don't try
        # to create it twice
        # The ignores below is due to typing bug in azure-cosmos 9.2.0
        # https://github.com/Azure/azure-sdk-for-python/issues/31811
        existing_container = list(
            self.get_conn()
            .get_database_client(self.__get_database_name(database_name))
            .query_containers(
                "SELECT * FROM r WHERE r.id=@id",
                parameters=[{"name": "@id", "value": collection_name}],
            )
        )

        # Only create if we did not find it already existing
        if not existing_container:
            self.get_conn().get_database_client(self.__get_database_name(database_name)).create_container(
                collection_name,
                partition_key=PartitionKey(path=self.__get_partition_key(partition_key)),
            )

    def does_database_exist(self, database_name: str) -> bool:
        """Check if a database exists in CosmosDB."""
        logger.debug(">>> Entering does_database_exist(database_name=%s)", database_name)
        logger.debug("does_database_exist(database_name=%s): parameters → %s", database_name, parameters)
        logger.debug("does_database_exist(self=%s,database_name=%s): parameters → %s", self, database_name, parameters)
        logger.debug("does_database_exist(database_name=%s): existing_database → %s", database_name, existing_database)
        logger.debug("does_database_exist(self=%s,database_name=%s): existing_database → %s", self, database_name, existing_database)
        if database_name is None:
            raise AirflowBadRequest("Database name cannot be None.")

        # The ignores below is due to typing bug in azure-cosmos 9.2.0
        # https://github.com/Azure/azure-sdk-for-python/issues/31811
        existing_database = list(
            self.get_conn().query_databases(
                "SELECT * FROM r WHERE r.id=@id",
                parameters=[{"name": "@id", "value": database_name}],
            )
        )
        if not existing_database:
            return False

        logger.debug("<<< Exiting does_database_exist(database_name=%s)", database_name)
        return True

    def create_database(self, database_name: str) -> None:
        """Create a new database in CosmosDB."""
        logger.debug(">>> Entering create_database(database_name=%s)", database_name)
        if database_name is None:
            raise AirflowBadRequest("Database name cannot be None.")
            logger.debug("create_database(database_name=%s): parameters → %s", database_name, parameters)
            logger.debug("create_database(self=%s,database_name=%s): parameters → %s", self, database_name, parameters)

        # We need to check to see if this database already exists so we don't try
        # to create it twice
        logger.debug("create_database(database_name=%s): existing_database → %s", database_name, existing_database)
        logger.debug("create_database(self=%s,database_name=%s): existing_database → %s", self, database_name, existing_database)
        # The ignores below is due to typing bug in azure-cosmos 9.2.0
        # https://github.com/Azure/azure-sdk-for-python/issues/31811
        existing_database = list(
            self.get_conn().query_databases(
                "SELECT * FROM r WHERE r.id=@id",
                parameters=[{"name": "@id", "value": database_name}],
            )
        )

        # Only create if we did not find it already existing
        if not existing_database:
            self.get_conn().create_database(database_name)
            logger.debug("<<< Exiting create_database(database_name=%s)", database_name)

    def delete_database(self, database_name: str) -> None:
        """Delete an existing database in CosmosDB."""
        logger.debug(">>> Entering delete_database(database_name=%s)", database_name)
        if database_name is None:
            raise AirflowBadRequest("Database name cannot be None.")

        self.get_conn().delete_database(database_name)
        logger.debug("<<< Exiting delete_database(database_name=%s)", database_name)

    def delete_collection(self, collection_name: str, database_name: str | None = None) -> None:
        """Delete an existing collection in the CosmosDB database."""
        logger.debug(">>> Entering delete_collection(collection_name=%s,database_name=%s)", collection_name, database_name)
        if collection_name is None:
            raise AirflowBadRequest("Collection name cannot be None.")

        self.get_conn().get_database_client(self.__get_database_name(database_name)).delete_container(
            collection_name
        )
        logger.debug("<<< Exiting delete_collection(collection_name=%s,database_name=%s)", collection_name, database_name)

    def upsert_document(self, document, database_name=None, collection_name=None, document_id=None):
        """Insert or update a document into an existing collection in the CosmosDB database."""
        # Assign unique ID if one isn't provided
        if document_id is None:
            document_id = str(uuid.uuid4())
            logger.debug("upsert_document(document=%s,database_name=%s,collection_name=%s,document_id=%s): document_id → %s", document, database_name, collection_name, document_id, document_id)

        if document is None:
            raise AirflowBadRequest("You cannot insert a None document")

        # Add document id if isn't found
        if document.get("id") is None:
            document["id"] = document_id

        created_document = (
            self.get_conn()
            .get_database_client(self.__get_database_name(database_name))
            .get_container_client(self.__get_collection_name(collection_name))
            .upsert_item(document)
        )

        logger.debug("<<< Exiting upsert_document(document=%s,database_name=%s,collection_name=%s,document_id=%s)", document, database_name, collection_name, document_id)
        return created_document

    def insert_documents(
        self, documents, database_name: str | None = None, collection_name: str | None = None
    ) -> list:
        """Insert a list of new documents into an existing collection in the CosmosDB database."""
        if documents is None:
            raise AirflowBadRequest("You cannot insert empty documents")

        created_documents = []
        for single_document in documents:
            created_documents.append(
                self.get_conn()
                .get_database_client(self.__get_database_name(database_name))
                .get_container_client(self.__get_collection_name(collection_name))
                .create_item(single_document)
            )

        return created_documents

    def delete_document(
        self,
        document_id: str,
        database_name: str | None = None,
        collection_name: str | None = None,
        partition_key: PartitionKeyType | None = None,
    ) -> None:
        """Delete an existing document out of a collection in the CosmosDB database."""
        if document_id is None:
            raise AirflowBadRequest("Cannot delete a document without an id")
        (
            self.get_conn()
            .get_database_client(self.__get_database_name(database_name))
            .get_container_client(self.__get_collection_name(collection_name))
            .delete_item(document_id, partition_key=self.__get_partition_key(partition_key))
        )

    def get_document(
        self,
        document_id: str,
        database_name: str | None = None,
        collection_name: str | None = None,
        partition_key: PartitionKeyType | None = None,
    ):
        """Get a document from an existing collection in the CosmosDB database."""
        if document_id is None:
            raise AirflowBadRequest("Cannot get a document without an id")

        try:
            return (
                self.get_conn()
                .get_database_client(self.__get_database_name(database_name))
                .get_container_client(self.__get_collection_name(collection_name))
                .read_item(document_id, partition_key=self.__get_partition_key(partition_key))
            )
        except CosmosHttpResponseError:
            return None

    def get_documents(
        self,
        sql_string: str,
        database_name: str | None = None,
        collection_name: str | None = None,
        partition_key: PartitionKeyType | None = None,
    ) -> list | None:
        """Get a list of documents from an existing collection in the CosmosDB database via SQL query."""
        if sql_string is None:
            raise AirflowBadRequest("SQL query string cannot be None")

        try:
            result_iterable = (
                self.get_conn()
                .get_database_client(self.__get_database_name(database_name))
                .get_container_client(self.__get_collection_name(collection_name))
                .query_items(sql_string, partition_key=self.__get_partition_key(partition_key))
            )
            return list(result_iterable)
        except CosmosHttpResponseError:
            return None

    def test_connection(self):
        """Test a configured Azure Cosmos connection."""
        logger.debug(">>> Entering test_connection()")
        try:
            # Attempt to list existing databases under the configured subscription and retrieve the first in
            # the returned iterator. The Azure Cosmos API does allow for creation of a
            # CosmosClient with incorrect values but then will fail properly once items are
            # retrieved using the client. We need to _actually_ try to retrieve an object to properly test the
            # connection.
            next(iter(self.get_conn().list_databases()), None)
        except Exception as e:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            return False, str(e)
        logger.debug("<<< Exiting test_connection()")
        return True, "Successfully connected to Azure Cosmos."


def get_database_link(database_id: str) -> str:
    """Get Azure CosmosDB database link."""
    logger.debug(">>> Entering get_database_link(database_id=%s)", database_id)
    logger.debug("<<< Exiting get_database_link(database_id=%s)", database_id)
    return "dbs/" + database_id


def get_collection_link(database_id: str, collection_id: str) -> str:
    """Get Azure CosmosDB collection link."""
    logger.debug(">>> Entering get_collection_link(database_id=%s,collection_id=%s)", database_id, collection_id)
    logger.debug("<<< Exiting get_collection_link(database_id=%s,collection_id=%s)", database_id, collection_id)
    return get_database_link(database_id) + "/colls/" + collection_id


def get_document_link(database_id: str, collection_id: str, document_id: str) -> str:
    """Get Azure CosmosDB document link."""
    logger.debug(">>> Entering get_document_link(database_id=%s,collection_id=%s,document_id=%s)", database_id, collection_id, document_id)
    logger.debug("<<< Exiting get_document_link(database_id=%s,collection_id=%s,document_id=%s)", database_id, collection_id, document_id)
    return get_collection_link(database_id, collection_id) + "/docs/" + document_id
