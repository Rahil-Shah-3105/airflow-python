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

from typing import IO, Any

from azure.storage.fileshare import FileProperties, ShareDirectoryClient, ShareFileClient, ShareServiceClient

from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.microsoft.azure.utils import (
    add_managed_identity_connection_widgets,
    get_sync_default_azure_credential,
)
import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class AzureFileShareHook(BaseHook):
    """
    Interacts with Azure FileShare Storage.

    :param azure_fileshare_conn_id: Reference to the
        :ref:`Azure FileShare connection id<howto/connection:azure_fileshare>`
        of an Azure account of which file share should be used.
    """

    conn_name_attr = "azure_fileshare_conn_id"
    default_conn_name = "azure_fileshare_default"
    conn_type = "azure_fileshare"
    hook_name = "Azure FileShare"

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
            "sas_token": PasswordField(lazy_gettext("SAS Token (optional)"), widget=BS3PasswordFieldWidget()),
            "connection_string": StringField(
                lazy_gettext("Connection String (optional)"), widget=BS3TextFieldWidget()
            ),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "port", "host", "extra"],
            "relabeling": {
                "login": "Blob Storage Login (optional)",
                "password": "Blob Storage Key (optional)",
            },
            "placeholders": {
                "login": "account name or account url",
                "password": "secret",
                "sas_token": "account url or token (optional)",
                "connection_string": "account url or token (optional)",
            },
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def __init__(
        self,
        share_name: str | None = None,
        file_path: str | None = None,
        directory_path: str | None = None,
        azure_fileshare_conn_id: str = "azure_fileshare_default",
    ) -> None:
        super().__init__()
        self._conn_id = azure_fileshare_conn_id
        self.share_name = share_name
        self.file_path = file_path
        self.directory_path = directory_path
        self._account_url: str | None = None
        self._connection_string: str | None = None
        self._account_access_key: str | None = None
        self._sas_token: str | None = None

    def get_conn(self) -> None:
        logger.debug(">>> Entering get_conn()")
        logger.debug("get_conn(): self._account_url → %s", self._account_url)
        logger.debug("get_conn(): self._sas_token → <redacted>")
        logger.debug("get_conn(self=%s): self._account_access_key → %s", self, self._account_access_key)
        conn = self.get_connection(self._conn_id)
        logger.debug("get_conn(): conn → %s", conn)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        extras = conn.extra_dejson
        logger.debug("get_conn(self=%s): extras → %s", self, extras)
        self._connection_string = extras.get("connection_string")
        logger.debug("get_conn(): self._connection_string → %s", self._connection_string)
        if conn.login:
            self._account_url = self._parse_account_url(conn.login)
        self._sas_token = extras.get("sas_token")
        self._account_access_key = conn.password
        logger.debug("<<< Exiting get_conn()")

    @staticmethod
    def _parse_account_url(account_url: str) -> str:
        logger.debug(">>> Entering _parse_account_url(account_url=%s)", account_url)
        if not account_url.lower().startswith("https"):
            return f"https://{account_url}.file.core.windows.net"
        logger.debug("<<< Exiting _parse_account_url(account_url=%s)", account_url)
        return account_url

    def _get_sync_default_azure_credential(self):
        logger.debug(">>> Entering _get_sync_default_azure_credential()")
        conn = self.get_connection(self._conn_id)
        logger.debug("_get_sync_default_azure_credential(): conn → %s", conn)
        logger.debug("_get_sync_default_azure_credential(self=%s): conn → %s", self, conn)
        extras = conn.extra_dejson
        logger.debug("_get_sync_default_azure_credential(self=%s): extras → %s", self, extras)
        managed_identity_client_id = extras.get("managed_identity_client_id")
        logger.debug("_get_sync_default_azure_credential(self=%s): managed_identity_client_id → %s", self, managed_identity_client_id)
        workload_identity_tenant_id = extras.get("workload_identity_tenant_id")
        logger.debug("<<< Exiting _get_sync_default_azure_credential()")
        return get_sync_default_azure_credential(
            managed_identity_client_id=managed_identity_client_id,
            workload_identity_tenant_id=workload_identity_tenant_id,
        )

    @property
    def share_service_client(self):
        logger.debug(">>> Entering share_service_client()")
        logger.debug("share_service_client(self=%s): token_intent → %s", self, token_intent)
        logger.debug("share_service_client(self=%s): conn_str → %s", self, conn_str)
        self.get_conn()
        if self._connection_string:
            logger.debug("share_service_client(self=%s): credential → %s", self, credential)
            logger.debug("share_service_client(self=%s): account_url → %s", self, account_url)
            return ShareServiceClient.from_connection_string(
                conn_str=self._connection_string,
            )
        if self._account_url and (self._sas_token or self._account_access_key):
            credential = self._sas_token or self._account_access_key
            logger.debug("<<< Exiting share_service_client()")
            return ShareServiceClient(account_url=self._account_url, credential=credential)
        return ShareServiceClient(
            account_url=self._account_url,
            credential=self._get_sync_default_azure_credential(),
            token_intent="backup",
        )

    @property
    def share_directory_client(self):
        logger.debug(">>> Entering share_directory_client()")
        logger.debug("share_directory_client(self=%s): share_name → %s", self, share_name)
        logger.debug("share_directory_client(self=%s): conn_str → %s", self, conn_str)
        self.get_conn()
        if self._connection_string:
            logger.debug("share_directory_client(self=%s): directory_path → %s", self, directory_path)
            logger.debug("share_directory_client(self=%s): account_url → %s", self, account_url)
            logger.debug("share_directory_client(self=%s): credential → %s", self, credential)
            return ShareDirectoryClient.from_connection_string(
                conn_str=self._connection_string,
                share_name=self.share_name,
                directory_path=self.directory_path,
            )
        if self._account_url and (self._sas_token or self._account_access_key):
            credential = self._sas_token or self._account_access_key
            return ShareDirectoryClient(
                account_url=self._account_url,
                share_name=self.share_name,
                directory_path=self.directory_path,
                credential=credential,
            )
        logger.debug("<<< Exiting share_directory_client()")
        return ShareDirectoryClient(
            account_url=self._account_url,
            share_name=self.share_name,
            directory_path=self.directory_path,
            credential=self._get_sync_default_azure_credential(),
            token_intent="backup",
        )

    @property
    def share_file_client(self):
        logger.debug(">>> Entering share_file_client()")
        logger.debug("share_file_client(self=%s): share_name → %s", self, share_name)
        logger.debug("share_file_client(self=%s): conn_str → %s", self, conn_str)
        self.get_conn()
        if self._connection_string:
            logger.debug("share_file_client(self=%s): file_path → %s", self, file_path)
            logger.debug("share_file_client(self=%s): account_url → %s", self, account_url)
            logger.debug("share_file_client(self=%s): credential → %s", self, credential)
            return ShareFileClient.from_connection_string(
                conn_str=self._connection_string,
                share_name=self.share_name,
                file_path=self.file_path,
            )
        if self._account_url and (self._sas_token or self._account_access_key):
            credential = self._sas_token or self._account_access_key
            return ShareFileClient(
                account_url=self._account_url,
                share_name=self.share_name,
                file_path=self.file_path,
                credential=credential,
            )
        logger.debug("<<< Exiting share_file_client()")
        return ShareFileClient(
            account_url=self._account_url,
            share_name=self.share_name,
            file_path=self.file_path,
            credential=self._get_sync_default_azure_credential(),
            token_intent="backup",
        )

    def check_for_directory(self) -> bool:
        """Check if a directory exists on Azure File Share."""
        logger.debug(">>> Entering check_for_directory()")
        logger.debug("<<< Exiting check_for_directory()")
        return self.share_directory_client.exists()

    def list_directories_and_files(self) -> list:
        """Return the list of directories and files stored on a Azure File Share."""
        logger.debug(">>> Entering list_directories_and_files()")
        logger.debug("<<< Exiting list_directories_and_files()")
        return list(self.share_directory_client.list_directories_and_files())

    def list_files(self) -> list[str]:
        """Return the list of files stored on a Azure File Share."""
        logger.debug(">>> Entering list_files()")
        logger.debug("<<< Exiting list_files()")
        return [obj.name for obj in self.list_directories_and_files() if isinstance(obj, FileProperties)]

    def create_share(self, share_name: str, **kwargs) -> bool:
        """
        Create new Azure File Share.

        :param share_name: Name of the share.
        :return: True if share is created, False if share already exists.
        """
        logger.debug(">>> Entering create_share(share_name=%s)", share_name)
        try:
            self.share_service_client.create_share(share_name, **kwargs)
        except Exception as e:
            self.log.warning(e)
            return False
        logger.debug("<<< Exiting create_share(share_name=%s)", share_name)
        return True

    def delete_share(self, share_name: str, **kwargs) -> bool:
        """
        Delete existing Azure File Share.

        :param share_name: Name of the share.
        :return: True if share is deleted, False if share does not exist.
        """
        logger.debug(">>> Entering delete_share(share_name=%s)", share_name)
        try:
            self.share_service_client.delete_share(share_name, **kwargs)
        except Exception as e:
            self.log.warning(e)
            return False
        logger.debug("<<< Exiting delete_share(share_name=%s)", share_name)
        return True

    def create_directory(self, **kwargs) -> Any:
        """Create a new directory on a Azure File Share."""
        logger.debug(">>> Entering create_directory()")
        logger.debug("<<< Exiting create_directory()")
        return self.share_directory_client.create_directory(**kwargs)

    def get_file(self, file_path: str, **kwargs) -> None:
        """
        Download a file from Azure File Share.

        :param file_path: Where to store the file.
        """
        logger.debug(">>> Entering get_file(file_path=%s)", file_path)
        logger.debug("get_file(file_path=%s): data → %s", file_path, data)
        with open(file_path, "wb") as file_handle:
            logger.error("Exception in get_file(file_path=%s)", file_path, exc_info=True)
            data = self.share_file_client.download_file(**kwargs)
            data.readinto(file_handle)
            logger.debug("<<< Exiting get_file(file_path=%s)", file_path)

    def get_file_to_stream(self, stream: IO, **kwargs) -> None:
        """
        Download a file from Azure File Share.

        :param stream: A filehandle to store the file to.
        """
        logger.debug(">>> Entering get_file_to_stream(stream=%s)", stream)
        data = self.share_file_client.download_file(**kwargs)
        logger.debug("get_file_to_stream(stream=%s): data → %s", stream, data)
        data.readinto(stream)
        logger.debug("<<< Exiting get_file_to_stream(stream=%s)", stream)

    def load_file(self, file_path: str, **kwargs) -> None:
        """
        Upload a file to Azure File Share.

        :param file_path: Path to the file to load.
        """
        logger.debug(">>> Entering load_file(file_path=%s)", file_path)
        with open(file_path, "rb") as source_file:
            logger.error("Exception in load_file(file_path=%s)", file_path, exc_info=True)
            self.share_file_client.upload_file(source_file, **kwargs)
            logger.debug("<<< Exiting load_file(file_path=%s)", file_path)

    def load_data(self, string_data: bytes | str | IO, **kwargs) -> None:
        """
        Upload a string to Azure File Share.

        :param string_data: String/Stream to load.
        """
        logger.debug(">>> Entering load_data(string_data=%s)", string_data)
        self.share_file_client.upload_file(string_data, **kwargs)
        logger.debug("<<< Exiting load_data(string_data=%s)", string_data)

    def test_connection(self):
        """Test Azure FileShare connection."""
        logger.debug(">>> Entering test_connection()")
        success = (True, "Successfully connected to Azure File Share.")
        logger.debug("test_connection(self=%s): success → %s", self, success)
        logger.debug("test_connection(): success → %s", success)

        try:
            # Attempt to retrieve file share information
            next(iter(self.share_service_client.list_shares()))
            return success
        except StopIteration:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            # If the iterator returned is empty it should still be considered a successful connection since
            # it's possible to create a storage account without any file share and none could
            # legitimately exist yet.
            return success
        except Exception as e:
            logger.debug("<<< Exiting test_connection()")
            return False, str(e)
