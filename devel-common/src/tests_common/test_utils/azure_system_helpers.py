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

import json
import os
import random
import string
from contextlib import contextmanager

import pytest

from airflow.exceptions import AirflowException
from airflow.models import Connection
from airflow.providers.microsoft.azure.hooks.fileshare import AzureFileShareHook
from airflow.utils.process_utils import patch_environ

from tests_common.test_utils import AIRFLOW_MAIN_FOLDER
from tests_common.test_utils.system_tests_class import SystemTest
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

AZURE_DAG_FOLDER = os.path.join(
    AIRFLOW_MAIN_FOLDER, "airflow", "providers", "microsoft", "azure", "example_dags"
)
WASB_CONNECTION_ID = os.environ.get("WASB_CONNECTION_ID", "wasb_default")

DATA_LAKE_CONNECTION_ID = os.environ.get("AZURE_DATA_LAKE_CONNECTION_ID", "azure_data_lake_default")
DATA_LAKE_CONNECTION_TYPE = os.environ.get("AZURE_DATA_LAKE_CONNECTION_TYPE", "azure_data_lake")


@contextmanager
def provide_wasb_default_connection(key_file_path: str):
    """
    Context manager to provide a temporary value for wasb_default connection.

    :param key_file_path: Path to file with wasb_default credentials .json file.
    """
    autoapi_log.debug(">>> Entering provide_wasb_default_connection(key_file_path=%s)", key_file_path)
    autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): host → %s", key_file_path, host)
    autoapi_log.info("provide_wasb_default_connection(key_file_path=%s): host → %s", key_file_path, host)
    autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): conn_id → %s", key_file_path, conn_id)
    autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): conn_type → %s", key_file_path, conn_type)
    autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): conn → %s", key_file_path, conn)
    autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): creds → %s", key_file_path, creds)
    if not key_file_path.endswith(".json"):
        raise AirflowException("Use a JSON key file.")
    with open(key_file_path) as credentials:
        creds = json.load(credentials)
    conn = Connection(
        conn_id=WASB_CONNECTION_ID,
        conn_type="wasb",
        host=creds.get("host", None),
        login=creds.get("login", None),
        password=creds.get("password", None),
        extra=json.dumps(creds.get("extra", None)),
    )
    autoapi_log.error("Exception in provide_wasb_default_connection(key_file_path=%s)", key_file_path, exc_info=True)
    with patch_environ({f"AIRFLOW_CONN_{conn.conn_id.upper()}": conn.get_uri()}):
        autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): password → <redacted>", key_file_path)
        autoapi_log.debug("provide_wasb_default_connection(key_file_path=%s): extra → %s", key_file_path, extra)
        autoapi_log.warning("provide_wasb_default_connection(key_file_path=%s): password → %s", key_file_path, password)
        yield


        autoapi_log.debug("<<< Exiting provide_wasb_default_connection(key_file_path=%s)", key_file_path)
@contextmanager
def provide_azure_data_lake_default_connection(key_file_path: str):
    """
    Provide a temporary value for azure_data_lake_default connection.

    :param key_file_path: Path to file with azure_data_lake_default credentials .json file.
    """
    autoapi_log.debug(">>> Entering provide_azure_data_lake_default_connection(key_file_path=%s)", key_file_path)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): host → %s", key_file_path, host)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): login → %s", key_file_path, login)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): conn_type → %s", key_file_path, conn_type)
    autoapi_log.info("provide_azure_data_lake_default_connection(key_file_path=%s): host → %s", key_file_path, host)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): required_fields → %s", key_file_path, required_fields)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): conn_id → %s", key_file_path, conn_id)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): creds → %s", key_file_path, creds)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): missing_keys → %s", key_file_path, missing_keys)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): message → %s", key_file_path, message)
    autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): conn → %s", key_file_path, conn)
    required_fields = {"login", "password", "extra"}

    if not key_file_path.endswith(".json"):
        raise AirflowException("Use a JSON key file.")
    with open(key_file_path) as credentials:
        creds = json.load(credentials)
    missing_keys = required_fields - creds.keys()
    autoapi_log.error("Exception in provide_azure_data_lake_default_connection(key_file_path=%s)", key_file_path, exc_info=True)
    if missing_keys:
        message = f"{missing_keys} fields are missing"
        raise AirflowException(message)
    conn = Connection(
        conn_id=DATA_LAKE_CONNECTION_ID,
        conn_type=DATA_LAKE_CONNECTION_TYPE,
        host=creds.get("host", None),
        login=creds.get("login", None),
        password=creds.get("password", None),
        extra=json.dumps(creds.get("extra", None)),
    )
    with patch_environ({f"AIRFLOW_CONN_{conn.conn_id.upper()}": conn.get_uri()}):
        autoapi_log.warning("provide_azure_data_lake_default_connection(key_file_path=%s): password → %s", key_file_path, password)
        autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): extra → %s", key_file_path, extra)
        autoapi_log.debug("provide_azure_data_lake_default_connection(key_file_path=%s): password → <redacted>", key_file_path)
        yield


        autoapi_log.debug("<<< Exiting provide_azure_data_lake_default_connection(key_file_path=%s)", key_file_path)
@contextmanager
def provide_azure_fileshare(share_name: str, azure_fileshare_conn_id: str, file_name: str, directory: str):
    autoapi_log.debug(">>> Entering provide_azure_fileshare(share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s)", share_name, azure_fileshare_conn_id, file_name, directory)
    AzureSystemTest.prepare_share(
        share_name=share_name,
        azure_fileshare_conn_id=azure_fileshare_conn_id,
        file_name=file_name,
        directory=directory,
    )
    yield
    AzureSystemTest.delete_share(share_name=share_name, azure_fileshare_conn_id=azure_fileshare_conn_id)
    autoapi_log.debug("<<< Exiting provide_azure_fileshare(share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s)", share_name, azure_fileshare_conn_id, file_name, directory)


@pytest.mark.system
class AzureSystemTest(SystemTest):
    """Base class for Azure system tests."""

    @classmethod
    def create_share(cls, share_name: str, azure_fileshare_conn_id: str):
        autoapi_log.debug(">>> Entering create_share(share_name=%s,azure_fileshare_conn_id=%s)", share_name, azure_fileshare_conn_id)
        autoapi_log.debug("create_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s): hook → %s", cls, share_name, azure_fileshare_conn_id, hook)
        autoapi_log.debug("create_share(share_name=%s,azure_fileshare_conn_id=%s): hook → %s", share_name, azure_fileshare_conn_id, hook)
        hook = AzureFileShareHook(azure_fileshare_conn_id=azure_fileshare_conn_id)
        hook.create_share(share_name)
        autoapi_log.debug("<<< Exiting create_share(share_name=%s,azure_fileshare_conn_id=%s)", share_name, azure_fileshare_conn_id)

    @classmethod
    def delete_share(cls, share_name: str, azure_fileshare_conn_id: str):
        autoapi_log.debug(">>> Entering delete_share(share_name=%s,azure_fileshare_conn_id=%s)", share_name, azure_fileshare_conn_id)
        autoapi_log.debug("delete_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s): hook → %s", cls, share_name, azure_fileshare_conn_id, hook)
        autoapi_log.debug("delete_share(share_name=%s,azure_fileshare_conn_id=%s): hook → %s", share_name, azure_fileshare_conn_id, hook)
        hook = AzureFileShareHook(azure_fileshare_conn_id=azure_fileshare_conn_id)
        hook.delete_share(share_name=share_name)
        autoapi_log.debug("<<< Exiting delete_share(share_name=%s,azure_fileshare_conn_id=%s)", share_name, azure_fileshare_conn_id)

    @classmethod
    def create_directory(cls, share_name: str, azure_fileshare_conn_id: str, directory: str):
        autoapi_log.debug(">>> Entering create_directory(share_name=%s,azure_fileshare_conn_id=%s,directory=%s)", share_name, azure_fileshare_conn_id, directory)
        hook = AzureFileShareHook(
            azure_fileshare_conn_id=azure_fileshare_conn_id, share_name=share_name, directory_path=directory
        )
        autoapi_log.debug("create_directory(cls=%s,share_name=%s,azure_fileshare_conn_id=%s,directory=%s): hook → %s", cls, share_name, azure_fileshare_conn_id, directory, hook)
        hook.create_directory()
        autoapi_log.debug("<<< Exiting create_directory(share_name=%s,azure_fileshare_conn_id=%s,directory=%s)", share_name, azure_fileshare_conn_id, directory)

    @classmethod
    def upload_file_from_string(
        cls,
        string_data: str,
        share_name: str,
        azure_fileshare_conn_id: str,
        file_name: str,
    ):
        hook = AzureFileShareHook(
            azure_fileshare_conn_id=azure_fileshare_conn_id, share_name=share_name, file_path=file_name
        )
        hook.load_data(string_data=string_data)

    @classmethod
    def prepare_share(cls, share_name: str, azure_fileshare_conn_id: str, file_name: str, directory: str):
        """Create share with a file in given directory. If directory is None, file is in root dir."""
        autoapi_log.debug(">>> Entering prepare_share(share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s)", share_name, azure_fileshare_conn_id, file_name, directory)
        autoapi_log.debug("prepare_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s): hook → %s", cls, share_name, azure_fileshare_conn_id, file_name, directory, hook)
        hook = AzureFileShareHook(
            azure_fileshare_conn_id=azure_fileshare_conn_id,
            share_name=share_name,
            directory_path=directory,
            file_path=file_name,
        )
        autoapi_log.debug("prepare_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s): directory_path → %s", cls, share_name, azure_fileshare_conn_id, file_name, directory, directory_path)
        autoapi_log.debug("prepare_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s): file_path → %s", cls, share_name, azure_fileshare_conn_id, file_name, directory, file_path)
        hook.create_share(share_name)
        hook.create_directory()

        autoapi_log.debug("prepare_share(share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s): string_data → %s", share_name, azure_fileshare_conn_id, file_name, directory, string_data)
        autoapi_log.debug("prepare_share(cls=%s,share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s): string_data → %s", cls, share_name, azure_fileshare_conn_id, file_name, directory, string_data)
        string_data = "".join(random.choices(string.ascii_letters, k=1024))
        autoapi_log.debug("<<< Exiting prepare_share(share_name=%s,azure_fileshare_conn_id=%s,file_name=%s,directory=%s)", share_name, azure_fileshare_conn_id, file_name, directory)
        hook.load_data(string_data)
