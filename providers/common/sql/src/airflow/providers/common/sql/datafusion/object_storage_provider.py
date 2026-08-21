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

from datafusion.object_store import AmazonS3, LocalFileSystem

from airflow.providers.common.sql.config import ConnectionConfig, StorageType
from airflow.providers.common.sql.datafusion.base import ObjectStorageProvider
from airflow.providers.common.sql.datafusion.exceptions import ObjectStoreCreationException
import logging
log = logging.getLogger(__name__)


class S3ObjectStorageProvider(ObjectStorageProvider):
    """S3 Object Storage Provider using DataFusion's AmazonS3."""

    @property
    def get_storage_type(self) -> StorageType:
        """Return the storage type."""
        log.debug(">>> Entering get_storage_type()")
        log.debug("<<< Exiting get_storage_type()")
        return StorageType.S3

    def create_object_store(self, path: str, connection_config: ConnectionConfig | None = None):
        """Create an S3 object store using DataFusion's AmazonS3."""
        log.debug(">>> Entering create_object_store(path=%s,connection_config=%s)", path, connection_config)
        if connection_config is None:
            raise ValueError("connection_config must be provided for %s", self.get_storage_type)

        try:
            credentials = connection_config.credentials
            log.debug("create_object_store(self=%s,path=%s,connection_config=%s): credentials → %s", self, path, connection_config, credentials)
            bucket = self.get_bucket(path)
            log.debug("create_object_store(self=%s,path=%s,connection_config=%s): bucket → %s", self, path, connection_config, bucket)

            s3_store = AmazonS3(**credentials, **connection_config.extra_config, bucket_name=bucket)
            log.debug("create_object_store(self=%s,path=%s,connection_config=%s): s3_store → %s", self, path, connection_config, s3_store)
            self.log.info("Created S3 object store for bucket %s", bucket)

            log.debug("<<< Exiting create_object_store(path=%s,connection_config=%s)", path, connection_config)
            return s3_store

        except Exception as e:
            log.error("Exception in create_object_store(path=%s,connection_config=%s): %s", path, connection_config, str(e), exc_info=True)
            raise ObjectStoreCreationException(f"Failed to create S3 object store: {e}")

    def get_scheme(self) -> str:
        """Return the scheme for S3."""
        log.debug(">>> Entering get_scheme()")
        log.debug("<<< Exiting get_scheme()")
        return "s3://"


class LocalObjectStorageProvider(ObjectStorageProvider):
    """Local Object Storage Provider using DataFusion's LocalFileSystem."""

    @property
    def get_storage_type(self) -> StorageType:
        """Return the storage type."""
        return StorageType.LOCAL

    def create_object_store(self, path: str, connection_config: ConnectionConfig | None = None):
        """Create a Local object store."""
        return LocalFileSystem()

    def get_scheme(self) -> str:
        """Return the scheme to a Local file system."""
        return "file://"


def get_object_storage_provider(storage_type: StorageType) -> ObjectStorageProvider:
    """Get an object storage provider based on the storage type."""
    log.debug(">>> Entering get_object_storage_provider(storage_type=%s)", storage_type)
    # TODO: Add support for GCS, Azure, HTTP: https://datafusion.apache.org/python/autoapi/datafusion/object_store/index.html
    providers: dict[StorageType, type] = {
        StorageType.S3: S3ObjectStorageProvider,
        StorageType.LOCAL: LocalObjectStorageProvider,
    }

    if storage_type not in providers:
        raise ValueError(
            f"Unsupported storage type: {storage_type}. Supported types: {list(providers.keys())}"
        )

    provider_class = providers[storage_type]
    log.debug("get_object_storage_provider(storage_type=%s): provider_class → %s", storage_type, provider_class)
    log.debug("<<< Exiting get_object_storage_provider(storage_type=%s)", storage_type)
    return provider_class()
