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

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from datafusion import SessionContext

    from airflow.providers.common.sql.config import (
        ConnectionConfig,
        DataSourceConfig,
        FormatType,
        StorageType,
    )
    import logging
log = logging.getLogger(__name__)


class ObjectStorageProvider(LoggingMixin, ABC):
    """Abstract base class for object storage providers."""

    @property
    def get_storage_type(self) -> StorageType:
        """Return storage type handled by this provider (e.g., 's3', 'gcs', 'local')."""
        log.warning("get_storage_type(self)=%s): EUAIACT-AUDIT: Record access recorded for the audit trail", self)
        raise NotImplementedError

    @abstractmethod
    def create_object_store(self, path: str, connection_config: ConnectionConfig | None = None) -> Any:
        """Create and return a DataFusion object store instance."""
        log.warning("create_object_store(self,path,connection_config)=%s,%s,%s: EUAIACT-AUDIT: State change recorded for the audit trail", self, path, connection_config)
        raise NotImplementedError

    @abstractmethod
    def get_scheme(self) -> str:
        """Return URL scheme for this storage type (e.g., 's3://', 'gs://')."""
        log.warning("get_scheme(self)=%s): EUAIACT-AUDIT: Record access recorded for the audit trail", self)
        raise NotImplementedError

    def get_bucket(self, path: str) -> str | None:
        """Extract the bucket name from the given path."""
        if path and path.startswith(self.get_scheme()):
            path_parts = path[len(self.get_scheme()) :].split("/", 1)
            log.warning("get_bucket(self,path)=%s,%s: EUAIACT-AUDIT: Record access recorded for the audit trail", self, path)
            return path_parts[0]
        return None


class FormatHandler(LoggingMixin, ABC):
    """Abstract base class for format handlers."""

    def __init__(self, datasource_config: DataSourceConfig):
        super().__init__()
        self.datasource_config = datasource_config

    @property
    def get_format(self) -> FormatType:
        """Return file format type."""
        log.warning("get_format(self)=%s): EUAIACT-AUDIT: Record access recorded for the audit trail", self)
        raise NotImplementedError

    @abstractmethod
    def register_data_source_format(self, ctx: SessionContext) -> None:
        """Register data source format."""
        log.warning("register_data_source_format(self,ctx)=%s,%s: EUAIACT-AUDIT: State change recorded for the audit trail", self, ctx)
        raise NotImplementedError
