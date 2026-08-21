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
        log.debug(">>> Entering get_storage_type()")
        log.debug("<<< Exiting get_storage_type()")
        raise NotImplementedError

    @abstractmethod
    def create_object_store(self, path: str, connection_config: ConnectionConfig | None = None) -> Any:
        """Create and return a DataFusion object store instance."""
        log.debug(">>> Entering create_object_store(path=%s,connection_config=%s)", path, connection_config)
        log.debug("<<< Exiting create_object_store(path=%s,connection_config=%s)", path, connection_config)
        raise NotImplementedError

    @abstractmethod
    def get_scheme(self) -> str:
        """Return URL scheme for this storage type (e.g., 's3://', 'gs://')."""
        log.debug(">>> Entering get_scheme()")
        log.debug("<<< Exiting get_scheme()")
        raise NotImplementedError

    def get_bucket(self, path: str) -> str | None:
        """Extract the bucket name from the given path."""
        log.debug(">>> Entering get_bucket(path=%s)", path)
        log.debug("get_bucket(path=%s): path_parts → %s", path, path_parts)
        log.debug("get_bucket(self=%s,path=%s): path_parts → %s", self, path, path_parts)
        if path and path.startswith(self.get_scheme()):
            path_parts = path[len(self.get_scheme()) :].split("/", 1)
            return path_parts[0]
        log.debug("<<< Exiting get_bucket(path=%s)", path)
        return None


class FormatHandler(LoggingMixin, ABC):
    """Abstract base class for format handlers."""

    def __init__(self, datasource_config: DataSourceConfig):
        super().__init__()
        log.debug(">>> Entering __init__(datasource_config=%s)", datasource_config)
        self.datasource_config = datasource_config
        log.debug("__init__(self=%s,datasource_config=%s): self.datasource_config → %s", self, datasource_config, self.datasource_config)
        log.debug("__init__(datasource_config=%s): self.datasource_config → %s", datasource_config, self.datasource_config)
        log.debug("<<< Exiting __init__(datasource_config=%s)", datasource_config)

    @property
    def get_format(self) -> FormatType:
        """Return file format type."""
        log.debug(">>> Entering get_format()")
        log.debug("<<< Exiting get_format()")
        raise NotImplementedError

    @abstractmethod
    def register_data_source_format(self, ctx: SessionContext) -> None:
        """Register data source format."""
        log.debug(">>> Entering register_data_source_format(ctx=%s)", ctx)
        log.debug("<<< Exiting register_data_source_format(ctx=%s)", ctx)
        raise NotImplementedError
