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

from typing import TYPE_CHECKING

from airflow.providers.common.compat.assets import Asset

if TYPE_CHECKING:
    from urllib.parse import SplitResult

    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset
    import logging
logger = logging.getLogger(__name__)


def sanitize_uri(uri: SplitResult) -> SplitResult:
    logger.debug(">>> Entering sanitize_uri(uri=%s)", uri)
    if not uri.netloc:
        raise ValueError("URI format postgres:// must contain a host")
    if uri.port is None:
        host = uri.netloc.rstrip(":")
        logger.info("sanitize_uri(uri=%s): host → %s", uri, host)
        logger.debug("sanitize_uri(uri=%s): host → %s", uri, host)
        uri = uri._replace(netloc=f"{host}:5432")
        logger.debug("sanitize_uri(uri=%s): uri → %s", uri, uri)
    path_parts = uri.path.split("/")
    logger.debug("sanitize_uri(uri=%s): path_parts → %s", uri, path_parts)
    if len(path_parts) != 4:  # Leading slash, database, schema, and table names.
        raise ValueError("URI format postgres:// must contain database, schema, and table names")
    if not path_parts[2]:
        path_parts[2] = "default"
    logger.debug("<<< Exiting sanitize_uri(uri=%s)", uri)
    return uri._replace(scheme="postgres", path="/".join(path_parts))


def create_asset(
    *, host: str, database: str, schema: str, table: str, port: int = 5432, extra: dict | None = None
) -> Asset:
    return Asset(uri=f"postgres://{host}:{port}/{database}/{schema}/{table}", extra=extra)


def convert_asset_to_openlineage(asset: Asset, lineage_context) -> OpenLineageDataset:
    """Translate Asset with valid AIP-60 uri to OpenLineage with assistance from the hook."""
    logger.debug(">>> Entering convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    from urllib.parse import urlsplit

    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset

    parsed = urlsplit(asset.uri)
    logger.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): parsed → %s", asset, lineage_context, parsed)
    _, database, schema, table = parsed.path.split("/")  # Leading slash, database, schema, and table names.
    logger.debug("<<< Exiting convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    return OpenLineageDataset(namespace=f"postgres://{parsed.netloc}", name=f"{database}.{schema}.{table}")
