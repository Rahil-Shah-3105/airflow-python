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
log = logging.getLogger(__name__)


def sanitize_uri(uri: SplitResult) -> SplitResult:
    log.debug(">>> Entering sanitize_uri(uri=%s)", uri)
    if not uri.netloc:
        raise ValueError("URI format hdfs:// must contain a namenode host")
    if not uri.path:
        raise ValueError("URI format hdfs:// must contain a path")
    log.debug("<<< Exiting sanitize_uri(uri=%s)", uri)
    return uri


def create_asset(*, host: str, path: str, port: int = 8020, extra: dict | None = None) -> Asset:
    log.debug(">>> Entering create_asset(host=%s,path=%s,port=%s,extra=%s)", host, path, port, extra)
    log.debug("<<< Exiting create_asset(host=%s,path=%s,port=%s,extra=%s)", host, path, port, extra)
    return Asset(uri=f"hdfs://{host}:{port}/{path}", extra=extra)


def convert_asset_to_openlineage(asset: Asset, lineage_context) -> OpenLineageDataset:
    """Translate Asset with valid AIP-60 uri to OpenLineage with assistance from the hook."""
    log.debug(">>> Entering convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    from urllib.parse import urlsplit

    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset

    parsed = urlsplit(asset.uri)
    log.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): parsed → %s", asset, lineage_context, parsed)
    log.debug("<<< Exiting convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    return OpenLineageDataset(namespace=f"hdfs://{parsed.netloc}", name=parsed.path.lstrip("/") or "/")
