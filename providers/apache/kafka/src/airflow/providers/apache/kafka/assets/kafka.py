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
local_logger = logging.getLogger("airflow")


def sanitize_uri(uri: SplitResult) -> SplitResult:
    local_logger.debug(">>> Entering sanitize_uri(uri=%s)", uri)
    if not uri.netloc:
        raise ValueError("URI format kafka:// must contain a bootstrap server host")
    if not uri.path or uri.path == "/":
        raise ValueError("URI format kafka:// must contain a topic name")
    local_logger.debug("<<< Exiting sanitize_uri(uri=%s)", uri)
    return uri


def create_asset(*, server: str, topic: str, extra: dict | None = None) -> Asset:
    local_logger.debug(">>> Entering create_asset(server=%s,topic=%s,extra=%s)", server, topic, extra)
    local_logger.debug("<<< Exiting create_asset(server=%s,topic=%s,extra=%s)", server, topic, extra)
    return Asset(uri=f"kafka://{server}/{topic}", extra=extra)


def convert_asset_to_openlineage(asset: Asset, lineage_context) -> OpenLineageDataset:
    """Translate Asset with valid AIP-60 uri to OpenLineage with assistance from the hook."""
    local_logger.debug(">>> Entering convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    from urllib.parse import urlsplit

    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset

    parsed = urlsplit(asset.uri)
    local_logger.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): parsed → %s", asset, lineage_context, parsed)
    local_logger.debug("<<< Exiting convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    return OpenLineageDataset(namespace=f"kafka://{parsed.netloc}", name=parsed.path.lstrip("/") or "/")
