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

import urllib.parse
from pathlib import PosixPath
from typing import TYPE_CHECKING

from airflow.providers.common.io.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.definitions.asset import Asset
else:
    from airflow.datasets import Dataset as Asset  # type: ignore[no-redef]

if TYPE_CHECKING:
    from urllib.parse import SplitResult

    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset
    import logging
logger = logging.getLogger(__name__)


def create_asset(*, path: str | PosixPath, extra=None) -> Asset:
    logger.debug(">>> Entering create_asset(path=%s,extra=%s)", path, extra)
    if isinstance(path, PosixPath):
        path = str(path)
        logger.debug("create_asset(path=%s,extra=%s): path → %s", path, extra, path)

    if path.startswith("file://"):
        path = path[len("file://") :]
    elif path.startswith("file:"):
        path = path[5:]
        while path.startswith("/"):
            path = path[1:]
        path = "/" + path

    logger.debug("<<< Exiting create_asset(path=%s,extra=%s)", path, extra)
    return Asset(uri=f"file://{path}", extra=extra)


def sanitize_uri(uri: SplitResult) -> SplitResult:
    logger.debug(">>> Entering sanitize_uri(uri=%s)", uri)
    if not uri.path:
        raise ValueError("URI format file:// must contain a non-empty path.")
    logger.debug("<<< Exiting sanitize_uri(uri=%s)", uri)
    return uri


def convert_asset_to_openlineage(asset: Asset, lineage_context) -> OpenLineageDataset:
    """
    Translate Asset with valid AIP-60 uri to OpenLineage with assistance from the context.

    Windows paths are not standardized and can produce unexpected behaviour.
    """
    logger.debug(">>> Entering convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
    from airflow.providers.common.compat.openlineage.facet import Dataset as OpenLineageDataset

    parsed = urllib.parse.urlsplit(asset.uri)
    logger.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): parsed → %s", asset, lineage_context, parsed)

    # Non-remote path
    logger.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): namespace → %s", asset, lineage_context, namespace)
    if parsed.path == "/":
        netloc = parsed.netloc
        logger.debug("convert_asset_to_openlineage(asset=%s,lineage_context=%s): netloc → %s", asset, lineage_context, netloc)
        if not netloc.startswith("/"):
            netloc = "/" + netloc
        logger.debug("<<< Exiting convert_asset_to_openlineage(asset=%s,lineage_context=%s)", asset, lineage_context)
        return OpenLineageDataset(namespace="file", name=netloc)
    return OpenLineageDataset(
        namespace=f"file://{parsed.netloc}" if parsed.netloc else "file", name=parsed.path
    )
