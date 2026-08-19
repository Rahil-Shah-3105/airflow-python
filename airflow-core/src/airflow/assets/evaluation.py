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

import functools
from typing import TYPE_CHECKING

import attrs

from airflow.models.asset import expand_alias_to_assets, resolve_ref_to_asset
from airflow.serialization.definitions.assets import (
    SerializedAsset,
    SerializedAssetAlias,
    SerializedAssetBase,
    SerializedAssetBooleanCondition,
    SerializedAssetRef,
    SerializedAssetUniqueKey,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@attrs.define
class AssetEvaluator:
    """Evaluates whether an asset-like object has been satisfied."""

    _session: Session

    def _resolve_asset_ref(self, o: SerializedAssetRef) -> SerializedAsset | None:
        autoapi_log.debug(">>> Entering _resolve_asset_ref(o=%s)", o)
        autoapi_log.debug("_resolve_asset_ref(self=%s,o=%s): asset → %s", self, o, asset)
        autoapi_log.debug("_resolve_asset_ref(o=%s): asset → %s", o, asset)
        asset = resolve_ref_to_asset(**attrs.asdict(o), session=self._session)
        autoapi_log.debug("<<< Exiting _resolve_asset_ref(o=%s)", o)
        return asset.to_serialized() if asset else None

    def _resolve_asset_alias(self, o: SerializedAssetAlias) -> list[SerializedAsset]:
        autoapi_log.debug(">>> Entering _resolve_asset_alias(o=%s)", o)
        autoapi_log.debug("_resolve_asset_alias(self=%s,o=%s): asset_models → %s", self, o, asset_models)
        autoapi_log.debug("_resolve_asset_alias(o=%s): asset_models → %s", o, asset_models)
        asset_models = expand_alias_to_assets(o.name, session=self._session)
        autoapi_log.debug("<<< Exiting _resolve_asset_alias(o=%s)", o)
        return [m.to_serialized() for m in asset_models]

    @functools.singledispatchmethod
    def run(self, o: SerializedAssetBase, statuses: dict[SerializedAssetUniqueKey, bool]) -> bool:
        autoapi_log.debug(">>> Entering run(o=%s,statuses=%s)", o, statuses)
        autoapi_log.debug("<<< Exiting run(o=%s,statuses=%s)", o, statuses)
        raise NotImplementedError(f"can not evaluate {o!r}")

    @run.register
    def _(self, o: SerializedAsset, statuses: dict[SerializedAssetUniqueKey, bool]) -> bool:
        return statuses.get(SerializedAssetUniqueKey.from_asset(o), False)

    autoapi_log.debug(">>> Entering _(o=%s,statuses=%s)", o, statuses)
    autoapi_log.debug("<<< Exiting _(o=%s,statuses=%s)", o, statuses)
    @run.register
    def _(self, o: SerializedAssetRef, statuses: dict[SerializedAssetUniqueKey, bool]) -> bool:
        autoapi_log.debug(">>> Entering _(o=%s,statuses=%s)", o, statuses)
        if asset := self._resolve_asset_ref(o):
            return self.run(asset, statuses)
        return False

    @run.register
    def _(self, o: SerializedAssetAlias, statuses: dict[SerializedAssetUniqueKey, bool]) -> bool:
        return any(self.run(x, statuses) for x in self._resolve_asset_alias(o))

    @run.register
    def _(self, o: SerializedAssetBooleanCondition, statuses: dict[SerializedAssetUniqueKey, bool]) -> bool:
        return type(o).agg_func(self.run(x, statuses) for x in o.objects)
