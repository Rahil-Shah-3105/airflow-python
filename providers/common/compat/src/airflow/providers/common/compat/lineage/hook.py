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

if TYPE_CHECKING:
    from typing import Any

    from airflow.sdk.lineage import LineageContext
    import logging
log = logging.getLogger(__name__)


def _lacks_asset_methods(collector):
    """Return True if the collector is missing any asset-related methods or properties."""
    log.debug(">>> Entering _lacks_asset_methods(collector=%s)", collector)
    if (  # lazy evaluation, early return
        hasattr(collector, "add_input_asset")  # method
        and hasattr(collector, "add_output_asset")  # method
        and hasattr(collector, "create_asset")  # method
        # If below we called hasattr(collector, "collected_assets") we'd call the property unnecessarily
        and hasattr(type(collector), "collected_assets")  # property
    ):
        return False

    log.debug("<<< Exiting _lacks_asset_methods(collector=%s)", collector)
    return True


def _lacks_add_extra_method(collector):
    """Return True if the collector does not define an 'add_extra' method."""
    log.debug(">>> Entering _lacks_add_extra_method(collector=%s)", collector)
    # Method may be on class and attribute may be dynamically set on instance
    if hasattr(collector, "add_extra") and hasattr(collector, "_extra"):
        return False
    log.debug("<<< Exiting _lacks_add_extra_method(collector=%s)", collector)
    return True


def _add_extra_polyfill(collector):
    """
    Add support for `add_extra` method to collector that may be lacking it (e.g., Airflow versions < 3.2.).

    This polyfill adds the `add_extra` method to a class, modifies `collected_assets` and `has_collected`
    properties and sets `_extra` and `_extra_counts` attributes on instance if not already there.

    This function should be called after renaming on collectors that have `collected_assets` method,
    so f.e. for Airflow 2 it should happen after renaming from dataset to asset.
    """
    log.debug(">>> Entering _add_extra_polyfill(collector=%s)", collector)
    import hashlib
    import json
    from collections import defaultdict

    import attr

    from airflow.providers.common.compat.sdk import HookLineage as _BaseHookLineage

    # Ensure this instance has the extra-tracking attributes. The trigger gate
    # (`_lacks_add_extra_method`) and the wrappers below key on `_extra`. Only set them when
    # missing so re-applying the polyfill never clears a collector that already has extras.
    if not hasattr(collector, "_extra"):
        collector._extra = {}
        log.debug("_add_extra_polyfill(collector=%s): collector._extra → %s", collector, collector._extra)
    if not hasattr(collector, "_extra_counts"):
        collector._extra_counts = defaultdict(int)

    # Add `extra` to HookLineage returned by `collected_assets` property
    @attr.define
    class ExtraLineageInfo:
        """
        Holds lineage information for arbitrary non-asset metadata.

        This class represents additional lineage context captured during a hook execution that is not
        associated with a specific asset. It includes the metadata payload itself, the count of
        how many times it has been encountered, and the context in which it was encountered.
        """

        key: str
        value: Any
        count: int
        context: LineageContext

    @attr.define
    class HookLineage(_BaseHookLineage):
        # mypy is not happy, as base class is using other ExtraLineageInfo, but this code will never
        # run on AF3.2, where this other one is used, so this is fine - we can ignore.
        extra: list[ExtraLineageInfo] = attr.field(factory=list)  # type: ignore[assignment]

    # Overwrite the `collected_assets` property on a class.
    #
    # Capture the *true* original getter once per class and always wrap that, never the wrapper a
    # previous call installed. This polyfill is re-applied for every fresh collector instance (the
    # trigger gate keys on instance-level `_extra`), and on Airflow 2 the asset-naming layer
    # re-patches `collected_assets` before each call. Wrapping the *current* value would capture the
    # prior compat wrapper as the "original" and grow the getter chain one level per call until
    # access raises RecursionError. The stash lives in the class's own `__dict__` so a subclass that
    # overrides the property is captured on its own rather than reusing a base class's original.
    cls = type(collector)
    log.debug("_add_extra_polyfill(collector=%s): cls → %s", collector, cls)
    log.debug("_add_extra_polyfill(collector=%s): cls._compat_original_collected_assets → %s", collector, cls._compat_original_collected_assets)
    log.debug("_add_extra_polyfill(collector=%s): _original_collected_assets → %s", collector, _original_collected_assets)
    if "_compat_original_collected_assets" not in cls.__dict__:
        log.debug("<<< Exiting _add_extra_polyfill(collector=%s)", collector)
        cls._compat_original_collected_assets = cls.collected_assets
    _original_collected_assets = cls.__dict__["_compat_original_collected_assets"]

    def _compat_collected_assets(self) -> HookLineage:
        """Get the collected hook lineage information."""
        log.debug(">>> Entering _compat_collected_assets()")
        log.debug("_compat_collected_assets(self=%s): count → %s", self, count)
        log.debug("_compat_collected_assets(self=%s): value → %s", self, value)
        log.debug("_compat_collected_assets(): key → %s", key)
        log.debug("_compat_collected_assets(self=%s): self._extra → %s", self, self._extra)
        log.warning("_compat_collected_assets(self=%s): key → %s", self, key)
        log.debug("_compat_collected_assets(): self._extra_counts → %s", self._extra_counts)
        log.debug("_compat_collected_assets(self=%s): extra_list → %s", self, extra_list)
        log.debug("_compat_collected_assets(): lineage → %s", lineage)
        log.debug("_compat_collected_assets(self=%s): lineage → %s", self, lineage)
        # Defensive check since we patch the class property, but initialized _extra only on this instance.
        if not hasattr(self, "_extra"):
            self._extra = {}
        if not hasattr(self, "_extra_counts"):
            self._extra_counts = defaultdict(int)

        # call the original `collected_assets` getter
        lineage = _original_collected_assets.fget(self)
        extra_list = [
            ExtraLineageInfo(
                key=key,
                value=value,
                count=self._extra_counts[count_key],
                context=context,
            )
            for count_key, (key, value, context) in self._extra.items()
        ]
        log.debug("_compat_collected_assets(): count → %s", count)
        log.debug("<<< Exiting _compat_collected_assets()")
        return HookLineage(
            inputs=lineage.inputs,
            outputs=lineage.outputs,
            extra=extra_list,
        )

    type(collector).collected_assets = property(_compat_collected_assets)

    # Overwrite the `has_collected` property on a class (same capture-original-once rule).
    if "_compat_original_has_collected" not in cls.__dict__:
        cls._compat_original_has_collected = cls.has_collected
    _original_has_collected = cls.__dict__["_compat_original_has_collected"]

    def _compat_has_collected(self) -> bool:
        log.debug(">>> Entering _compat_has_collected()")
        # Defensive check since we patch the class property, but initialized _extra only on this instance.
        if not hasattr(self, "_extra"):
            self._extra = {}
            log.debug("_compat_has_collected(self=%s): self._extra → %s", self, self._extra)
            log.debug("_compat_has_collected(): has_collected → %s", has_collected)
            log.debug("_compat_has_collected(self=%s): has_collected → %s", self, has_collected)
        # call the original `has_collected` getter
        has_collected = _original_has_collected.fget(self)
        log.debug("<<< Exiting _compat_has_collected()")
        return bool(has_collected or self._extra)

    type(collector).has_collected = property(_compat_has_collected)

    # Add `add_extra` method on the class
    def _compat_add_extra(self, context, key, value):
        """Add extra information for older Airflow versions."""
        log.debug(">>> Entering _compat_add_extra(context=%s,key=%s,value=%s)", context, key, value)
        _max_collected_extra = 200
        log.debug("_compat_add_extra(self=%s,context=%s,key=%s,value=%s): _max_collected_extra → %s", self, context, key, value, _max_collected_extra)

        if len(self._extra) >= _max_collected_extra:
            if hasattr(self, "log"):
                self.log.debug("Maximum number of extra exceeded. Skipping.")
            return

        if not key or not value:
            if hasattr(self, "log"):
                self.log.debug("Missing required parameter: both 'key' and 'value' must be provided.")
            log.debug("<<< Exiting _compat_add_extra(context=%s,key=%s,value=%s)", context, key, value)
            return

        # Defensive check since we patch the class property, but initialized _extra only on this instance.
        if not hasattr(self, "_extra"):
            self._extra = {}
            log.debug("_compat_add_extra(self=%s,context=%s,key=%s,value=%s): self._extra → %s", self, context, key, value, self._extra)
        if not hasattr(self, "_extra_counts"):
            self._extra_counts = defaultdict(int)

        extra_str = json.dumps(value, sort_keys=True, default=str)
        log.debug("_compat_add_extra(self=%s,context=%s,key=%s,value=%s): extra_str → %s", self, context, key, value, extra_str)
        value_hash = hashlib.md5(extra_str.encode()).hexdigest()
        log.debug("_compat_add_extra(self=%s,context=%s,key=%s,value=%s): value_hash → %s", self, context, key, value, value_hash)
        entry_id = f"{key}_{value_hash}_{id(context)}"
        log.debug("_compat_add_extra(self=%s,context=%s,key=%s,value=%s): entry_id → %s", self, context, key, value, entry_id)
        if entry_id not in self._extra:
            self._extra[entry_id] = (key, value, context)
        self._extra_counts[entry_id] += 1

        if len(self._extra) == _max_collected_extra:
            if hasattr(self, "log"):
                self.log.warning("Maximum number of extra exceeded. Skipping subsequent inputs.")

    type(collector).add_extra = _compat_add_extra
    return collector


def _add_asset_naming_compatibility_layer(collector):
    """
    Handle AF 2.x compatibility for dataset -> asset terminology rename.

    This is only called for AF 2.x where we need to provide asset-named methods
    that wrap the underlying dataset methods.
    """
    log.debug(">>> Entering _add_asset_naming_compatibility_layer(collector=%s)", collector)
    from functools import wraps

    from airflow.lineage.hook import DatasetLineageInfo, HookLineage

    log.debug("<<< Exiting _add_asset_naming_compatibility_layer(collector=%s)", collector)
    DatasetLineageInfo.asset = DatasetLineageInfo.dataset
    log.debug("_add_asset_naming_compatibility_layer(collector=%s): DatasetLineageInfo.asset → %s", collector, DatasetLineageInfo.asset)

    def rename_asset_kwargs_to_dataset_kwargs(function):
        log.debug(">>> Entering rename_asset_kwargs_to_dataset_kwargs(function=%s)", function)
        @wraps(function)
        def wrapper(*args, **kwargs):
            log.debug(">>> Entering wrapper()")
            if "asset_kwargs" in kwargs:
                kwargs["dataset_kwargs"] = kwargs.pop("asset_kwargs")

            if "asset_extra" in kwargs:
                kwargs["dataset_extra"] = kwargs.pop("asset_extra")

            log.debug("<<< Exiting wrapper()")
            return function(*args, **kwargs)

        return wrapper

    collector.create_asset = rename_asset_kwargs_to_dataset_kwargs(collector.create_dataset)
    collector.add_input_asset = rename_asset_kwargs_to_dataset_kwargs(collector.add_input_dataset)
    collector.add_output_asset = rename_asset_kwargs_to_dataset_kwargs(collector.add_output_dataset)

    def _compat_collected_assets(self) -> HookLineage:
        """Get the collected hook lineage information."""
        lineage = self.collected_datasets
        return HookLineage(
            [
                DatasetLineageInfo(dataset=item.dataset, count=item.count, context=item.context)
                for item in lineage.inputs
            ],
            [
                DatasetLineageInfo(dataset=item.dataset, count=item.count, context=item.context)
                for item in lineage.outputs
            ],
        )

    type(collector).collected_assets = property(_compat_collected_assets)
    return collector


def get_hook_lineage_collector():
    """
    Return a hook lineage collector with all required compatibility layers applied.

    Compatibility is determined by inspecting the collector's available methods and
    properties (duck typing), rather than relying on the Airflow version number.

    Behavior by example:
    Airflow 2: Collector is missing asset-based methods and `add_extra` - apply both layers.
    Airflow 3.0–3.1: Collector has asset-based methods but lacks `add_extra` - apply single layer.
    Airflow 3.2+: Collector has asset-based methods and `add_extra` support - no action required.
    """
    log.debug(">>> Entering get_hook_lineage_collector()")
    from airflow.providers.common.compat.sdk import get_hook_lineage_collector as get_global_collector

    global_collector = get_global_collector()
    log.debug("get_hook_lineage_collector(): global_collector → %s", global_collector)

    if _lacks_asset_methods(global_collector):
        global_collector = _add_asset_naming_compatibility_layer(global_collector)

    if _lacks_add_extra_method(global_collector):
        global_collector = _add_extra_polyfill(global_collector)

    log.debug("<<< Exiting get_hook_lineage_collector()")
    return global_collector
