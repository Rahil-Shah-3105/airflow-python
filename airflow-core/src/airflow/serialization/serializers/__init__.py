#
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

"""Deprecated serializers module - moved to airflow.sdk.serde.serializers."""

from __future__ import annotations

import importlib
import warnings

from airflow.utils.deprecation_tools import DeprecatedImportWarning
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def __getattr__(name: str):
    """Redirect all submodule imports to airflow.sdk.serde.serializers with deprecation warning."""
    autoapi_log.debug(">>> Entering __getattr__(name=%s)", name)
    autoapi_log.debug("__getattr__(name=%s): stacklevel → %s", name, stacklevel)
    warnings.warn(
        f"`airflow.serialization.serializers.{name}` is deprecated. "
        f"Please use `airflow.sdk.serde.serializers.{name}` instead.",
        DeprecatedImportWarning,
        stacklevel=2,
    )
    try:
        autoapi_log.debug("<<< Exiting __getattr__(name=%s)", name)
        return importlib.import_module(f"airflow.sdk.serde.serializers.{name}")
    except ModuleNotFoundError:
        autoapi_log.error("Exception in __getattr__(name=%s)", name, exc_info=True)
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
