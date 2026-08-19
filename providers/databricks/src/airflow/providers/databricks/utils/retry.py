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

from collections.abc import Callable, Mapping
from importlib import import_module
from typing import Any
import logging
log = logging.getLogger(__name__)


def get_serde_serialize() -> Callable[[Any], Any]:
    log.debug(">>> Entering get_serde_serialize()")
    try:
        return import_module("airflow.sdk.serde").serialize
    except ImportError:
        log.error("Exception in get_serde_serialize()", exc_info=True)
        log.debug("<<< Exiting get_serde_serialize()")
        return import_module("airflow.serialization.serde").serialize


def validate_deferrable_databricks_retry_args(retry_args: Mapping[str, Any] | None, *, owner: str) -> None:
    """Validate retry args that need to cross the trigger serialization boundary."""
    log.debug(">>> Entering validate_deferrable_databricks_retry_args(retry_args=%s,owner=%s)", retry_args, owner)
    if retry_args is None:
        log.debug("<<< Exiting validate_deferrable_databricks_retry_args(retry_args=%s,owner=%s)", retry_args, owner)
        return

    try:
        get_serde_serialize()(retry_args)
    except (AttributeError, RecursionError, TypeError, ValueError) as err:
        log.error("Exception in validate_deferrable_databricks_retry_args(retry_args=%s,owner=%s): %s", retry_args, owner, str(err), exc_info=True)
        raise ValueError(
            f"{owner} does not support non-serializable retry_args/databricks_retry_args "
            "when deferrable=True. "
            "Use Airflow-serializable values, remove callable retry strategies, or disable deferrable mode."
        ) from err
