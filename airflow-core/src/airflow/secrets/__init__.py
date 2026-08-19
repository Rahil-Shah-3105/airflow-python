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
"""
The Secrets framework provides a means of getting connection objects from various sources.

The following sources are available:

* Environment variables
* Metastore database
* Local Filesystem Secrets Backend
"""

from __future__ import annotations

from airflow.utils.deprecation_tools import add_deprecated_classes

__all__ = ["BaseSecretsBackend", "DEFAULT_SECRETS_SEARCH_PATH"]

from airflow.secrets.base_secrets import (
    DEFAULT_SECRETS_SEARCH_PATH as DEFAULT_SECRETS_SEARCH_PATH,
    BaseSecretsBackend,
)
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

__deprecated_classes = {
    "cache": {
        "SecretCache": "airflow.sdk.execution_time.cache.SecretCache",
    },
}
add_deprecated_classes(__deprecated_classes, __name__)


def __getattr__(name):
    autoapi_log.debug(">>> Entering __getattr__(name=%s)", name)
    if name == "DEFAULT_SECRETS_SEARCH_PATH_WORKERS":
        import warnings

        from airflow.utils.deprecation_tools import DeprecatedImportWarning

        autoapi_log.debug("__getattr__(name=%s): stacklevel → %s", name, stacklevel)
        warnings.warn(
            "airflow.secrets.DEFAULT_SECRETS_SEARCH_PATH_WORKERS is moved to the Task SDK. "
            "Use airflow.sdk.execution_time.secrets.DEFAULT_SECRETS_SEARCH_PATH_WORKERS instead.",
            DeprecatedImportWarning,
            stacklevel=2,
        )
        try:
            from airflow.sdk.execution_time.secrets import DEFAULT_SECRETS_SEARCH_PATH_WORKERS

            return DEFAULT_SECRETS_SEARCH_PATH_WORKERS
        except (ImportError, AttributeError):
            autoapi_log.error("Exception in __getattr__(name=%s)", name, exc_info=True)
            # Back-compat for older Task SDK clients
            autoapi_log.debug("<<< Exiting __getattr__(name=%s)", name)
            return [
                "airflow.secrets.environment_variables.EnvironmentVariablesBackend",
            ]

    raise AttributeError(f"module '{__name__}' has no attribute '{name}'")
