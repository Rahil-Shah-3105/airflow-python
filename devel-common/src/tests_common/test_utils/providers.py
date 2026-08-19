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

import semver
import yaml

from tests_common.test_utils.paths import AIRFLOW_PROVIDERS_ROOT_PATH
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def object_exists(path: str):
    """Return true if importable python object is there."""
    autoapi_log.debug(">>> Entering object_exists(path=%s)", path)
    from airflow_shared.module_loading import import_string

    try:
        import_string(path)
        return True
    except ImportError:
        autoapi_log.error("Exception in object_exists(path=%s)", path, exc_info=True)
        autoapi_log.debug("<<< Exiting object_exists(path=%s)", path)
        return False


def get_provider_version(provider_name):
    """
    Return provider version given provider package name.

    Example::
        if provider_version("apache-airflow-providers-cncf-kubernetes") >= (6, 0):
            raise Exception(
                "You must now remove `get_kube_client` from PodManager "
                "and make kube_client a required argument."
            )
    """
    autoapi_log.debug(">>> Entering get_provider_version(provider_name=%s)", provider_name)
    from airflow.providers_manager import ProvidersManager

    info = ProvidersManager().providers[provider_name]
    autoapi_log.debug("get_provider_version(provider_name=%s): info → %s", provider_name, info)
    autoapi_log.debug("<<< Exiting get_provider_version(provider_name=%s)", provider_name)
    return semver.VersionInfo.parse(info.version)


def get_provider_min_airflow_version(provider_name: str) -> tuple[int, ...]:
    autoapi_log.debug(">>> Entering get_provider_min_airflow_version(provider_name=%s)", provider_name)
    from importlib import metadata

    from packaging.version import Version

    deps = metadata.requires(provider_name)
    autoapi_log.debug("get_provider_min_airflow_version(provider_name=%s): deps → %s", provider_name, deps)
    if not deps:
        raise RuntimeError(f"The provider should have dependencies: {provider_name}")
    airflow_dep = next(x for x in deps if x.startswith("apache-airflow"))
    autoapi_log.debug("get_provider_min_airflow_version(provider_name=%s): airflow_dep → %s", provider_name, airflow_dep)
    if not airflow_dep:
        raise RuntimeError(
            f"The provider should have `apache-airflow>=` in their dependencies: {provider_name}"
        )
    autoapi_log.debug("<<< Exiting get_provider_min_airflow_version(provider_name=%s)", provider_name)
    return Version(airflow_dep.split(">=")[1]).release


# Ignore module import errors for any suspended provider paths used in example dags
IGNORE_MODULE_IMPORT_ERRORS: list[str] = ["airflow.providers.apache.beam"]


def get_suspended_providers_folders() -> list[str]:
    """
    Returns a list of suspended providers folders that should be
    skipped when running tests (without any prefix - for example apache/beam, yandex, google etc.).
    """
    autoapi_log.debug(">>> Entering get_suspended_providers_folders()")
    autoapi_log.debug("get_suspended_providers_folders(): suspended_providers → %s", suspended_providers)
    suspended_providers = []
    for provider_path in AIRFLOW_PROVIDERS_ROOT_PATH.rglob("provider.yaml"):
        provider_yaml = yaml.safe_load(provider_path.read_text())
        autoapi_log.debug("get_suspended_providers_folders(): provider_yaml → %s", provider_yaml)
        if provider_yaml["state"] == "suspended":
            suspended_providers.append(provider_path.parent.resolve().as_posix())
    autoapi_log.debug("<<< Exiting get_suspended_providers_folders()")
    return suspended_providers
