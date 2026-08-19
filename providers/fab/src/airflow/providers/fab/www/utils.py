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
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from airflow.api_fastapi.app import get_auth_manager
from airflow.providers.common.compat.sdk import conf
from airflow.providers.fab.www.security.permissions import (
    ACTION_CAN_ACCESS_MENU,
    ACTION_CAN_CREATE,
    ACTION_CAN_DELETE,
    ACTION_CAN_EDIT,
    ACTION_CAN_READ,
)

if TYPE_CHECKING:
    from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager

# Convert methods to FAB action name.
# Keyed on ``str`` rather than ``ExtendedResourceMethod`` so that HTTP verbs
# not part of the auth model (e.g. PATCH) can be mapped to FAB actions
# without extending the enum.  See https://github.com/apache/airflow/issues/59510
_MAP_METHOD_NAME_TO_FAB_ACTION_NAME: dict[str, str] = {
    "POST": ACTION_CAN_CREATE,
    "GET": ACTION_CAN_READ,
    "PUT": ACTION_CAN_EDIT,
    "PATCH": ACTION_CAN_EDIT,
    "DELETE": ACTION_CAN_DELETE,
    "MENU": ACTION_CAN_ACCESS_MENU,
}
log = logging.getLogger(__name__)


def get_session_lifetime_config():
    """Get session timeout configs and handle outdated configs gracefully."""
    log.debug(">>> Entering get_session_lifetime_config()")
    session_lifetime_minutes = conf.get("fab", "session_lifetime_minutes", fallback=None)
    log.debug("get_session_lifetime_config(): session_lifetime_minutes → %s", session_lifetime_minutes)
    minutes_per_day = 24 * 60
    log.debug("get_session_lifetime_config(): minutes_per_day → %s", minutes_per_day)
    if not session_lifetime_minutes:
        session_lifetime_days = 30
        log.debug("get_session_lifetime_config(): session_lifetime_days → %s", session_lifetime_days)
        session_lifetime_minutes = minutes_per_day * session_lifetime_days

    log.debug("User session lifetime is set to %s minutes.", session_lifetime_minutes)

    log.debug("<<< Exiting get_session_lifetime_config()")
    return int(session_lifetime_minutes)


def get_fab_auth_manager() -> FabAuthManager:
    log.debug(">>> Entering get_fab_auth_manager()")
    from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager

    auth_manager = get_auth_manager()
    log.debug("get_fab_auth_manager(): auth_manager → %s", auth_manager)
    if not isinstance(auth_manager, FabAuthManager):
        raise RuntimeError(
            "This functionality is only available with if FabAuthManager is configured as auth manager in the environment."
        )
    log.debug("<<< Exiting get_fab_auth_manager()")
    return auth_manager


def get_fab_action_from_method_map():
    """Return the map associating a method to a FAB action."""
    return _MAP_METHOD_NAME_TO_FAB_ACTION_NAME


def get_method_from_fab_action_map():
    """Return the map associating a FAB action to a method."""
    return {
        **{v: k for k, v in _MAP_METHOD_NAME_TO_FAB_ACTION_NAME.items()},
    }
