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

from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class SimpleAuthManagerUser(BaseUser):
    """
    User model for users managed by the simple auth manager.

    :param username: The username
    :param role: The role associated to the user. If not provided, the user has no permission
    :param teams: The list of teams associated to the user
    """

    def __init__(self, *, username: str, role: str | None, teams: list[str] | None = None) -> None:
        autoapi_log.debug(">>> Entering __init__(username=%s,role=%s,teams=%s)", username, role, teams)
        autoapi_log.debug("__init__(self=%s,username=%s,role=%s,teams=%s): self.username → %s", self, username, role, teams, self.username)
        autoapi_log.debug("__init__(username=%s,role=%s,teams=%s): username → %s", username, role, teams, username)
        autoapi_log.debug("__init__(self=%s,username=%s,role=%s,teams=%s): self.teams → %s", self, username, role, teams, self.teams)
        autoapi_log.debug("__init__(self=%s,username=%s,role=%s,teams=%s): self.role → %s", self, username, role, teams, self.role)
        self.username = username
        self.role = role
        self.teams = teams or []
        autoapi_log.debug("<<< Exiting __init__(username=%s,role=%s,teams=%s)", username, role, teams)

    def get_id(self) -> str:
        autoapi_log.debug(">>> Entering get_id()")
        autoapi_log.debug("<<< Exiting get_id()")
        return self.username

    def get_name(self) -> str:
        autoapi_log.debug(">>> Entering get_name()")
        autoapi_log.debug("<<< Exiting get_name()")
        return self.username

    def __eq__(self, other):
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        if not isinstance(other, SimpleAuthManagerUser):
            return False
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return self.username == other.username and self.role == other.role and self.teams == other.teams

    def __hash__(self):
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash(self.username)
