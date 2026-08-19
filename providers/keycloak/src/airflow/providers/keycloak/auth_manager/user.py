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
log = logging.getLogger(__name__)


class KeycloakAuthManagerUser(BaseUser):
    """User model for users managed by Keycloak auth manager."""

    def __init__(self, *, user_id: str, name: str, access_token: str, refresh_token: str | None) -> None:
        log.debug(">>> Entering __init__(user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>)", user_id, name)
        self.user_id = user_id
        log.debug("__init__(self=%s,user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>): self.user_id → %s", self, user_id, name, self.user_id)
        self.name = name
        log.debug("__init__(user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>): self.name → %s", user_id, name, self.name)
        log.debug("__init__(self=%s,user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>): self.name → %s", self, user_id, name, self.name)
        self.access_token = access_token
        log.debug("__init__(self=%s,user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>): self.access_token → %s", self, user_id, name, self.access_token)
        self.refresh_token = refresh_token
        log.debug("__init__(self=%s,user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>): self.refresh_token → %s", self, user_id, name, self.refresh_token)
        log.debug("<<< Exiting __init__(user_id=%s,name=%s,access_token=<redacted>,refresh_token=<redacted>)", user_id, name)

    def get_id(self) -> str:
        log.debug(">>> Entering get_id()")
        log.debug("<<< Exiting get_id()")
        return self.user_id

    def get_name(self) -> str:
        log.debug(">>> Entering get_name()")
        log.debug("<<< Exiting get_name()")
        return self.name
