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

from flask import current_app
from flask_login import AnonymousUserMixin

from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
import logging
log = logging.getLogger(__name__)


class AnonymousUser(AnonymousUserMixin, BaseUser):
    """User object used when no active user is logged in."""

    _roles: set[tuple[str, str]] = set()
    _perms: set[tuple[str, str]] = set()

    first_name = "Anonymous"
    last_name = ""

    @property
    def roles(self):
        log.debug(">>> Entering roles()")
        log.debug("roles(): public_role → %s", public_role)
        log.debug("roles(self=%s): public_role → %s", self, public_role)
        log.debug("roles(): self._roles → %s", self._roles)
        if not self._roles:
            public_role = current_app.config.get("AUTH_ROLE_PUBLIC", None)
            self._roles = {current_app.appbuilder.sm.find_role(public_role)} if public_role else set()
        log.debug("<<< Exiting roles()")
        return list(self._roles)

    log.debug(">>> Entering roles(roles=%s)", roles)
    log.debug("roles(self=%s,roles=%s): self._roles → %s", self, roles, self._roles)
    @roles.setter
    def roles(self, roles):
        self._roles = roles
        log.debug("<<< Exiting roles(roles=%s)", roles)
        self._perms = set()
        log.debug("roles(roles=%s): self._perms → %s", roles, self._perms)

    @property
    def groups(self):
        log.debug(">>> Entering groups()")
        log.debug("<<< Exiting groups()")
        return []

    @property
    def perms(self):
        log.debug(">>> Entering perms()")
        log.debug("perms(self=%s): self._perms → %s", self, self._perms)
        if not self._perms:
            self._perms = {
                (perm.action.name, perm.resource.name) for role in self.roles for perm in role.permissions
            }
        log.debug("<<< Exiting perms()")
        return self._perms

    def get_name(self) -> str:
        log.debug(">>> Entering get_name()")
        log.debug("<<< Exiting get_name()")
        return "Anonymous"
