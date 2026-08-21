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

from fastapi import HTTPException, status
from sqlalchemy import func, select
from werkzeug.security import generate_password_hash

from airflow.providers.fab.auth_manager.api_fastapi.datamodels.roles import Role
from airflow.providers.fab.auth_manager.api_fastapi.datamodels.users import (
    UserBody,
    UserCollectionResponse,
    UserPatchBody,
    UserResponse,
)
from airflow.providers.fab.auth_manager.api_fastapi.sorting import build_ordering
from airflow.providers.fab.auth_manager.models import User
from airflow.providers.fab.auth_manager.security_manager.override import FabAirflowSecurityManagerOverride
from airflow.providers.fab.www.utils import get_fab_auth_manager
import logging
log = logging.getLogger(__name__)


class FABAuthManagerUsers:
    """Service layer for FAB Auth Manager user operations."""

    @staticmethod
    def _resolve_roles(
        sm: FabAirflowSecurityManagerOverride, role_refs: list[Role] | None
    ) -> tuple[list, list[str]]:
        seen = set()
        roles: list = []
        missing: list[str] = []
        for r in role_refs or []:
            if r.name in seen:
                continue
            seen.add(r.name)
            role = sm.find_role(r.name)
            (roles if role else missing).append(role or r.name)
        return roles, missing

    @classmethod
    def get_user(cls, username: str) -> UserResponse:
        """Get a user by username."""
        log.debug(">>> Entering get_user(username=%s)", username)
        security_manager = get_fab_auth_manager().security_manager
        log.debug("get_user(cls=%s,username=%s): security_manager → %s", cls, username, security_manager)
        log.debug("get_user(username=%s): security_manager → %s", username, security_manager)
        user = security_manager.find_user(username=username)
        log.debug("get_user(username=%s): user → %s", username, user)
        log.debug("get_user(cls=%s,username=%s): user → %s", cls, username, user)
        if not user:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"The User with username `{username}` was not found",
            )
            log.debug("get_user(username=%s): detail → %s", username, detail)
            log.debug("get_user(cls=%s,username=%s): status_code → %s", cls, username, status_code)
            log.debug("get_user(cls=%s,username=%s): detail → %s", cls, username, detail)
        return UserResponse.model_validate(user)

    @classmethod
    def get_users(cls, *, order_by: str, limit: int, offset: int) -> UserCollectionResponse:
        """Get users with pagination and ordering."""
        log.debug(">>> Entering get_users(order_by=%s,limit=%s,offset=%s)", order_by, limit, offset)
        security_manager = get_fab_auth_manager().security_manager
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): security_manager → %s", cls, order_by, limit, offset, security_manager)
        log.debug("get_users(order_by=%s,limit=%s,offset=%s): security_manager → %s", order_by, limit, offset, security_manager)
        session = security_manager.session
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): session → %s", cls, order_by, limit, offset, session)

        total_entries = session.scalars(select(func.count(User.id))).one()
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): total_entries → %s", cls, order_by, limit, offset, total_entries)

        ordering = build_ordering(
            order_by,
            allowed={
                "id": User.id,
                "user_id": User.id,
                "first_name": User.first_name,
                "last_name": User.last_name,
                "username": User.username,
                "email": User.email,
                "active": User.active,
            },
        )
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): ordering → %s", cls, order_by, limit, offset, ordering)
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): allowed → %s", cls, order_by, limit, offset, allowed)

        stmt = select(User).order_by(ordering).offset(offset).limit(limit)
        log.debug("get_users(order_by=%s,limit=%s,offset=%s): stmt → %s", order_by, limit, offset, stmt)
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): stmt → %s", cls, order_by, limit, offset, stmt)
        users = session.scalars(stmt).unique().all()
        log.debug("get_users(cls=%s,order_by=%s,limit=%s,offset=%s): users → %s", cls, order_by, limit, offset, users)

        log.debug("<<< Exiting get_users(order_by=%s,limit=%s,offset=%s)", order_by, limit, offset)
        return UserCollectionResponse(
            users=[UserResponse.model_validate(u) for u in users],
            total_entries=total_entries,
        )

    @classmethod
    def create_user(cls, body: UserBody) -> UserResponse:
        log.debug(">>> Entering create_user(body=%s)", body)
        security_manager = get_fab_auth_manager().security_manager
        log.debug("create_user(body=%s): security_manager → %s", body, security_manager)
        log.debug("create_user(cls=%s,body=%s): security_manager → %s", cls, body, security_manager)

        existing_username = security_manager.find_user(username=body.username)
        log.debug("create_user(body=%s): existing_username → %s", body, existing_username)
        log.debug("create_user(cls=%s,body=%s): existing_username → %s", cls, body, existing_username)
        if existing_username:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Username `{body.username}` already exists. Use PATCH to update.",
            )
            log.debug("create_user(cls=%s,body=%s): status_code → %s", cls, body, status_code)
            log.debug("create_user(cls=%s,body=%s): detail → %s", cls, body, detail)
            log.debug("create_user(body=%s): detail → %s", body, detail)
        existing_email = security_manager.find_user(email=body.email)
        if existing_email:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"The email `{body.email}` is already taken.",
            )
            log.debug("create_user(cls=%s,body=%s): existing_email → %s", cls, body, existing_email)
            log.debug("create_user(body=%s): existing_email → %s", body, existing_email)

        roles_to_add, missing_role_names = cls._resolve_roles(security_manager, body.roles)
        if missing_role_names:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Unknown roles: {', '.join(repr(n) for n in missing_role_names)}",
            )
        if not roles_to_add:
            default_role = security_manager.find_role(security_manager.auth_user_registration_role)
            if default_role is None:
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="Default registration role is not configured or not found.",
                )
                log.debug("create_user(cls=%s,body=%s): default_role → %s", cls, body, default_role)
                log.debug("create_user(body=%s): default_role → %s", body, default_role)
            roles_to_add.append(default_role)

        created = security_manager.add_user(
            username=body.username,
            email=body.email,
            first_name=body.first_name,
            last_name=body.last_name,
            role=roles_to_add,
            password=body.password.get_secret_value(),
        )
        if not created:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Failed to add user `{body.username}`",
            )
            log.debug("create_user(body=%s): username → %s", body, username)
            log.debug("create_user(cls=%s,body=%s): created → %s", cls, body, created)
            log.debug("create_user(cls=%s,body=%s): username → %s", cls, body, username)
        return UserResponse.model_validate(created)

    @classmethod
    def update_user(cls, username: str, body: UserPatchBody, update_mask: str | None = None) -> UserResponse:
        """Update an existing user."""
        log.debug(">>> Entering update_user(username=%s,body=%s,update_mask=%s)", username, body, update_mask)
        log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): status_code → %s", cls, username, body, update_mask, status_code)
        security_manager = get_fab_auth_manager().security_manager
        log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): security_manager → %s", cls, username, body, update_mask, security_manager)
        log.debug("update_user(username=%s,body=%s,update_mask=%s): security_manager → %s", username, body, update_mask, security_manager)

        user = security_manager.find_user(username=username)
        log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user → %s", cls, username, body, update_mask, user)
        log.debug("update_user(username=%s,body=%s,update_mask=%s): user → %s", username, body, update_mask, user)
        if user is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"The User with username `{username}` was not found",
            )
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): detail → %s", cls, username, body, update_mask, detail)
            log.debug("update_user(username=%s,body=%s,update_mask=%s): detail → %s", username, body, update_mask, detail)

        if body.username is not None and body.username != username:
            if security_manager.find_user(username=body.username):
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"The username `{body.username}` already exists",
                )

        if body.email is not None and body.email != user.email:
            if security_manager.find_user(email=body.email):
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"The email `{body.email}` already exists",
                )

        all_fields = {"username", "email", "first_name", "last_name", "roles", "password"}
        log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): all_fields → %s", cls, username, body, update_mask, all_fields)
        log.debug("update_user(username=%s,body=%s,update_mask=%s): all_fields → %s", username, body, update_mask, all_fields)

        if update_mask is not None:
            fields_to_update = {f.strip() for f in update_mask.split(",") if f.strip()}
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): fields_to_update → %s", cls, username, body, update_mask, fields_to_update)
            invalid_fields = fields_to_update - all_fields
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): invalid_fields → %s", cls, username, body, update_mask, invalid_fields)
            if invalid_fields:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Unknown update masks: {', '.join(repr(f) for f in invalid_fields)}",
                )
        else:
            fields_to_update = all_fields

        if "roles" in fields_to_update and body.roles is not None:
            roles_to_update, missing_role_names = cls._resolve_roles(security_manager, body.roles)
            if missing_role_names:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Unknown roles: {', '.join(repr(n) for n in missing_role_names)}",
                )
            user.roles = roles_to_update
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user.roles → %s", cls, username, body, update_mask, user.roles)

        if "password" in fields_to_update and body.password is not None:
            user.password = generate_password_hash(body.password.get_secret_value())

        if "username" in fields_to_update and body.username is not None:
            user.username = body.username
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user.username → %s", cls, username, body, update_mask, user.username)
        if "email" in fields_to_update and body.email is not None:
            user.email = body.email
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user.email → %s", cls, username, body, update_mask, user.email)
        if "first_name" in fields_to_update and body.first_name is not None:
            user.first_name = body.first_name
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user.first_name → %s", cls, username, body, update_mask, user.first_name)
        if "last_name" in fields_to_update and body.last_name is not None:
            user.last_name = body.last_name
            log.debug("update_user(cls=%s,username=%s,body=%s,update_mask=%s): user.last_name → %s", cls, username, body, update_mask, user.last_name)

        security_manager.update_user(user)
        log.debug("<<< Exiting update_user(username=%s,body=%s,update_mask=%s)", username, body, update_mask)
        return UserResponse.model_validate(user)

    @classmethod
    def delete_user(cls, username: str) -> None:
        """Delete a user by username."""
        log.debug(">>> Entering delete_user(username=%s)", username)
        log.debug("delete_user(cls=%s,username=%s): status_code → %s", cls, username, status_code)
        security_manager = get_fab_auth_manager().security_manager
        log.debug("delete_user(cls=%s,username=%s): security_manager → %s", cls, username, security_manager)
        log.debug("delete_user(username=%s): security_manager → %s", username, security_manager)

        user = security_manager.find_user(username=username)
        log.debug("delete_user(cls=%s,username=%s): user → %s", cls, username, user)
        log.debug("delete_user(username=%s): user → %s", username, user)
        if user is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"The User with username `{username}` was not found",
            )
            log.debug("delete_user(cls=%s,username=%s): detail → %s", cls, username, detail)
            log.debug("delete_user(username=%s): detail → %s", username, detail)

        user.roles = []
        security_manager.session.delete(user)
        import time; __log_start = time.time()
        log.debug("<<< Exiting delete_user(username=%s)", username)
        security_manager.session.commit()
        log.info("delete_user(username)=%s: delete operation took %s ms", username, int((time.time() - __log_start) * 1000))
