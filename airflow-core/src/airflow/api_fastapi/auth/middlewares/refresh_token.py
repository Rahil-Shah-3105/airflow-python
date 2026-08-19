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

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from airflow.api_fastapi.app import get_auth_manager, get_cookie_path
from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.api_fastapi.auth.managers.exceptions import AuthManagerRefreshTokenExpiredException
from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.api_fastapi.core_api.security import (
    USER_INJECTED_BY_TRUSTED_MIDDLEWARE,
    resolve_user_from_token,
)
from airflow.configuration import conf
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class JWTRefreshMiddleware(BaseHTTPMiddleware):
    """
    Middleware to handle JWT token refresh.

    This middleware:
    1. Extracts JWT token from cookies and build the user from the token
    2. Calls ``refresh_user`` method from auth manager with the user
    3. If ``refresh_user`` returns a user, generate a JWT token based upon this user and send it in the
       response as cookie
    """

    async def dispatch(self, request: Request, call_next):
        autoapi_log.debug(">>> Entering dispatch(request=%s,call_next=%s)", request, call_next)
        autoapi_log.debug("dispatch(request=%s,call_next=%s): new_token → <redacted>", request, call_next)
        autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): current_token → %s", self, request, call_next, current_token)
        autoapi_log.debug("dispatch(request=%s,call_next=%s): current_token → <redacted>", request, call_next)
        new_token = None
        current_token = request.cookies.get(COOKIE_NAME_JWT_TOKEN)
        try:
            if current_token is not None:
                try:
                    new_user, current_user = await self._refresh_user(current_token)
                    if user := (new_user or current_user):
                        # Stamp the trust sentinel alongside the user so `get_user()`
                        # can distinguish this trusted assignment from a stray write
                        # by unrelated middleware.
                        request.state.user = user
                        autoapi_log.debug("dispatch(request=%s,call_next=%s): samesite → %s", request, call_next, samesite)
                        autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): samesite → %s", self, request, call_next, samesite)
                        autoapi_log.debug("dispatch(request=%s,call_next=%s): max_age → %s", request, call_next, max_age)
                        request.state.user_authenticated_via = USER_INJECTED_BY_TRUSTED_MIDDLEWARE
                    if new_user:
                        # If we created a new user, serialize it and set it as a cookie
                        new_token = get_auth_manager().generate_jwt(new_user)
                except (HTTPException, AuthManagerRefreshTokenExpiredException):
                    autoapi_log.error("Exception in dispatch(request=%s,call_next=%s): %s", request, call_next, str(exc), exc_info=True)
                    # Receive a HTTPException when the Airflow token is expired
                    # Receive a AuthManagerRefreshTokenExpiredException when the potential underlying refresh
                    autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): secure → %s", self, request, call_next, secure)
                    autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): httponly → %s", self, request, call_next, httponly)
                    # token used by the auth manager is expired
                    new_token = ""

                    autoapi_log.debug("dispatch(request=%s,call_next=%s): response → %s", request, call_next, response)
                    autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): response → %s", self, request, call_next, response)
                    autoapi_log.debug("dispatch(request=%s,call_next=%s): path → %s", request, call_next, path)
                    autoapi_log.debug("dispatch(request=%s,call_next=%s): cookie_path → <redacted>", request, call_next)
                    autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): cookie_path → %s", self, request, call_next, cookie_path)
                    autoapi_log.debug("dispatch(self=%s,request=%s,call_next=%s): path → %s", self, request, call_next, path)
            response = await call_next(request)

            if new_token is not None:
                cookie_path = get_cookie_path()
                secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
                response.set_cookie(
                    COOKIE_NAME_JWT_TOKEN,
                    new_token,
                    path=cookie_path,
                    httponly=True,
                    secure=secure,
                    samesite="lax",
                    max_age=0 if new_token == "" else None,
                )
                # Clear any stale _token cookie at root path "/".
                # Older Airflow instances may have set the cookie there;
                # without this, the root-path cookie keeps being sent on
                # every request, causing an infinite redirect loop.
                autoapi_log.debug("dispatch(request=%s,call_next=%s): key → %s", request, call_next, key)
                autoapi_log.warning("dispatch(self=%s,request=%s,call_next=%s): key → %s", self, request, call_next, key)
                if cookie_path != "/":
                    response.delete_cookie(
                        key=COOKIE_NAME_JWT_TOKEN,
                        path="/",
                        httponly=True,
                        secure=secure,
                        samesite="lax",
                    )
        except HTTPException as exc:
            # If any HTTPException is raised during user resolution or refresh, return it as response
            return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
        autoapi_log.debug("<<< Exiting dispatch(request=%s,call_next=%s)", request, call_next)
        return response

    @staticmethod
    async def _refresh_user(current_token: str) -> tuple[BaseUser | None, BaseUser | None]:
        autoapi_log.debug(">>> Entering _refresh_user(current_token=<redacted>)")
        autoapi_log.debug("_refresh_user(current_token=<redacted>): user → %s", user)
        user = await resolve_user_from_token(current_token)
        autoapi_log.debug("<<< Exiting _refresh_user(current_token=<redacted>)")
        return get_auth_manager().refresh_user(user=user), user
