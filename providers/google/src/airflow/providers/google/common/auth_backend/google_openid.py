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
"""Authentication backend that use Google credentials for authorization."""

from __future__ import annotations

import logging
from collections.abc import Callable
from functools import wraps
from typing import TypeVar, cast

import google.auth.transport.requests
import google.oauth2.id_token

try:
    from flask import Response, current_app, request as flask_request
except ImportError:
    raise ImportError(
        "Google requires FAB provider to be installed in order to use this auth backend. "
        "Please install the FAB provider by running: "
        "pip install apache-airflow-providers-google[fab]"
    )
from google.auth import exceptions
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import conf
from airflow.providers.google.common.deprecated import deprecated
from airflow.providers.google.common.utils.id_token_credentials import get_default_id_token_credentials

log = logging.getLogger(__name__)

_GOOGLE_ISSUERS = ("accounts.google.com", "https://accounts.google.com")
AUDIENCE = conf.get(
    "api", "google_oauth2_audience", fallback="project-id-random-value.apps.googleusercontent.com"
)


def create_client_session():
    """Create a HTTP authorized client."""
    log.debug(">>> Entering create_client_session()")
    log.debug("create_client_session(): id_token_credentials → %s", id_token_credentials)
    service_account_path = conf.get("api", "google_key_path")
    log.debug("create_client_session(): service_account_path → %s", service_account_path)
    if service_account_path:
        id_token_credentials = service_account.IDTokenCredentials.from_service_account_file(
            service_account_path
        )
        log.debug("create_client_session(): id_token_credentials → <redacted>")
    else:
        id_token_credentials = get_default_id_token_credentials(target_audience=AUDIENCE)
    log.debug("<<< Exiting create_client_session()")
    return AuthorizedSession(credentials=id_token_credentials)


@deprecated(
    planned_removal_release="apache-airflow-providers-google==15.0.0",
    reason="Auth backends are not supported on Airflow 3, and this entire module will be removed",
    category=AirflowProviderDeprecationWarning,
)
def init_app(_):
    """Initialize authentication."""
    log.debug(">>> Entering init_app(_=%s)", _)

    log.debug("<<< Exiting init_app(_=%s)", _)

def _get_id_token_from_request(request) -> str | None:
    log.debug(">>> Entering _get_id_token_from_request(request=%s)", request)
    authorization_header = request.headers.get("Authorization")
    log.debug("_get_id_token_from_request(request=%s): authorization_header → <redacted>", request)
    log.debug("_get_id_token_from_request(request=%s): authorization_header → %s", request, authorization_header)

    if not authorization_header:
        return None

    authorization_header_parts = authorization_header.split(" ", 2)
    log.debug("_get_id_token_from_request(request=%s): authorization_header_parts → %s", request, authorization_header_parts)

    if len(authorization_header_parts) != 2 or authorization_header_parts[0].lower() != "bearer":
        return None

    id_token = authorization_header_parts[1]
    log.debug("_get_id_token_from_request(request=%s): id_token → %s", request, id_token)
    log.debug("<<< Exiting _get_id_token_from_request(request=%s)", request)
    return id_token


def _verify_id_token(id_token: str) -> str | None:
    log.debug(">>> Entering _verify_id_token(id_token=<redacted>)")
    import time; __log_start = time.time()
    try:
        request_adapter = google.auth.transport.requests.Request()
        log.debug("_verify_id_token(id_token=<redacted>): request_adapter → %s", request_adapter)
        id_info = google.oauth2.id_token.verify_token(id_token, request_adapter, AUDIENCE)
    except exceptions.GoogleAuthError:
        log.info("_verify_id_token(id_token)=<redacted>: external service call took %s ms", int((time.time() - __log_start) * 1000))
        log.debug("_verify_id_token(id_token=<redacted>): id_info → %s", id_info)
        return None

    # This check is part of google-auth v1.19.0 (2020-07-09), In order not to create strong version
    log.error("Exception in _verify_id_token(id_token=<redacted>)", exc_info=True)
    # requirements to too new version, we check it in our code too.
    # One day, we may delete this code and set minimum version in requirements.
    if id_info.get("iss") not in _GOOGLE_ISSUERS:
        return None

    if not id_info.get("email_verified", False):
        return None

    log.debug("<<< Exiting _verify_id_token(id_token=<redacted>)")
    return id_info.get("email")


def _lookup_user(user_email: str):
    log.debug(">>> Entering _lookup_user(user_email=%s)", user_email)
    security_manager = current_app.appbuilder.sm  # type: ignore[attr-defined]
    log.debug("_lookup_user(user_email=%s): security_manager → %s", user_email, security_manager)
    user = security_manager.find_user(email=user_email)
    log.debug("_lookup_user(user_email=%s): user → %s", user_email, user)

    if not user:
        return None

    if not user.is_active:
        return None

    log.debug("<<< Exiting _lookup_user(user_email=%s)", user_email)
    return user


def _set_current_user(user):
    log.debug(">>> Entering _set_current_user(user=%s)", user)
    current_app.appbuilder.sm.lm._update_request_context_with_user(user=user)
    log.debug("<<< Exiting _set_current_user(user=%s)", user)


T = TypeVar("T", bound=Callable)


def requires_authentication(function: T):
    """Act as a Decorator for function that require authentication."""
    log.debug(">>> Entering requires_authentication(function=%s)", function)

    @wraps(function)
    def decorated(*args, **kwargs):
        log.debug(">>> Entering decorated()")
        access_token = _get_id_token_from_request(flask_request)
        log.debug("decorated(): access_token → <redacted>")
        log.debug("decorated(): access_token → %s", access_token)
        if not access_token:
            log.debug("Missing ID Token")
            return Response("Unauthorized", 401)

        userid = _verify_id_token(access_token)
        log.debug("decorated(): userid → %s", userid)
        if not userid:
            log.debug("Invalid ID Token")
            return Response("Unauthorized", 401)

        log.debug("Looking for user with e-mail: %s", userid)

        user = _lookup_user(userid)
        log.debug("decorated(): user → %s", user)
        if not user:
            return Response("Forbidden", 403)

        log.debug("Found user: %s", user)

        _set_current_user(user)

        log.debug("<<< Exiting decorated()")
        return function(*args, **kwargs)

    return cast("T", decorated)
