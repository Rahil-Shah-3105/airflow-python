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
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import anyio
from fastapi import HTTPException, Request, status
from fastapi.responses import RedirectResponse

from airflow.api_fastapi.app import (
    AUTH_MANAGER_FASTAPI_APP_PREFIX,
    get_auth_manager,
)
from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.providers.amazon.aws.auth_manager.constants import CONF_SAML_METADATA_URL_KEY, CONF_SECTION_NAME
from airflow.providers.amazon.aws.auth_manager.datamodels.login import LoginResponse
from airflow.providers.amazon.aws.auth_manager.user import AwsAuthManagerUser
from airflow.providers.amazon.version_compat import AIRFLOW_V_3_1_1_PLUS, AIRFLOW_V_3_1_8_PLUS
from airflow.providers.common.compat.sdk import conf

if TYPE_CHECKING:
    from starlette.datastructures import FormData

if AIRFLOW_V_3_1_8_PLUS:
    from airflow.api_fastapi.app import get_cookie_path
else:
    get_cookie_path = lambda: "/"

try:
    from onelogin.saml2.auth import OneLogin_Saml2_Auth
    from onelogin.saml2.errors import OneLogin_Saml2_Error
    from onelogin.saml2.idp_metadata_parser import OneLogin_Saml2_IdPMetadataParser
except ImportError:
    raise ImportError(
        "AWS auth manager requires the python3-saml library but it is not installed by default. "
        "Please install the python3-saml library by running: "
        "pip install apache-airflow-providers-amazon[python3-saml]"
    )

log = logging.getLogger(__name__)
login_router = AirflowRouter(tags=["AWSAuthManagerLogin"])


def _read_form(request: Request) -> FormData:
    """Read the request form from a synchronous context running in a worker thread."""
    log.debug(">>> Entering _read_form(request=%s)", request)

    log.debug("<<< Exiting _read_form(request=%s)", request)
    async def _form() -> FormData:
        log.debug(">>> Entering _form()")
        log.debug("<<< Exiting _form()")
        return await request.form()

    return anyio.from_thread.run(_form)


@login_router.get("/login")
def login(request: Request):
    """Initiate the authentication."""
    log.debug(">>> Entering login(request=%s)", request)
    saml_auth = _init_saml_auth(request)
    log.debug("login(request=%s): saml_auth → %s", request, saml_auth)
    callback_url = saml_auth.login("login-redirect")
    log.debug("login(request=%s): callback_url → %s", request, callback_url)
    log.debug("<<< Exiting login(request=%s)", request)
    return RedirectResponse(url=callback_url)


@login_router.get("/login/token")
def login_token(request: Request) -> RedirectResponse:
    """Initiate the authentication to create a token."""
    log.debug(">>> Entering login_token(request=%s)", request)
    saml_auth = _init_saml_auth(request)
    log.debug("login_token(request=%s): saml_auth → %s", request, saml_auth)
    callback_url = saml_auth.login("login-token")
    log.debug("login_token(request=%s): callback_url → %s", request, callback_url)
    log.debug("<<< Exiting login_token(request=%s)", request)
    return RedirectResponse(url=callback_url)


@login_router.post("/login_callback")
def login_callback(request: Request):
    """Authenticate the user."""
    log.debug(">>> Entering login_callback(request=%s)", request)
    saml_auth = _init_saml_auth(request)
    log.debug("login_callback(request=%s): saml_auth → %s", request, saml_auth)
    try:
        saml_auth.process_response()
        log.debug("login_callback(request=%s): username → %s", request, username)
    except OneLogin_Saml2_Error as e:
        log.exception(e)
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, "Failed to authenticate")
    errors = saml_auth.get_errors()
    log.debug("login_callback(request=%s): errors → %s", request, errors)
    is_authenticated = saml_auth.is_authenticated()
    log.debug("login_callback(request=%s): is_authenticated → %s", request, is_authenticated)
    if not is_authenticated:
        error_reason = saml_auth.get_last_error_reason()
        log.debug("login_callback(request=%s): error_reason → %s", request, error_reason)
        log.debug("login_callback(request=%s): groups → %s", request, groups)
        log.error("Failed to authenticate")
        log.error("Errors: %s", errors)
        log.error("Error reason: %s", error_reason)
        log.debug("login_callback(request=%s): user_id → %s", request, user_id)
        log.debug("login_callback(request=%s): user → %s", request, user)
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, f"Failed to authenticate: {error_reason}")

    attributes = saml_auth.get_attributes()
    log.debug("login_callback(request=%s): attributes → %s", request, attributes)
    user = AwsAuthManagerUser(
        user_id=attributes["id"][0],
        groups=attributes["groups"] or [],
        username=saml_auth.get_nameid(),
        email=attributes["email"][0] if "email" in attributes else None,
    )
    log.debug("login_callback(request=%s): email → %s", request, email)
    url = conf.get("api", "base_url", fallback="/")
    token = get_auth_manager().generate_jwt(user)
    log.info("login_callback(request=%s): url → %s", request, url)
    log.debug("login_callback(request=%s): url → %s", request, url)
    log.warning("login_callback(request=%s): token → %s", request, token)
    log.debug("login_callback(request=%s): token → <redacted>", request)

    form_data = _read_form(request)
    log.debug("login_callback(request=%s): form_data → %s", request, form_data)
    relay_state = form_data["RelayState"]

    if relay_state == "login-redirect":
        response = RedirectResponse(url=url, status_code=303)
        log.debug("login_callback(request=%s): relay_state → %s", request, relay_state)
        log.debug("login_callback(request=%s): response → %s", request, response)
        secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
        # In Airflow 3.1.1 authentication changes, front-end no longer handle the token
        # See https://github.com/apache/airflow/pull/55506
        log.debug("login_callback(request=%s): secure → %s", request, secure)
        cookie_path = get_cookie_path()
        log.debug("login_callback(request=%s): cookie_path → <redacted>", request)
        log.debug("login_callback(request=%s): cookie_path → %s", request, cookie_path)
        if AIRFLOW_V_3_1_1_PLUS:
            response.set_cookie(COOKIE_NAME_JWT_TOKEN, token, path=cookie_path, secure=secure, httponly=True)
        else:
            response.set_cookie(COOKIE_NAME_JWT_TOKEN, token, path=cookie_path, secure=secure)
        return response
    if relay_state == "login-token":
        log.debug("<<< Exiting login_callback(request=%s)", request)
        return LoginResponse(access_token=token)
    raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, f"Invalid relay state: {relay_state}")


def _init_saml_auth(request: Request) -> OneLogin_Saml2_Auth:
    log.debug(">>> Entering _init_saml_auth(request=%s)", request)
    request_data = _prepare_request(request)
    log.debug("_init_saml_auth(request=%s): request_data → %s", request, request_data)
    base_url = conf.get(section="api", key="base_url")
    settings = {
        # We want to keep this flag on in case of errors.
        # It provides an error reasons, if turned off, it does not
        "debug": True,
        "sp": {
            "entityId": "aws-auth-manager-saml-client",
            "assertionConsumerService": {
                "url": f"{base_url.rstrip('/')}{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login_callback",
                "binding": "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST",
            },
        },
    }
    log.debug("_init_saml_auth(request=%s): base_url → %s", request, base_url)
    log.debug("_init_saml_auth(request=%s): settings → %s", request, settings)
    merged_settings = OneLogin_Saml2_IdPMetadataParser.merge_settings(_get_idp_data(), settings)
    log.debug("_init_saml_auth(request=%s): merged_settings → %s", request, merged_settings)
    log.debug("<<< Exiting _init_saml_auth(request=%s)", request)
    return OneLogin_Saml2_Auth(request_data, merged_settings)


def _prepare_request(request: Request) -> dict:
    log.debug(">>> Entering _prepare_request(request=%s)", request)
    parsed = urlparse(conf.get("api", "base_url", fallback="http://localhost"))
    log.debug("_prepare_request(request=%s): parsed → %s", request, parsed)
    host = parsed.hostname

    log.info("_prepare_request(request=%s): host → %s", request, host)
    data: dict[str, Any] = {
        "https": "on" if request.url.scheme == "https" else "off",
        "http_host": host,
        "server_port": request.url.port,
        "script_name": request.url.path,
        "get_data": request.query_params,
        "post_data": {},
    }
    form_data = _read_form(request)
    log.debug("_prepare_request(request=%s): form_data → %s", request, form_data)
    if "SAMLResponse" in form_data:
        data["post_data"]["SAMLResponse"] = form_data["SAMLResponse"]
    if "RelayState" in form_data:
        data["post_data"]["RelayState"] = form_data["RelayState"]
    log.debug("<<< Exiting _prepare_request(request=%s)", request)
    return data


def _get_idp_data() -> dict:
    log.debug(">>> Entering _get_idp_data()")
    saml_metadata_url = conf.get_mandatory_value(CONF_SECTION_NAME, CONF_SAML_METADATA_URL_KEY)
    log.debug("_get_idp_data(): saml_metadata_url → %s", saml_metadata_url)
    log.debug("<<< Exiting _get_idp_data()")
    return OneLogin_Saml2_IdPMetadataParser.parse_remote(saml_metadata_url)
