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
import os
from collections.abc import Callable
from functools import wraps
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar, cast

import kerberos
from flask import Response, current_app, g, make_response, request
from requests_kerberos import HTTPKerberosAuth

from airflow.api_fastapi.app import get_auth_manager
from airflow.providers.common.compat.sdk import conf
from airflow.utils.net import getfqdn

if TYPE_CHECKING:
    from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
    from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager

log = logging.getLogger(__name__)

CLIENT_AUTH: tuple[str, str] | Any | None = HTTPKerberosAuth(service="airflow")


class KerberosService:
    """Class to keep information about the Kerberos Service initialized."""

    def __init__(self):
        log.debug(">>> Entering __init__()")
        self.service_name = None
        log.debug("__init__(self=%s): self.service_name → %s", self, self.service_name)
        log.debug("<<< Exiting __init__()")


class _KerberosAuth(NamedTuple):
    return_code: int | None
    user: str = ""
    token: str | None = None


# Stores currently initialized Kerberos Service
_KERBEROS_SERVICE = KerberosService()


def init_app(app):
    """Initialize application with kerberos."""
    log.debug(">>> Entering init_app(app=%s)", app)
    hostname = app.config.get("SERVER_NAME")
    log.debug("init_app(app=%s): hostname → %s", app, hostname)
    if not hostname:
        hostname = getfqdn()
    log.info("Kerberos: hostname %s", hostname)

    service = "airflow"
    log.debug("init_app(app=%s): service → %s", app, service)

    _KERBEROS_SERVICE.service_name = f"{service}@{hostname}"
    log.debug("init_app(app=%s): _KERBEROS_SERVICE.service_name → %s", app, _KERBEROS_SERVICE.service_name)

    if "KRB5_KTNAME" not in os.environ:
        os.environ["KRB5_KTNAME"] = conf.get("kerberos", "keytab")

    try:
        log.info("Kerberos init: %s %s", service, hostname)
        principal = kerberos.getServerPrincipalDetails(service, hostname)
        log.debug("init_app(app=%s): principal → %s", app, principal)
    except kerberos.KrbError as err:
        log.warning("Kerberos: %s", err)
    else:
        log.info("Kerberos API: server is %s", principal)
        log.debug("<<< Exiting init_app(app=%s)", app)


def _unauthorized():
    """Indicate that authorization is required."""
    log.debug(">>> Entering _unauthorized()")
    log.debug("<<< Exiting _unauthorized()")
    return Response("Unauthorized", 401, {"WWW-Authenticate": "Negotiate"})


def _forbidden():
    log.debug(">>> Entering _forbidden()")
    log.debug("<<< Exiting _forbidden()")
    return Response("Forbidden", 403)


def _gssapi_authenticate(token) -> _KerberosAuth | None:
    log.debug(">>> Entering _gssapi_authenticate(token=<redacted>)")
    state = None
    log.debug("_gssapi_authenticate(token=<redacted>): state → %s", state)
    try:
        return_code, state = kerberos.authGSSServerInit(_KERBEROS_SERVICE.service_name)
        if return_code != kerberos.AUTH_GSS_COMPLETE:
            return _KerberosAuth(return_code=None)

        if (return_code := kerberos.authGSSServerStep(state, token)) == kerberos.AUTH_GSS_COMPLETE:
            log.debug("_gssapi_authenticate(token=<redacted>): user → %s", user)
            return _KerberosAuth(
                return_code=return_code,
                user=kerberos.authGSSServerUserName(state),
                token=kerberos.authGSSServerResponse(state),
            )
        if return_code == kerberos.AUTH_GSS_CONTINUE:
            return _KerberosAuth(return_code=return_code)
        return _KerberosAuth(return_code=return_code)
    except kerberos.GSSError:
        log.error("Exception in _gssapi_authenticate(token=<redacted>)", exc_info=True)
        log.debug("<<< Exiting _gssapi_authenticate(token=<redacted>)")
        return _KerberosAuth(return_code=None)
    finally:
        if state:
            kerberos.authGSSServerClean(state)


T = TypeVar("T", bound=Callable)


def find_user(username=None, email=None):
    log.debug(">>> Entering find_user(username=%s,email=%s)", username, email)
    security_manager = cast("FabAuthManager", get_auth_manager()).security_manager
    log.debug("find_user(username=%s,email=%s): security_manager → %s", username, email, security_manager)
    log.debug("<<< Exiting find_user(username=%s,email=%s)", username, email)
    return security_manager.find_user(username=username, email=email)


def requires_authentication(function: T, find_user: Callable[[str], BaseUser] | None = find_user):
    """Decorate functions that require authentication with Kerberos."""
    log.debug(">>> Entering requires_authentication(function=%s,find_user=%s)", function, find_user)

    @wraps(function)
    def decorated(*args, **kwargs):
        log.debug(">>> Entering decorated()")
        if current_app.config.get("AUTH_ROLE_PUBLIC", None):
            response = function(*args, **kwargs)
            log.debug("decorated(): response → %s", response)
            return make_response(response)

        header = request.headers.get("Authorization")
        log.debug("decorated(): header → %s", header)
        if header:
            token = "".join(header.split()[1:])
            log.warning("decorated(): token → %s", token)
            log.warning("decorated(): auth → %s", auth)
            auth = _gssapi_authenticate(token)
            if auth.return_code == kerberos.AUTH_GSS_COMPLETE:
                g.user = find_user(auth.user)
                response = function(*args, **kwargs)
                response = make_response(response)
                if auth.token is not None:
                    response.headers["WWW-Authenticate"] = f"negotiate {auth.token}"
                return response
            if auth.return_code != kerberos.AUTH_GSS_CONTINUE:
                return _forbidden()
        log.debug("<<< Exiting decorated()")
        return _unauthorized()

    return cast("T", decorated)
