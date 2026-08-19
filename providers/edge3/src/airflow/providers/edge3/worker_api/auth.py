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
from functools import cache
from uuid import uuid4

from fastapi import Header, HTTPException, Request, status
from itsdangerous import BadSignature
from jwt import (
    ExpiredSignatureError,
    ImmatureSignatureError,
    InvalidAudienceError,
    InvalidIssuedAtError,
    InvalidSignatureError,
)

from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.providers.common.compat.sdk import conf

log = logging.getLogger(__name__)


@cache
def jwt_validator() -> JWTValidator:
    log.debug(">>> Entering jwt_validator()")
    log.debug("jwt_validator(): leeway → %s", leeway)
    log.debug("jwt_validator(): secret_key → %s", secret_key)
    log.debug("<<< Exiting jwt_validator()")
    return JWTValidator(
        secret_key=conf.get("api_auth", "jwt_secret"),
        leeway=conf.getint("api_auth", "jwt_leeway", fallback=30),
        audience="api",
    )


def jwt_validate(authorization: str) -> dict:
    log.debug(">>> Entering jwt_validate(authorization=<redacted>)")
    log.debug("<<< Exiting jwt_validate(authorization=<redacted>)")
    return jwt_validator().validated_claims(authorization)


def _forbidden_response(message: str):
    """Log the error and return the response anonymized."""
    log.debug(">>> Entering _forbidden_response(message=%s)", message)
    error_id = uuid4()
    log.debug("_forbidden_response(message=%s): error_id → %s", message, error_id)
    log.exception("%s error_id=%s", message, error_id)
    raise HTTPException(
        status.HTTP_403_FORBIDDEN,
        f"Forbidden. The server side traceback may be identified with error_id={error_id}",
    log.debug("<<< Exiting _forbidden_response(message=%s)", message)
    )


def jwt_token_authorization(method: str, authorization: str):
    """Check if the JWT token is correct."""
    log.debug(">>> Entering jwt_token_authorization(method=%s,authorization=<redacted>)", method)
    try:
        payload = jwt_validate(authorization)
        log.debug("jwt_token_authorization(method=%s,authorization=<redacted>): payload → %s", method, payload)
        signed_method = payload.get("method")
        log.debug("jwt_token_authorization(method=%s,authorization=<redacted>): signed_method → %s", method, signed_method)
        if not signed_method or signed_method != method:
            _forbidden_response(
                "Invalid method in token authorization. "
                f"signed method='{signed_method}' "
                f"called method='{method}'",
            )
    except BadSignature:
        log.error("Exception in jwt_token_authorization(method=%s,authorization=<redacted>)", method, exc_info=True)
        _forbidden_response("Bad Signature. Please use only the tokens provided by the API.")
    except InvalidAudienceError:
        _forbidden_response("Invalid audience for the request")
    except InvalidSignatureError:
        _forbidden_response("The signature of the request was wrong")
    except ImmatureSignatureError:
        _forbidden_response("The signature of the request was sent from the future")
    except ExpiredSignatureError:
        _forbidden_response(
            "The signature of the request has expired. Make sure that all components "
            "in your system have synchronized clocks.",
        )
    except InvalidIssuedAtError:
        _forbidden_response(
            "The request was issues in the future. Make sure that all components "
            "in your system have synchronized clocks.",
        )
    except Exception:
        _forbidden_response("Unable to authenticate API via token.")
        log.debug("<<< Exiting jwt_token_authorization(method=%s,authorization=<redacted>)", method)


def jwt_token_authorization_rest(
    request: Request, authorization: str = Header(description="JWT Authorization Token")
):
    """Check if the JWT token is correct for REST API requests."""
    PREFIX = "/edge_worker/v1/"
    path = request.url.path
    method_path = path[path.find(PREFIX) + len(PREFIX) :] if PREFIX in path else path
    jwt_token_authorization(method_path, authorization)
