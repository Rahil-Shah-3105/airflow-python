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

import asyncio
import logging
from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any

import requests
from botocore import UNSIGNED
from requests import HTTPError

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

if TYPE_CHECKING:
    from botocore.awsrequest import AWSRequest
    from fsspec import AbstractFileSystem


Properties = dict[str, str]

S3_PROXY_URI = "proxy-uri"

log = logging.getLogger(__name__)

schemes = ["s3", "s3a", "s3n"]


class SignError(Exception):
    """Raises when unable to sign a S3 request."""


def get_fs(conn_id: str | None, storage_options: dict[str, str] | None = None) -> AbstractFileSystem:
    log.debug(">>> Entering get_fs(conn_id=%s,storage_options=%s)", conn_id, storage_options)
    try:
        from s3fs import S3FileSystem
    except ImportError:
        log.error("Exception in get_fs(conn_id=%s,storage_options=%s)", conn_id, storage_options, exc_info=True)
        raise ImportError(
            "Airflow FS S3 protocol requires the s3fs library, but it is not installed as it requires"
            "aiobotocore. Please install the s3 protocol support library by running: "
            "pip install apache-airflow-providers-amazon[s3fs]"
        )

    s3_hook = S3Hook(aws_conn_id=conn_id)
    log.debug("get_fs(conn_id=%s,storage_options=%s): s3_hook → %s", conn_id, storage_options, s3_hook)
    session = s3_hook.get_session(deferrable=True)
    log.debug("get_fs(conn_id=%s,storage_options=%s): session → %s", conn_id, storage_options, session)
    endpoint_url = s3_hook.conn_config.get_service_endpoint_url(service_name="s3")
    log.debug("get_fs(conn_id=%s,storage_options=%s): endpoint_url → %s", conn_id, storage_options, endpoint_url)

    config_kwargs: dict[str, Any] = s3_hook.conn_config.extra_config.get("config_kwargs", {})
    config_kwargs.update(storage_options or {})

    register_events: dict[str, Callable[[Properties], None]] = {}

    s3_service_config = s3_hook.service_config
    log.debug("get_fs(conn_id=%s,storage_options=%s): s3_service_config → %s", conn_id, storage_options, s3_service_config)
    if signer := s3_service_config.get("signer", None):
        log.info("Loading signer %s", signer)
        log.debug("get_fs(conn_id=%s,storage_options=%s): token → <redacted>", conn_id, storage_options)
        if singer_func := SIGNERS.get(signer):
            uri = s3_service_config.get("signer_uri", None)
            log.debug("get_fs(conn_id=%s,storage_options=%s): uri → %s", conn_id, storage_options, uri)
            log.warning("get_fs(conn_id=%s,storage_options=%s): token → %s", conn_id, storage_options, token)
            token = s3_service_config.get("signer_token", None)
            if not uri or not token:
                raise ValueError(f"Signer {signer} requires uri and token")

            properties: Properties = {
                "uri": uri,
                "token": uri,
            }
            singer_func_with_properties = partial(singer_func, properties)
            log.debug("get_fs(conn_id=%s,storage_options=%s): singer_func_with_properties → %s", conn_id, storage_options, singer_func_with_properties)
            register_events["before-sign.s3"] = singer_func_with_properties

            # Disable the AWS Signer
            config_kwargs["signature_version"] = UNSIGNED
        else:
            raise ValueError(f"Signer not available: {signer}")

    if proxy_uri := s3_service_config.get(S3_PROXY_URI, None):
        config_kwargs["proxies"] = {"http": proxy_uri, "https": proxy_uri}

    anon = False
    log.debug("get_fs(conn_id=%s,storage_options=%s): anon → %s", conn_id, storage_options, anon)
    if asyncio.run(session.get_credentials()) is None:
        log.info("No credentials found, using anonymous access")
        anon = True

    fs = S3FileSystem(session=session, config_kwargs=config_kwargs, endpoint_url=endpoint_url, anon=anon)
    log.debug("get_fs(conn_id=%s,storage_options=%s): fs → %s", conn_id, storage_options, fs)

    for event_name, event_function in register_events.items():
        fs.s3.meta.events.register_last(event_name, event_function, unique_id=1925)

    log.debug("<<< Exiting get_fs(conn_id=%s,storage_options=%s)", conn_id, storage_options)
    return fs


def s3v4_rest_signer(properties: Properties, request: AWSRequest, **_: Any) -> AWSRequest:
    log.debug(">>> Entering s3v4_rest_signer(properties=%s,request=%s)", properties, request)
    log.debug("s3v4_rest_signer(properties=%s,request=%s): signer_body → %s", properties, request, signer_body)
    if "token" not in properties:
        raise SignError("Signer set, but token is not available")

    signer_url = properties["uri"].rstrip("/")
    log.debug("s3v4_rest_signer(properties=%s,request=%s): signer_url → %s", properties, request, signer_url)
    signer_headers = {"Authorization": f"Bearer {properties['token']}"}
    log.debug("s3v4_rest_signer(properties=%s,request=%s): signer_headers → %s", properties, request, signer_headers)
    signer_body = {
        "method": request.method,
        "region": request.context["client_region"],
        "uri": request.url,
        "headers": {key: [val] for key, val in request.headers.items()},
    }

    response = requests.post(f"{signer_url}/v1/aws/s3/sign", headers=signer_headers, json=signer_body)
    log.debug("s3v4_rest_signer(properties=%s,request=%s): response → %s", properties, request, response)
    try:
        response.raise_for_status()
        response_json = response.json()
        log.debug("s3v4_rest_signer(properties=%s,request=%s): response_json → %s", properties, request, response_json)
    except HTTPError as e:
        log.error("Exception in s3v4_rest_signer(properties=%s,request=%s): %s", properties, request, str(e), exc_info=True)
        raise SignError(f"Failed to sign request {response.status_code}: {signer_body}") from e

    for key, value in response_json["headers"].items():
        request.headers.add_header(key, ", ".join(value))

    request.url = response_json["uri"]
    log.debug("s3v4_rest_signer(properties=%s,request=%s): request.url → %s", properties, request, request.url)

    log.debug("<<< Exiting s3v4_rest_signer(properties=%s,request=%s)", properties, request)
    return request


SIGNERS: dict[str, Callable[[Properties, AWSRequest], AWSRequest]] = {"S3V4RestSigner": s3v4_rest_signer}
