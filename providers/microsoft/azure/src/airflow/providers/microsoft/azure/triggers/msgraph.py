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

import json
import locale
from base64 import b64encode
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import datetime
from functools import cached_property
from json import JSONDecodeError
from typing import (
    TYPE_CHECKING,
    Any,
)
from uuid import UUID

import pendulum

from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from io import BytesIO

    from kiota_abstractions.request_adapter import RequestAdapter
    from msgraph_core import APIVersion
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class ResponseSerializer:
    """ResponseSerializer serializes the response as a string."""

    def __init__(self, encoding: str | None = None):
        logger.debug(">>> Entering __init__(encoding=%s)", encoding)
        logger.debug("__init__(encoding=%s): encoding → %s", encoding, encoding)
        self.encoding = encoding or locale.getpreferredencoding()
        logger.debug("<<< Exiting __init__(encoding=%s)", encoding)

    def serialize(self, response) -> str | None:
        logger.debug(">>> Entering serialize(response=%s)", response)
        def convert(value) -> str | None:
            logger.debug(">>> Entering convert(value=%s)", value)
            if value is not None:
                if isinstance(value, UUID):
                    return str(value)
                if isinstance(value, datetime):
                    return value.isoformat()
                if isinstance(value, pendulum.DateTime):
                    return value.to_iso8601_string()  # Adjust the format as needed
                raise TypeError(f"Object of type {type(value)} is not JSON serializable!")
            logger.debug("<<< Exiting convert(value=%s)", value)
            return None

        if response is not None:
            if isinstance(response, bytes):
                return b64encode(response).decode(self.encoding)
            with suppress(JSONDecodeError):
                return json.dumps(response, default=convert)
            return response
        logger.debug(">>> Entering serialize()")
        logger.debug("<<< Exiting serialize()")
        return None

    def deserialize(self, response) -> Any:
        logger.debug(">>> Entering deserialize(response=%s)", response)
        if isinstance(response, str):
            with suppress(JSONDecodeError):
                logger.error("Exception in deserialize(response=%s)", response, exc_info=True)
                response = json.loads(response)
                logger.debug("deserialize(response=%s): response → %s", response, response)
        logger.debug("<<< Exiting deserialize(response=%s)", response)
        return response


class MSGraphTrigger(BaseTrigger):
    """
    A Microsoft Graph API trigger which allows you to execute an async REST call to the Microsoft Graph API.

    :param url: The url being executed on the Microsoft Graph API (templated).
    :param response_type: The expected return type of the response as a string. Possible value are: `bytes`,
        `str`, `int`, `float`, `bool` and `datetime` (default is None).
    :param method: The HTTP method being used to do the REST call (default is GET).
    :param conn_id: The HTTP Connection ID to run the operator against (templated).
    :param timeout: The HTTP timeout being used by the `KiotaRequestAdapter` (default is None).
        When no timeout is specified or set to None then there is no HTTP timeout on each request.
    :param proxies: A dict defining the HTTP proxies to be used (default is None).
    :param scopes: The scopes to be used (default is ["https://graph.microsoft.com/.default"]).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as `v1.0` or `beta`.
    :param serializer: Class which handles response serialization (default is ResponseSerializer).
        Bytes will be base64 encoded into a string, so it can be stored as an XCom.
    """

    def __init__(
        self,
        url: str,
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        url_template: str | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | BytesIO | None = None,
        conn_id: str = KiotaRequestAdapterHook.default_conn_name,
        timeout: float | None = None,
        proxies: dict | None = None,
        scopes: str | list[str] | None = None,
        api_version: APIVersion | str | None = None,
        serializer: type[ResponseSerializer] = ResponseSerializer,
    ):
        super().__init__()
        self.conn_id = conn_id
        self.timeout = timeout
        self.proxies = proxies
        self.scopes = scopes
        self.api_version = api_version
        self.url = url
        self.response_type = response_type
        self.path_parameters = path_parameters
        self.url_template = url_template
        self.method = method
        self.query_parameters = query_parameters
        self.headers = headers
        self.data = data
        self.serializer: ResponseSerializer = self.resolve_type(serializer, default=ResponseSerializer)()

    @classmethod
    def resolve_type(cls, value: str | type, default) -> type:
        logger.debug(">>> Entering resolve_type(value=%s,default=%s)", value, default)
        if isinstance(value, str):
            with suppress(ImportError):
                logger.error("Exception in resolve_type(value=%s,default=%s)", value, default, exc_info=True)
                return import_string(value)
            return default
        logger.debug("<<< Exiting resolve_type(value=%s,default=%s)", value, default)
        return value or default

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the HttpTrigger arguments and classpath."""
        return (
            f"{self.__class__.__module__}.{self.__class__.__name__}",
            {
                "conn_id": self.conn_id,
                "timeout": self.timeout,
                "proxies": self.proxies,
                "scopes": self.scopes,
                "api_version": self.api_version,
                "serializer": f"{self.serializer.__class__.__module__}.{self.serializer.__class__.__name__}",
                "url": self.url,
                "path_parameters": self.path_parameters,
                "url_template": self.url_template,
                "method": self.method,
                "query_parameters": self.query_parameters,
                "headers": self.headers,
                "data": self.data,
                "response_type": self.response_type,
            },
        )

    def get_conn(self) -> RequestAdapter:
        """
        Initiate a new RequestAdapter connection.

        .. warning::
           This method is deprecated.
        """
        logger.debug(">>> Entering get_conn()")
        logger.debug("<<< Exiting get_conn()")
        return self.hook.get_conn()

    @cached_property
    def hook(self) -> KiotaRequestAdapterHook:
        logger.debug(">>> Entering hook()")
        logger.debug("hook(self=%s): conn_id → %s", self, conn_id)
        logger.debug("<<< Exiting hook()")
        return KiotaRequestAdapterHook(
            conn_id=self.conn_id,
            timeout=self.timeout,
            proxies=self.proxies,
            scopes=self.scopes,
            api_version=self.api_version,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make a series of asynchronous HTTP calls via a KiotaRequestAdapterHook."""
        logger.debug(">>> Entering run()")
        logger.info("run(self=%s): url → %s", self, url)
        logger.debug("run(self=%s): response → %s", self, response)
        try:
            response = await self.hook.run(
                url=self.url,
                response_type=self.response_type,
                path_parameters=self.path_parameters,
                method=self.method,
                query_parameters=self.query_parameters,
                headers=self.headers,
                data=self.data,
            )
            logger.debug("run(self=%s): response_type → %s", self, response_type)
            logger.debug("run(self=%s): path_parameters → %s", self, path_parameters)
            logger.debug("run(self=%s): method → %s", self, method)
            logger.debug("run(self=%s): query_parameters → %s", self, query_parameters)
            logger.debug("run(self=%s): headers → %s", self, headers)

            self.log.debug("response: %s", response)

            if response:
                response_type = type(response)

                self.log.debug("response type: %s", response_type)

                yield TriggerEvent(
                    {
                        "status": "success",
                        "type": f"{response_type.__module__}.{response_type.__name__}",
                        "response": self.serializer.serialize(response),
                    }
                )
            else:
                yield TriggerEvent(
                    {
                        "status": "success",
                        "type": None,
                        "response": None,
                    }
                )
        except Exception as e:
            self.log.exception("An error occurred: %s", e)
            logger.debug("<<< Exiting run()")
            yield TriggerEvent({"status": "failure", "message": str(e)})
