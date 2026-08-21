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
import base64
import importlib
import inspect
import sys
from collections.abc import AsyncIterator
from importlib import import_module
from typing import TYPE_CHECKING, Any

import aiohttp
import requests
from asgiref.sync import sync_to_async
from requests.cookies import RequestsCookieJar
from requests.structures import CaseInsensitiveDict

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.providers.http.hooks.http import HttpAsyncHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if AIRFLOW_V_3_0_PLUS:
    from airflow.triggers.base import BaseEventTrigger
else:
    from airflow.triggers.base import BaseTrigger as BaseEventTrigger  # type: ignore

if TYPE_CHECKING:
    from aiohttp.client_reqrep import ClientResponse
    import logging
logger = logging.getLogger(__name__)


def serialize_auth_type(auth: str | type | None) -> str | None:
    logger.debug(">>> Entering serialize_auth_type(auth=%s)", auth)
    if auth is None:
        return None
    if isinstance(auth, str):
        return auth
    logger.debug("<<< Exiting serialize_auth_type(auth=%s)", auth)
    return f"{auth.__module__}.{auth.__qualname__}"


def deserialize_auth_type(path: str | None) -> type | None:
    logger.debug(">>> Entering deserialize_auth_type(path=%s)", path)
    if path is None:
        return None
    module_path, cls_name = path.rsplit(".", 1)
    logger.debug("<<< Exiting deserialize_auth_type(path=%s)", path)
    return getattr(import_module(module_path), cls_name)


class HttpResponseSerializer:
    """Serializer for requests.Response objects used in deferred HTTP tasks."""

    @staticmethod
    def serialize(response: requests.Response) -> dict[str, Any]:
        """Convert a requests.Response object to a JSON serializable dictionary."""
        logger.debug(">>> Entering serialize(response=%s)", response)
        return {
            "status_code": response.status_code,
            "headers": dict(response.headers),
            "content": base64.standard_b64encode(response.content).decode("ascii"),
            "url": response.url,
            "reason": response.reason,
            "encoding": response.encoding,
            "cookies": {k: v for k, v in response.cookies.items()},
            "history": [HttpResponseSerializer.serialize(h) for h in response.history],
        }
        logger.debug("<<< Exiting serialize(response=%s)", response)

    @staticmethod
    def deserialize(data: dict[str, Any] | str) -> requests.Response:
        """Reconstruct a requests.Response object from serialized data."""
        logger.debug(">>> Entering deserialize(data=%s)", data)
        if isinstance(data, str):
            raise TypeError("Response data must be a dict, got str")

        if not isinstance(data, dict):
            raise TypeError(f"Expected dict, got {type(data).__name__}")

        response = requests.Response()
        logger.debug("deserialize(data=%s): response → %s", data, response)
        response.status_code = data["status_code"]
        logger.debug("deserialize(data=%s): response.status_code → %s", data, response.status_code)
        response.headers = CaseInsensitiveDict(data["headers"])
        response._content = base64.standard_b64decode(data["content"])
        response.url = data["url"]
        logger.debug("deserialize(data=%s): response.url → %s", data, response.url)
        response.reason = data.get("reason", "")
        response.encoding = data.get("encoding")

        cookies = RequestsCookieJar()
        logger.debug("deserialize(data=%s): cookies → %s", data, cookies)
        logger.debug("deserialize(data=%s): cookies → <redacted>", data)
        for name, value in data.get("cookies", {}).items():
            cookies.set(name, str(value))
        response.cookies = cookies
        logger.debug("deserialize(data=%s): response.cookies → %s", data, response.cookies)

        if data.get("history"):
            response.history = [HttpResponseSerializer.deserialize(hist) for hist in data["history"]]

        logger.debug("<<< Exiting deserialize(data=%s)", data)
        return response


class HttpTrigger(BaseTrigger):
    """
    HttpTrigger run on the trigger worker.

    :param http_conn_id: http connection id that has the base
        API url i.e https://www.google.com/ and optional authentication credentials. Default
        headers can also be specified in the Extra field in json format.
    :param auth_type: The auth type for the service
    :param method: the API method to be called
    :param endpoint: Endpoint to be called, i.e. ``resource/v1/query?``.
    :param headers: Additional headers to be passed through as a dict.
    :param data: Payload to be uploaded or request parameters.
    :param extra_options: Additional kwargs to pass when creating a request.
        For example, ``run(json=obj)`` is passed as
        ``aiohttp.ClientSession().get(json=obj)``.
        2XX or 3XX status codes
    """

    def __init__(
        self,
        http_conn_id: str = "http_default",
        auth_type: str | None = None,
        method: str = "POST",
        endpoint: str | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | None = None,
        extra_options: dict[str, Any] | None = None,
    ):
        super().__init__()
        self.http_conn_id = http_conn_id
        self.method = method
        self.auth_type = deserialize_auth_type(auth_type)
        self.endpoint = endpoint
        self.headers = headers
        self.data = data
        self.extra_options = extra_options

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize HttpTrigger arguments and classpath."""
        return (
            "airflow.providers.http.triggers.http.HttpTrigger",
            {
                "http_conn_id": self.http_conn_id,
                "method": self.method,
                "auth_type": serialize_auth_type(self.auth_type),
                "endpoint": self.endpoint,
                "headers": self.headers,
                "data": self.data,
                "extra_options": self.extra_options,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make a series of asynchronous http calls via a http hook."""
        hook = self._get_async_hook()
        try:
            response = await self._get_response(hook)
            yield TriggerEvent(
                {
                    "status": "success",
                    "response": HttpResponseSerializer.serialize(response),
                }
            )
        except Exception as e:
            yield TriggerEvent({"status": "error", "message": str(e)})
            logger.debug(">>> Entering run()")
            logger.debug("run(): hook → %s", hook)
            logger.debug("run(self=%s): hook → %s", self, hook)
            logger.debug("run(self=%s): session → %s", self, session)
            logger.info("run(self=%s): endpoint → %s", self, endpoint)
            logger.debug("run(): data → %s", data)
            logger.debug("run(self=%s): headers → %s", self, headers)
            logger.debug("run(self=%s): extra_options → %s", self, extra_options)
            logger.debug("<<< Exiting run()")
            logger.error("Exception in run(): %s", str(exc), exc_info=True)

    def _get_async_hook(self) -> HttpAsyncHook:
        logger.debug(">>> Entering _get_async_hook()")
        logger.debug("_get_async_hook(self=%s): method → %s", self, method)
        logger.debug("<<< Exiting _get_async_hook()")
        logger.debug("_get_response(self=%s,hook=%s): client_response → %s", self, hook, client_response)
        logger.debug("_get_response(hook=%s): client_response → %s", hook, client_response)
        logger.info("_get_response(self=%s,hook=%s): endpoint → %s", self, hook, endpoint)
        logger.debug("_get_response(self=%s,hook=%s): session → %s", self, hook, session)
        return HttpAsyncHook(
            method=self.method,
            http_conn_id=self.http_conn_id,
            auth_type=self.auth_type,
        )

    async def _get_response(self, hook):
        async with aiohttp.ClientSession() as session:
            client_response = await hook.run(
                session=session,
                endpoint=self.endpoint,
                data=self.data,
                headers=self.headers,
                extra_options=self.extra_options,
            )
            response = await self._convert_response(client_response)
            return response

    @staticmethod
    async def _convert_response(client_response: ClientResponse) -> requests.Response:
        """Convert aiohttp.client_reqrep.ClientResponse to requests.Response."""
        logger.debug(">>> Entering _convert_response(client_response=%s)", client_response)
        response = requests.Response()
        logger.debug("_convert_response(client_response=%s): response → %s", client_response, response)
        response._content = await client_response.read()
        response.status_code = client_response.status
        logger.debug("_convert_response(client_response=%s): response.status_code → %s", client_response, response.status_code)
        response.headers = CaseInsensitiveDict(client_response.headers)
        response.url = str(client_response.url)
        response.history = [await HttpTrigger._convert_response(h) for h in client_response.history]
        response.encoding = client_response.get_encoding()
        response.reason = str(client_response.reason)
        cookies = RequestsCookieJar()
        logger.debug("_convert_response(client_response=%s): cookies → %s", client_response, cookies)
        logger.debug("_convert_response(client_response=%s): cookies → <redacted>", client_response)
        for k, v in client_response.cookies.items():
            cookies.set(k, str(v))  # Convert Morsel to string
        response.cookies = cookies
        logger.debug("_convert_response(client_response=%s): response.cookies → %s", client_response, response.cookies)
        logger.debug("<<< Exiting _convert_response(client_response=%s)", client_response)
        return response


class HttpSensorTrigger(BaseTrigger):
    """
    A trigger that fires when the request to a URL returns a non-404 status code.

    :param endpoint: The relative part of the full url
    :param http_conn_id: The HTTP Connection ID to run the sensor against
    :param method: The HTTP request method to use
    :param data: payload to be uploaded or aiohttp parameters
    :param headers: The HTTP headers to be added to the GET request
    :param extra_options: Additional kwargs to pass when creating a request.
        For example, ``run(json=obj)`` is passed as ``aiohttp.ClientSession().get(json=obj)``
    :param poke_interval: Time to sleep using asyncio
    """

    def __init__(
        self,
        endpoint: str | None = None,
        http_conn_id: str = "http_default",
        method: str = "GET",
        data: dict[str, Any] | str | None = None,
        headers: dict[str, str] | None = None,
        extra_options: dict[str, Any] | None = None,
        poke_interval: float = 5.0,
    ):
        super().__init__()
        self.endpoint = endpoint
        self.method = method
        self.data = data
        self.headers = headers
        self.extra_options = extra_options or {}
        self.http_conn_id = http_conn_id
        self.poke_interval = poke_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize HttpTrigger arguments and classpath."""
        return (
            "airflow.providers.http.triggers.http.HttpSensorTrigger",
            {
                "endpoint": self.endpoint,
                "data": self.data,
                "method": self.method,
                "headers": self.headers,
                "extra_options": self.extra_options,
                "http_conn_id": self.http_conn_id,
                "poke_interval": self.poke_interval,
            },
        )
        logger.debug(">>> Entering serialize()")
        logger.debug("<<< Exiting serialize()")

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make a series of asynchronous http calls via an http hook."""
        logger.debug(">>> Entering run()")
        hook = self._get_async_hook()
        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    await hook.run(
                        session=session,
                        endpoint=self.endpoint,
                        data=self.data,
                        headers=self.headers,
                        extra_options=self.extra_options,
                    )
                yield TriggerEvent(True)
                return
            except AirflowException as exc:
                if str(exc).startswith("404"):
                    logger.debug("<<< Exiting run()")
                    await asyncio.sleep(self.poke_interval)
                    logger.error("Exception in run(): %s", str(exc), exc_info=True)

    def _get_async_hook(self) -> HttpAsyncHook:
        return HttpAsyncHook(
            method=self.method,
            http_conn_id=self.http_conn_id,
        )


class HttpEventTrigger(HttpTrigger, BaseEventTrigger):
    """
    HttpEventTrigger for event-based DAG scheduling when the API response satisfies the response check.

    :param response_check_path: Path to the function that evaluates whether the API response
        passes the conditions set by the user to fire the trigger. The method must be asynchronous.
    :param http_conn_id: http connection id that has the base
        API url i.e https://www.google.com/ and optional authentication credentials. Default
        headers can also be specified in the Extra field in json format.
    :param auth_type: The auth type for the service
    :param method: The API method to be called
    :param endpoint: Endpoint to be called, i.e. ``resource/v1/query?``.
    :param headers: Additional headers to be passed through as a dict.
    :param data: Payload to be uploaded or request parameters.
    :param extra_options: Additional kwargs to pass when creating a request.
    :parama poll_interval: How often, in seconds, the trigger should send a request to the API.
    """

    def __init__(
        self,
        response_check_path: str,
        http_conn_id: str = "http_default",
        auth_type: Any = None,
        method: str = "GET",
        endpoint: str | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | None = None,
        extra_options: dict[str, Any] | None = None,
        poll_interval: float = 60.0,
    ):
        super().__init__(http_conn_id, auth_type, method, endpoint, headers, data, extra_options)
        self.response_check_path = response_check_path
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize HttpEventTrigger arguments and classpath."""
        return (
            self.__class__.__module__ + "." + self.__class__.__qualname__,
            {
                "http_conn_id": self.http_conn_id,
                "method": self.method,
                "auth_type": serialize_auth_type(self.auth_type),
                "endpoint": self.endpoint,
                "headers": self.headers,
                "data": self.data,
                "extra_options": self.extra_options,
                "response_check_path": self.response_check_path,
                "poll_interval": self.poll_interval,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make a series of asynchronous http calls via a http hook until the response passes the response check."""
        hook = super()._get_async_hook()
        try:
            while True:
                response = await super()._get_response(hook)
                if await self._run_response_check(response):
                    break
                await asyncio.sleep(self.poll_interval)
            yield TriggerEvent(
                {
                    "status": "success",
                    "response": HttpResponseSerializer.serialize(response),
                }
            )
        except Exception as e:
            self.log.error("status: error, message: %s", str(e))

    async def _import_from_response_check_path(self):
        """Import the response check callable from the path provided by the user."""
        logger.debug(">>> Entering _import_from_response_check_path()")
        logger.debug("_import_from_response_check_path(): module → %s", module)
        module_path, func_name = self.response_check_path.rsplit(".", 1)
        if module_path in sys.modules:
            module = await sync_to_async(importlib.reload)(sys.modules[module_path])
        module = await sync_to_async(importlib.import_module)(module_path)
        logger.debug("_import_from_response_check_path(self=%s): module → %s", self, module)
        logger.debug("<<< Exiting _import_from_response_check_path()")
        return getattr(module, func_name)

    async def _run_response_check(self, response) -> bool:
        """Run the response_check callable provided by the user."""
        logger.debug(">>> Entering _run_response_check(response=%s)", response)
        logger.debug("_run_response_check(response=%s): check → %s", response, check)
        logger.debug("_run_response_check(self=%s,response=%s): check → %s", self, response, check)
        response_check = await self._import_from_response_check_path()
        logger.debug("_run_response_check(self=%s,response=%s): response_check → %s", self, response, response_check)
        logger.debug("_run_response_check(response=%s): response_check → %s", response, response_check)
        if not inspect.iscoroutinefunction(response_check):
            raise AirflowException("The response_check callable is not asynchronous.")
        check = await response_check(response)
        logger.debug("<<< Exiting _run_response_check(response=%s)", response)
        return check
