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

import asyncio
import inspect
import json
import warnings
from ast import literal_eval
from collections.abc import Callable
from contextlib import suppress
from http import HTTPStatus
from io import BytesIO
from json import JSONDecodeError
from types import TracebackType
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote, urljoin, urlparse

import httpx
from azure.core.credentials_async import AsyncTokenCredential
from azure.identity.aio import CertificateCredential, ClientSecretCredential
from httpx import AsyncHTTPTransport, Response, Timeout
from kiota_abstractions.api_error import APIError
from kiota_abstractions.method import Method
from kiota_abstractions.request_information import RequestInformation
from kiota_abstractions.response_handler import ResponseHandler
from kiota_abstractions.serialization import ParseNodeFactoryRegistry
from kiota_authentication_azure.azure_identity_authentication_provider import (
    AzureIdentityAuthenticationProvider,
)
from kiota_http.httpx_request_adapter import HttpxRequestAdapter
from kiota_http.middleware.options import ResponseHandlerOption
from kiota_serialization_json.json_parse_node_factory import JsonParseNodeFactory
from kiota_serialization_text.text_parse_node_factory import TextParseNodeFactory
from msgraph_core import APIVersion, GraphClientFactory
from msgraph_core._enums import NationalClouds

from airflow.exceptions import AirflowBadRequest, AirflowConfigException, AirflowProviderDeprecationWarning
from airflow.providers.common.compat.connection import get_async_connection
from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException, BaseHook, redact

if TYPE_CHECKING:
    from azure.core.pipeline.transport._requests_basic import RequestsTransport
    from kiota_abstractions.authentication import BaseBearerTokenAuthenticationProvider
    from kiota_abstractions.request_adapter import RequestAdapter
    from kiota_abstractions.response_handler import NativeResponseType
    from kiota_abstractions.serialization import ParsableFactory
    from kiota_authentication_azure.azure_identity_access_token_provider import (
        AzureIdentityAccessTokenProvider,
    )

    from airflow.providers.common.compat.sdk import Connection
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")

PaginationCallable = Callable[..., tuple[str, dict[str, Any] | None]]


def execute_callable(func: Callable, *args: Any, **kwargs: Any) -> Any:
    """Dynamically call a function by matching its signature to provided args/kwargs."""
    logger.debug(">>> Entering execute_callable(func=%s)", func)
    sig = inspect.signature(func)
    logger.debug("execute_callable(func=%s): sig → %s", func, sig)
    accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
    logger.debug("execute_callable(func=%s): accepts_kwargs → %s", func, accepts_kwargs)

    if not accepts_kwargs:
        # Only pass arguments the function explicitly declares
        filtered_kwargs = {k: v for k, v in kwargs.items() if k in sig.parameters}
        logger.debug("execute_callable(func=%s): filtered_kwargs → %s", func, filtered_kwargs)
    else:
        filtered_kwargs = kwargs

    try:
        sig.bind(*args, **filtered_kwargs)
    except TypeError as err:
        logger.error("Exception in execute_callable(func=%s): %s", func, str(err), exc_info=True)
        raise TypeError(
            f"Failed to bind arguments to function {func.__name__}: {err}\n"
            f"Expected parameters: {list(sig.parameters.keys())}\n"
            f"Provided kwargs: {list(kwargs.keys())}"
        ) from err

    logger.debug("<<< Exiting execute_callable(func=%s)", func)
    return func(*args, **filtered_kwargs)


class CachedAsyncTokenCredential(AsyncTokenCredential):  # type: ignore[misc]
    """
    Wraps an async Azure credential to prevent ``kiota`` from closing it after each token request.

    ``kiota_authentication_azure`` calls ``await credential.close()`` after every successful
    ``get_token`` call (see ``AzureIdentityAccessTokenProvider.get_authorization_token``).  That
    tears down the underlying ``AioHttpTransport`` session so the next request fails with
    "HTTP transport has already been closed".  Suppressing ``close()`` keeps the session alive
    for the lifetime of the cached ``RequestAdapter``.
    """

    def __init__(self, credential: ClientSecretCredential | CertificateCredential):
        logger.debug(">>> Entering __init__(credential=<redacted>)")
        self._credential = credential
        logger.debug("__init__(self=%s,credential=<redacted>): self._credential → %s", self, self._credential)
        logger.debug("<<< Exiting __init__(credential=<redacted>)")

    @property
    def _transport(self) -> RequestsTransport:
        logger.debug(">>> Entering _transport()")
        logger.debug("<<< Exiting _transport()")
        return self._credential._client._pipeline._transport

    @property
    def closed(self) -> bool:
        logger.debug(">>> Entering closed()")
        # _closed is set to True by AioHttpTransport.close(); check it first as it
        # is authoritative even when _has_been_opened is still False.
        if getattr(self._transport, "_closed", False):
            return True
        if not self._transport._has_been_opened and self._transport.session is None:
            return False
        if self._transport.session is not None:
            return self._transport.session.closed
        logger.debug("<<< Exiting closed()")
        return True

    async def __aenter__(self) -> AsyncTokenCredential:
        logger.debug(">>> Entering __aenter__()")
        logger.debug("<<< Exiting __aenter__()")
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: TracebackType | None = None,
    ) -> None:
        await self.close()

    async def get_token(self, *args: Any, **kwargs: Any) -> Any:
        logger.debug(">>> Entering get_token()")
        logger.debug("<<< Exiting get_token()")
        return await self._credential.get_token(*args, **kwargs)

    async def get_token_info(self, *args: Any, **kwargs: Any) -> Any:
        logger.debug(">>> Entering get_token_info()")
        logger.debug("<<< Exiting get_token_info()")
        return await self._credential.get_token_info(*args, **kwargs)  # type: ignore[union-attr]

    async def close(self) -> None:
        """Intentionally a no-op — the credential session is closed when the adapter is evicted."""
        logger.debug(">>> Entering close()")

        logger.debug("<<< Exiting close()")

class DefaultResponseHandler(ResponseHandler):
    """DefaultResponseHandler returns JSON payload or content in bytes or response headers."""

    @staticmethod
    def get_value(response: Response) -> Any:
        logger.debug(">>> Entering get_value(response=%s)", response)
        with suppress(JSONDecodeError, UnicodeDecodeError):
            logger.error("Exception in get_value(response=%s)", response, exc_info=True)
            return response.json()
        content = response.content
        logger.debug("get_value(response=%s): content → %s", response, content)
        if not content:
            return {key: value for key, value in response.headers.items()}
        logger.debug("<<< Exiting get_value(response=%s)", response)
        return content

    async def handle_response_async(
        self, response: NativeResponseType, error_map: dict[str, ParsableFactory] | None
    ) -> Any:
        """
        Invoke this callback method when a response is received.

        param response: The type of the native response object.
        param error_map: The error dict to use in case of a failed request.
        """
        resp: Response = cast("Response", response)
        value = self.get_value(resp)
        if resp.status_code not in {200, 201, 202, 204, 302}:
            message = value or resp.reason_phrase
            status_code = HTTPStatus(resp.status_code)
            if status_code == HTTPStatus.BAD_REQUEST:
                raise AirflowBadRequest(message)
            if status_code == HTTPStatus.NOT_FOUND:
                raise AirflowNotFoundException(message)
            raise AirflowException(message)
        return value


class KiotaRequestAdapterHook(BaseHook):
    """
    A Microsoft Graph API interaction hook, a Wrapper around KiotaRequestAdapter.

    https://github.com/microsoftgraph/msgraph-sdk-python-core

    :param conn_id: The HTTP Connection ID to run the trigger against.
    :param timeout: The HTTP timeout being used by the KiotaRequestAdapter (default is None).
        When no timeout is specified or set to None then no HTTP timeout is applied on each request.
    :param proxies: A Dict defining the HTTP proxies to be used (default is None).
    :param host: The host to be used (default is "https://graph.microsoft.com").
    :param scopes: The scopes to be used (default is ["https://graph.microsoft.com/.default"]).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as "v1.0" or "beta".
    """

    DEFAULT_HEADERS = {"Accept": "application/json;q=1"}
    DEFAULT_SCOPE = "https://graph.microsoft.com/.default"
    cached_request_adapters: dict[str, tuple[str, RequestAdapter]] = {}
    conn_type: str = "msgraph"
    conn_name_attr: str = "conn_id"
    default_conn_name: str = "msgraph_default"
    hook_name: str = "Microsoft Graph API"

    def __init__(
        self,
        conn_id: str = default_conn_name,
        timeout: float | None = None,
        proxies: dict | None = None,
        host: str | None = None,
        scopes: str | list[str] | None = None,
        api_version: APIVersion | str | None = None,
    ):
        super().__init__()
        self.conn_id = conn_id
        self.timeout = timeout
        self.proxies = proxies
        self.host = self._ensure_protocol(host)
        if isinstance(scopes, str):
            self.scopes = [scopes]
        else:
            self.scopes = scopes or [self.DEFAULT_SCOPE]
        self.api_version = self.resolve_api_version_from_value(api_version)
        self.allowed_netloc: str | None = None

    def _ensure_protocol(self, host: str | None, schema: str = "https") -> str | None:
        """Ensure URL has http:// or https:// protocol prefix."""
        logger.debug(">>> Entering _ensure_protocol(host=%s,schema=%s)", host, schema)
        if not host:
            return None

        if host.startswith(("http://", "https://")):
            return host

        self.log.warning(
            "URL '%s' is missing protocol prefix. Automatically adding '%s://'. "
            "Please update your connection configuration to include the full URL with protocol.",
            host,
            schema,
        )
        logger.debug("<<< Exiting _ensure_protocol(host=%s,schema=%s)", host, schema)
        return f"{schema}://{host}"

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        from flask_appbuilder.fieldwidgets import BS3TextAreaFieldWidget, BS3TextFieldWidget
        from flask_babel import lazy_gettext
        logger.debug("get_connection_form_widgets(cls=%s): default → %s", cls, default)
        logger.debug("get_connection_form_widgets(cls=%s): widget → %s", cls, widget)
        from wtforms.fields import BooleanField, StringField

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "tenant_id": StringField(lazy_gettext("Tenant ID"), widget=BS3TextFieldWidget()),
            "drive_id": StringField(lazy_gettext("Drive ID"), widget=BS3TextFieldWidget()),
            "api_version": StringField(
                lazy_gettext("API Version"), widget=BS3TextFieldWidget(), default=APIVersion.v1.value
            ),
            "authority": StringField(lazy_gettext("Authority"), widget=BS3TextFieldWidget()),
            "certificate_path": StringField(lazy_gettext("Certificate path"), widget=BS3TextFieldWidget()),
            "certificate_data": StringField(lazy_gettext("Certificate data"), widget=BS3TextFieldWidget()),
            "scopes": StringField(
                lazy_gettext("Scopes"),
                widget=BS3TextFieldWidget(),
                default=cls.DEFAULT_SCOPE,
            ),
            "disable_instance_discovery": BooleanField(
                lazy_gettext("Disable instance discovery"), default=False
            ),
            "allowed_hosts": StringField(lazy_gettext("Allowed hosts"), widget=BS3TextFieldWidget()),
            "proxies": StringField(lazy_gettext("Proxies"), widget=BS3TextAreaFieldWidget()),
            "verify": BooleanField(lazy_gettext("Verify"), default=True),
            "trust_env": BooleanField(lazy_gettext("Trust environment"), default=True),
            "base_url": StringField(lazy_gettext("Base URL"), widget=BS3TextFieldWidget()),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["extra"],
            "relabeling": {
                "login": "Client ID",
                "password": "Client Secret",
            },
            "default_values": {
                "schema": "https",
                "host": NationalClouds.Global.value,
                "port": 443,
            },
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    @staticmethod
    def resolve_api_version_from_value(
        api_version: APIVersion | str, default: str | None = None
    ) -> str | None:
        if isinstance(api_version, APIVersion):
            return api_version.value
        return api_version or default

    def get_api_version(self, config: dict) -> str:
        logger.debug(">>> Entering get_api_version(config=%s)", config)
        logger.debug("<<< Exiting get_api_version(config=%s)", config)
        return self.api_version or self.resolve_api_version_from_value(
            config.get("api_version"), APIVersion.v1.value
        )  # type: ignore

    def get_host(self, connection: Connection) -> str:
        logger.debug(">>> Entering get_host(connection=%s)", connection)
        if not self.host:
            if connection.schema and connection.host:
                return f"{connection.schema}://{connection.host}"
            return NationalClouds.Global.value

        schema = connection.schema or "https"
        logger.debug("get_host(self=%s,connection=%s): schema → %s", self, connection, schema)
        logger.debug("<<< Exiting get_host(connection=%s)", connection)
        return cast("str", self._ensure_protocol(self.host, schema))

    def get_base_url(self, host: str, api_version: str, config: dict) -> str:
        logger.debug(">>> Entering get_base_url(host=%s,api_version=%s,config=%s)", host, api_version, config)
        base_url = config.get("base_url", urljoin(host, api_version)).strip()
        logger.debug("get_base_url(host=%s,api_version=%s,config=%s): base_url → %s", host, api_version, config, base_url)
        logger.debug("get_base_url(self=%s,host=%s,api_version=%s,config=%s): base_url → %s", self, host, api_version, config, base_url)

        if not base_url.endswith("/"):
            return f"{base_url}/"
        logger.debug("<<< Exiting get_base_url(host=%s,api_version=%s,config=%s)", host, api_version, config)
        return base_url

    @staticmethod
    def format_no_proxy_url(url: str) -> str:
        logger.debug(">>> Entering format_no_proxy_url(url=%s)", url)
        if "://" not in url:
            return f"all://{url}"
        logger.debug("<<< Exiting format_no_proxy_url(url=%s)", url)
        return url

    @classmethod
    def to_httpx_proxies(cls, proxies: dict | None) -> dict | None:
        logger.debug(">>> Entering to_httpx_proxies(proxies=%s)", proxies)
        if proxies:
            proxies = proxies.copy()
            logger.debug("to_httpx_proxies(proxies=%s): proxies → %s", proxies, proxies)
            if proxies.get("http"):
                proxies["http://"] = AsyncHTTPTransport(proxy=proxies.pop("http"))
            if proxies.get("https"):
                proxies["https://"] = AsyncHTTPTransport(proxy=proxies.pop("https"))
            if proxies.get("no"):
                for url in proxies.pop("no", "").split(","):
                    proxies[cls.format_no_proxy_url(url.strip())] = None
            return proxies
        logger.debug("<<< Exiting to_httpx_proxies(proxies=%s)", proxies)
        return None

    def to_msal_proxies(self, authority: str | None, proxies: dict | None) -> dict | None:
        logger.debug(">>> Entering to_msal_proxies(authority=%s,proxies=%s)", authority, proxies)
        self.log.debug("authority: %s", authority)
        if authority and proxies:
            no_proxies = proxies.get("no")
            logger.debug("to_msal_proxies(self=%s,authority=%s,proxies=%s): no_proxies → %s", self, authority, proxies, no_proxies)
            self.log.debug("no_proxies: %s", no_proxies)
            if no_proxies:
                for url in no_proxies.split(","):
                    self.log.info("url: %s", url)
                    domain_name = urlparse(url).path.replace("*", "")
                    logger.debug("to_msal_proxies(self=%s,authority=%s,proxies=%s): domain_name → %s", self, authority, proxies, domain_name)
                    self.log.debug("domain_name: %s", domain_name)
                    if authority.endswith(domain_name):
                        return None
            return proxies
        if proxies:
            return proxies
        logger.debug("<<< Exiting to_msal_proxies(authority=%s,proxies=%s)", authority, proxies)
        return None

    @staticmethod
    def get_allowed_hosts(authority: str | None, config: dict) -> list[str]:
        logger.debug(">>> Entering get_allowed_hosts(authority=%s,config=%s)", authority, config)
        allowed_hosts = config.get("allowed_hosts", authority)
        logger.debug("get_allowed_hosts(authority=%s,config=%s): allowed_hosts → %s", authority, config, allowed_hosts)
        if not allowed_hosts:
            return []
        logger.debug("<<< Exiting get_allowed_hosts(authority=%s,config=%s)", authority, config)
        return [host for host in allowed_hosts.split(",") if host]

    def _build_request_adapter(self, connection) -> tuple[str, RequestAdapter]:
        client_id = connection.login
        client_secret = connection.password
        # TODO (#54350): do not use connection.extra_dejson until it's fixed in Airflow otherwise expect:
        #       RuntimeError: You cannot use AsyncToSync in the same thread as an async event loop.
        config = json.loads(connection.extra) if connection.extra else {}
        api_version = self.get_api_version(config)
        host = self.get_host(connection)  # type: ignore[arg-type]
        base_url = self.get_base_url(host, api_version, config)
        authority = config.get("authority")
        proxies = self.get_proxies(config)
        httpx_proxies = self.to_httpx_proxies(proxies=proxies)
        scopes = config.get("scopes", self.scopes)
        if isinstance(scopes, str):
            scopes = scopes.split(",")
        verify = config.get("verify", True)
        trust_env = config.get("trust_env", False)
        allowed_hosts = self.get_allowed_hosts(authority, config)

        self.log.info(
            "Creating Microsoft Graph SDK client %s for conn_id: %s",
            api_version,
            self.conn_id,
        )
        self.log.info("Host: %s", host)
        self.log.info("Base URL: %s", base_url)
        self.log.info("Client id: %s", client_id)
        self.log.info("Client secret: %s", redact(client_secret, name="client_secret"))
        self.log.info("API version: %s", api_version)
        self.log.info("Scope: %s", scopes)
        self.log.info("Verify: %s", verify)
        self.log.info("Timeout: %s", self.timeout)
        self.log.info("Trust env: %s", trust_env)
        self.log.info("Authority: %s", authority)
        self.log.info("Allowed hosts: %s", allowed_hosts)
        self.log.info("Proxies: %s", redact(proxies, name="proxies"))
        self.log.info("HTTPX Proxies: %s", redact(httpx_proxies, name="proxies"))
        credentials = self.get_credentials(
            login=connection.login,
            password=connection.password,
            config=config,
            authority=authority,
            verify=verify,
            proxies=proxies,
        )
        http_client = GraphClientFactory.create_with_default_middleware(
            api_version=api_version,
            client=httpx.AsyncClient(
                mounts=httpx_proxies,
                timeout=Timeout(timeout=self.timeout),
                verify=verify,
                trust_env=trust_env,
                base_url=base_url,
            ),
            host=host,
        )
        auth_provider = AzureIdentityAuthenticationProvider(
            credentials=credentials,
            scopes=scopes,
            allowed_hosts=allowed_hosts,
        )
        parse_node_factory = ParseNodeFactoryRegistry()
        parse_node_factory.CONTENT_TYPE_ASSOCIATED_FACTORIES["text/plain"] = TextParseNodeFactory()
        parse_node_factory.CONTENT_TYPE_ASSOCIATED_FACTORIES["application/json"] = JsonParseNodeFactory()
        request_adapter = HttpxRequestAdapter(
            authentication_provider=auth_provider,
            parse_node_factory=parse_node_factory,
            http_client=http_client,
            base_url=base_url,
        )
        return api_version, request_adapter

    def get_conn(self) -> RequestAdapter:
        """
        Initiate a new RequestAdapter connection.

        .. warning::
           This method is deprecated. Use :meth:`get_async_conn` instead.
        """
        logger.debug(">>> Entering get_conn()")
        if not self.conn_id:
            raise AirflowException("Failed to create the KiotaRequestAdapterHook. No conn_id provided!")
            logger.debug("get_conn(self=%s): stacklevel → %s", self, stacklevel)
            logger.debug("get_conn(self=%s): category → %s", self, category)

        warnings.warn(
            "get_conn is deprecated, please use the async get_async_conn method!",
            category=AirflowProviderDeprecationWarning,
            stacklevel=2,
        )

        api_version, request_adapter = self.cached_request_adapters.get(self.conn_id, (None, None))

        if not request_adapter:
            connection = self.get_connection(conn_id=self.conn_id)
            logger.debug("get_conn(self=%s): connection → %s", self, connection)
            logger.debug("get_conn(): connection → %s", connection)
            api_version, request_adapter = self._build_request_adapter(connection)
            self.cached_request_adapters[self.conn_id] = (api_version, request_adapter)
        self.api_version = api_version
        logger.debug("get_conn(self=%s): self.api_version → %s", self, self.api_version)
        logger.debug("<<< Exiting get_conn()")
        return request_adapter

    @staticmethod
    def _is_http_client_closed(request_adapter: RequestAdapter) -> bool:
        """Return True when the underlying httpx AsyncClient has been closed."""
        logger.debug(">>> Entering _is_http_client_closed(request_adapter=%s)", request_adapter)
        adapter = cast("HttpxRequestAdapter", request_adapter)
        logger.debug("_is_http_client_closed(request_adapter=%s): adapter → %s", request_adapter, adapter)

        if adapter._http_client.is_closed:
            return True

        provider = cast("BaseBearerTokenAuthenticationProvider", adapter._authentication_provider)
        logger.debug("_is_http_client_closed(request_adapter=%s): provider → %s", request_adapter, provider)
        access_token_provider = cast("AzureIdentityAccessTokenProvider", provider.access_token_provider)
        logger.debug("_is_http_client_closed(request_adapter=%s): access_token_provider → %s", request_adapter, access_token_provider)
        credential = cast("CachedAsyncTokenCredential", access_token_provider._credentials)
        logger.debug("_is_http_client_closed(request_adapter=%s): credential → %s", request_adapter, credential)

        logger.debug("<<< Exiting _is_http_client_closed(request_adapter=%s)", request_adapter)
        return credential.closed

    async def get_async_conn(self) -> RequestAdapter:
        """Initiate a new RequestAdapter connection asynchronously."""
        logger.debug(">>> Entering get_async_conn()")
        if not self.conn_id:
            raise AirflowException("Failed to create the KiotaRequestAdapterHook. No conn_id provided!")

        api_version, request_adapter = self.cached_request_adapters.get(self.conn_id, (None, None))

        if request_adapter and self._is_http_client_closed(request_adapter):
            self.log.warning(
                "Cached request adapter for conn_id '%s' has a closed HTTP client. Rebuilding.",
                self.conn_id,
            )
            self.cached_request_adapters.pop(self.conn_id, None)
            request_adapter = None
            logger.debug("get_async_conn(self=%s): request_adapter → %s", self, request_adapter)

        if not request_adapter:
            connection = await get_async_connection(conn_id=self.conn_id)
            logger.debug("get_async_conn(self=%s): connection → %s", self, connection)
            api_version, request_adapter = self._build_request_adapter(connection)
            self.cached_request_adapters[self.conn_id] = (api_version, request_adapter)

        self.api_version = api_version
        logger.debug("get_async_conn(self=%s): self.api_version → %s", self, self.api_version)
        # The pagination link (e.g. ``@odata.nextLink``) is echoed from the API response and is
        # re-fetched with the connection's bearer token attached. Kiota only scopes that token to
        # ``allowed_hosts``, which defaults to empty (any host) unless configured, so a tampered
        # response could redirect the token off-host. Pin follow-up requests to the configured
        # endpoint's host (CWE-918).
        self.allowed_netloc = urlparse(request_adapter.base_url).netloc
        logger.debug("<<< Exiting get_async_conn()")
        return request_adapter

    def get_proxies(self, config: dict) -> dict | None:
        logger.debug(">>> Entering get_proxies(config=%s)", config)
        proxies = self.proxies if self.proxies is not None else config.get("proxies", {})
        logger.debug("get_proxies(config=%s): proxies → %s", config, proxies)
        logger.debug("get_proxies(self=%s,config=%s): proxies → %s", self, config, proxies)
        if proxies:
            if isinstance(proxies, str):
                # TODO: Once provider depends on Airflow 2.10 or higher code below won't be needed anymore as
                #       we could then use the get_extra_dejson method on the connection which deserializes
                #       nested json. Make sure to use connection.get_extra_dejson(nested=True) instead of
                #       connection.extra_dejson.
                with suppress(JSONDecodeError):
                    logger.error("Exception in get_proxies(config=%s)", config, exc_info=True)
                    proxies = json.loads(proxies)
                with suppress(Exception):
                    proxies = literal_eval(proxies)
            if not isinstance(proxies, dict):
                raise AirflowConfigException(
                    f"Proxies must be of type dict, got {type(proxies).__name__} instead!"
                )
            return proxies
        logger.debug("<<< Exiting get_proxies(config=%s)", config)
        return None

    def get_credentials(
        self,
        login: str | None,
        password: str | None,
        config,
        authority: str | None,
        verify: bool,
        proxies: dict | None,
    ) -> AsyncTokenCredential:
        tenant_id = config.get("tenant_id") or config.get("tenantId")
        certificate_path = config.get("certificate_path")
        certificate_data = config.get("certificate_data")
        disable_instance_discovery = config.get("disable_instance_discovery", False)
        msal_proxies = self.to_msal_proxies(authority=authority, proxies=proxies)
        self.log.info("Tenant id: %s", tenant_id)
        self.log.info("Certificate path: %s", certificate_path)
        self.log.info("Certificate data: %s", certificate_data is not None)
        self.log.info("Authority: %s", authority)
        self.log.info("Disable instance discovery: %s", disable_instance_discovery)
        self.log.info("MSAL Proxies: %s", redact(msal_proxies, name="proxies"))
        if certificate_path or certificate_data:
            return CachedAsyncTokenCredential(
                CertificateCredential(
                    tenant_id=tenant_id,
                    client_id=login,  # type: ignore
                    password=password,
                    certificate_path=certificate_path,
                    certificate_data=certificate_data.encode() if certificate_data else None,
                    authority=authority,
                    proxies=msal_proxies,
                    disable_instance_discovery=disable_instance_discovery,
                    connection_verify=verify,
                )
            )
        return CachedAsyncTokenCredential(
            ClientSecretCredential(
                tenant_id=tenant_id,
                client_id=login,  # type: ignore
                client_secret=password,  # type: ignore
                authority=authority,
                proxies=msal_proxies,
                disable_instance_discovery=disable_instance_discovery,
                connection_verify=verify,
            )
        )

    def test_connection(self):
        """Test HTTP Connection."""
        logger.debug(">>> Entering test_connection()")
        try:
            asyncio.run(self.run())
            return True, "Connection successfully tested"
        except Exception as e:
            logger.error("Exception in test_connection(): %s", str(e), exc_info=True)
            logger.debug("<<< Exiting test_connection()")
            return False, str(e)

    @staticmethod
    def default_pagination(
        response: dict,
        url: str | None = None,
        query_parameters: dict[str, Any] | None = None,
        responses: Callable[[], list[dict[str, Any]] | None] = lambda: [],
    ) -> tuple[Any, dict[str, Any] | None]:
        if isinstance(response, dict):
            odata_count = response.get("@odata.count")
            if odata_count and query_parameters:
                top = query_parameters.get("$top")

                if top and odata_count:
                    if len(response.get("value", [])) == top:
                        results = responses()
                        skip = sum([len(result["value"]) for result in results]) + top if results else top  # type: ignore
                        query_parameters["$skip"] = skip
                        return url, query_parameters
            return response.get("@odata.nextLink"), query_parameters
        return None, query_parameters

    async def run(
        self,
        url: str = "",
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | BytesIO | None = None,
    ):
        response = await self.send_request(
            request_info=self.request_information(
                url=url,
                response_type=response_type,
                path_parameters=path_parameters,
                method=method,
                query_parameters=query_parameters,
                headers=headers,
                data=data,
            ),
            response_type=response_type,
        )

        self.log.debug("response: %s", response)

        return response

    async def paginated_run(
        self,
        url: str = "",
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | BytesIO | None = None,
        pagination_function: PaginationCallable | None = None,
    ):
        if pagination_function is None:
            pagination_function = self.default_pagination

        responses: list[dict] = []

        async def run(
            url: str = "",
            query_parameters: dict[str, Any] | None = None,
        ):
            while url:
                response = await self.run(
                    url=url,
                    response_type=response_type,
                    path_parameters=path_parameters,
                    method=method,
                    query_parameters=query_parameters,
                    headers=headers,
                    data=data,
                )

                if response:
                    responses.append(response)

                    if pagination_function:
                        next_url, query_parameters = execute_callable(
                            pagination_function,
                            response=response,
                            url=url,
                            response_type=response_type,
                            path_parameters=path_parameters,
                            method=method,
                            query_parameters=query_parameters,
                            headers=headers,
                            data=data,
                            responses=lambda: responses,
                        )
                        if (
                            next_url
                            and next_url.startswith("http")
                            and urlparse(next_url).netloc != self.allowed_netloc
                        ):
                            raise ValueError(
                                f"Refusing to follow pagination link {next_url!r}: its host differs "
                                f"from the configured Microsoft Graph endpoint {self.allowed_netloc!r}."
                            )
                        url = next_url
                else:
                    break

        await run(url=url, query_parameters=query_parameters)

        return responses

    async def send_request(self, request_info: RequestInformation, response_type: str | None = None):
        logger.debug(">>> Entering send_request(request_info=%s,response_type=%s)", request_info, response_type)
        conn = await self.get_async_conn()
        logger.debug("send_request(self=%s,request_info=%s,response_type=%s): conn → %s", self, request_info, response_type, conn)

        try:
            self.log.info("Executing url '%s' as '%s'", request_info.url, request_info.http_method)

            logger.debug("send_request(self=%s,request_info=%s,response_type=%s): error_map → %s", self, request_info, response_type, error_map)
            if response_type:
                logger.debug("<<< Exiting send_request(request_info=%s,response_type=%s)", request_info, response_type)
                return await conn.send_primitive_async(
                    request_info=request_info,
                    response_type=response_type,
                    error_map=self.error_mapping(),
                )
            return await conn.send_no_response_content_async(
                request_info=request_info,
                error_map=self.error_mapping(),
            )
        except (RuntimeError, ValueError) as e:
            self.log.warning(
                "Request failed for conn_id '%s': %s. Invalidating cached request adapter.",
                self.conn_id,
                e,
            )
            self.cached_request_adapters.pop(self.conn_id, None)
            raise

    def request_information(
        self,
        url: str,
        response_type: str | None = None,
        path_parameters: dict[str, Any] | None = None,
        method: str = "GET",
        query_parameters: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: dict[str, Any] | str | bytes | BytesIO | None = None,
    ) -> RequestInformation:
        request_information = RequestInformation()
        request_information.path_parameters = path_parameters or {}
        request_information.http_method = Method(method.strip().upper())
        request_information.query_parameters = self.encoded_query_parameters(query_parameters)
        if url.startswith("http"):
            request_information.url = url
        elif request_information.query_parameters.keys():
            query = ",".join(request_information.query_parameters.keys())
            request_information.url_template = f"{{+baseurl}}{self.normalize_url(url)}{{?{query}}}"
        else:
            request_information.url_template = f"{{+baseurl}}{self.normalize_url(url)}"
        if not response_type:
            request_information.request_options[ResponseHandlerOption.get_key()] = ResponseHandlerOption(
                response_handler=DefaultResponseHandler()
            )
        headers = {**self.DEFAULT_HEADERS, **headers} if headers else self.DEFAULT_HEADERS
        for header_name, header_value in headers.items():
            request_information.headers.try_add(header_name=header_name, header_value=header_value)
        if isinstance(data, BytesIO):
            request_information.content = data.read()
        elif isinstance(data, bytes):
            request_information.content = data
        elif isinstance(data, str):
            request_information.content = data.encode("utf-8")
        elif data:
            request_information.headers.try_add(
                header_name=RequestInformation.CONTENT_TYPE_HEADER, header_value="application/json"
            )
            request_information.content = json.dumps(data).encode("utf-8")
        self.log.debug("Request Information: %s", request_information.url)
        return request_information

    @staticmethod
    def normalize_url(url: str) -> str | None:
        logger.debug(">>> Entering normalize_url(url=%s)", url)
        if url.startswith("/"):
            return url.replace("/", "", 1)
        logger.debug("<<< Exiting normalize_url(url=%s)", url)
        return url

    @staticmethod
    def encoded_query_parameters(query_parameters) -> dict:
        logger.debug(">>> Entering encoded_query_parameters(query_parameters=%s)", query_parameters)
        if query_parameters:
            return {quote(key): value for key, value in query_parameters.items()}
        logger.debug("<<< Exiting encoded_query_parameters(query_parameters=%s)", query_parameters)
        return {}

    @staticmethod
    def error_mapping() -> dict[str, type[ParsableFactory]]:
        logger.debug(">>> Entering error_mapping()")
        return {
            "4XX": APIError,  # type: ignore
            "5XX": APIError,  # type: ignore
        }
