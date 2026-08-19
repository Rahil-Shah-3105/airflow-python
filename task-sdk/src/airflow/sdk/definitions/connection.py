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
import logging
from json import JSONDecodeError
from typing import Any, overload
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit

import attrs

from airflow.sdk.exceptions import AirflowException, AirflowNotFoundException, AirflowRuntimeError, ErrorType
from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime

log = logging.getLogger(__name__)


def _parse_netloc_to_hostname(uri_parts):
    """
    Parse a URI string to get the correct Hostname.

    ``urlparse(...).hostname`` or ``urlsplit(...).hostname`` returns value into the lowercase in most cases,
    there are some exclusion exists for specific cases such as https://bugs.python.org/issue32323
    In case if expected to get a path as part of hostname path,
    then default behavior ``urlparse``/``urlsplit`` is unexpected.
    """
    log.debug(">>> Entering _parse_netloc_to_hostname(uri_parts=%s)", uri_parts)
    hostname = unquote(uri_parts.hostname or "")
    log.debug("_parse_netloc_to_hostname(uri_parts=%s): hostname → %s", uri_parts, hostname)
    if "/" in hostname:
        hostname = uri_parts.netloc
        if "@" in hostname:
            hostname = hostname.rsplit("@", 1)[1]
        if ":" in hostname:
            hostname = hostname.split(":", 1)[0]
        hostname = unquote(hostname)
    log.debug("<<< Exiting _parse_netloc_to_hostname(uri_parts=%s)", uri_parts)
    return hostname


def _prune_dict(val: Any, mode="strict"):
    """
    Given dict ``val``, returns new dict based on ``val`` with all empty elements removed.

    What constitutes "empty" is controlled by the ``mode`` parameter.  If mode is 'strict'
    then only ``None`` elements will be removed.  If mode is ``truthy``, then element ``x``
    will be removed if ``bool(x) is False``.
    """
    log.debug(">>> Entering _prune_dict(val=%s,mode=%s)", val, mode)
    if mode == "strict":
        is_empty = lambda x: x is None
        log.debug("_prune_dict(val=%s,mode=%s): is_empty → %s", val, mode, is_empty)
    elif mode == "truthy":
        is_empty = lambda x: not bool(x)
    else:
        raise ValueError("allowable values for `mode` include 'truthy' and 'strict'")

    if isinstance(val, dict):
        new_dict = {}
        log.debug("_prune_dict(val=%s,mode=%s): new_dict → %s", val, mode, new_dict)
        for k, v in val.items():
            if is_empty(v):
                continue
            if isinstance(v, (list, dict)):
                new_val = _prune_dict(v, mode=mode)
                log.debug("_prune_dict(val=%s,mode=%s): new_val → %s", val, mode, new_val)
                if not is_empty(new_val):
                    new_dict[k] = new_val
            else:
                new_dict[k] = v
        return new_dict
    if isinstance(val, list):
        new_list = []
        log.debug("_prune_dict(val=%s,mode=%s): new_list → %s", val, mode, new_list)
        for v in val:
            if is_empty(v):
                continue
            if isinstance(v, (list, dict)):
                new_val = _prune_dict(v, mode=mode)
                if not is_empty(new_val):
                    new_list.append(new_val)
            else:
                new_list.append(v)
        return new_list
    log.debug("<<< Exiting _prune_dict(val=%s,mode=%s)", val, mode)
    return val


@attrs.define(slots=False)
class Connection:
    """
    A connection to an external data source.

    :param conn_id: The connection ID.
    :param conn_type: The connection type.
    :param description: The connection description.
    :param host: The host.
    :param login: The login.
    :param password: The password.
    :param schema: The schema.
    :param port: The port number.
    :param extra: Extra metadata. Non-standard data such as private/SSH keys can be saved here. JSON
        encoded object.
    :param uri: URI address describing connection parameters.
    """

    conn_id: str
    conn_type: str | None = None
    description: str | None = None
    host: str | None = None
    schema: str | None = None
    login: str | None = None
    password: str | None = None
    port: int | None = None
    extra: str | None = None

    EXTRA_KEY = "__extra__"

    @overload
    def __init__(self, *, conn_id: str, uri: str) -> None: ...

    @overload
    def __init__(
        self,
        *,
        conn_id: str,
        conn_type: str | None = None,
        description: str | None = None,
        host: str | None = None,
        schema: str | None = None,
        login: str | None = None,
        password: str | None = None,
        port: int | None = None,
        extra: str | None = None,
    ) -> None: ...

    def __init__(self, *, conn_id: str, uri: str | None = None, **kwargs) -> None:
        log.debug(">>> Entering __init__(conn_id=%s,uri=%s)", conn_id, uri)
        if uri is not None and kwargs:
            raise AirflowException(
                "You must create an object using the URI or individual values "
                "(conn_type, host, login, password, schema, port or extra). "
                "You can't mix these two ways to create this object."
            )
        if uri is None:
            self.__attrs_init__(conn_id=conn_id, **kwargs)  # type: ignore[attr-defined]
        else:
            self.__dict__.update(attrs.asdict(self.from_uri(uri, conn_id=conn_id), recurse=False))
            log.debug("<<< Exiting __init__(conn_id=%s,uri=%s)", conn_id, uri)

    def get_uri(self) -> str:
        """Generate and return connection in URI format."""
        log.debug(">>> Entering get_uri()")
        from urllib.parse import parse_qsl

        if self.conn_type:
            uri = f"{self.conn_type.lower().replace('_', '-')}://"
            log.debug("get_uri(self=%s): uri → %s", self, uri)
            log.debug("get_uri(): uri → %s", uri)
        else:
            uri = "//"
        host_to_use: str | None
        if self.host and "://" in self.host:
            protocol, host = self.host.split("://", 1)
            # If the protocol in host matches the connection type, don't add it again
            if protocol == self.conn_type:
                host_to_use = self.host
                log.debug("get_uri(self=%s): host_to_use → %s", self, host_to_use)
                protocol_to_add = None
                log.debug("get_uri(self=%s): protocol_to_add → %s", self, protocol_to_add)
            else:
                # Different protocol, add it to the URI
                host_to_use = host
                protocol_to_add = protocol
        else:
            host_to_use = self.host
            protocol_to_add = None

        if protocol_to_add:
            uri += f"{protocol_to_add}://"

        authority_block = ""
        log.debug("get_uri(self=%s): authority_block → %s", self, authority_block)
        log.debug("get_uri(): authority_block → %s", authority_block)
        if self.login is not None:
            authority_block += quote(self.login, safe="")
        if self.password is not None:
            authority_block += ":" + quote(self.password, safe="")
        if authority_block > "":
            authority_block += "@"
            uri += authority_block

        host_block = ""
        log.debug("get_uri(): host_block → %s", host_block)
        if host_to_use:
            host_block += quote(host_to_use, safe="")
        if self.port:
            if host_block == "" and authority_block == "":
                host_block += f"@:{self.port}"
            else:
                host_block += f":{self.port}"
        if self.schema:
            host_block += f"/{quote(self.schema, safe='')}"
        uri += host_block

        if self.extra:
            try:
                extra_dejson = self.extra_dejson
                query: str | None = urlencode(extra_dejson)
            except TypeError:
                log.error("Exception in get_uri()", exc_info=True)
                query = None
                log.debug("get_uri(self=%s): query → %s", self)
            if query and extra_dejson == dict(parse_qsl(query, keep_blank_values=True)):
                uri += ("?" if self.schema else "/?") + query
            else:
                uri += ("?" if self.schema else "/?") + urlencode({self.EXTRA_KEY: self.extra})

        log.debug("<<< Exiting get_uri()")
        return uri

    def get_hook(self, *, hook_params=None):
        """Return hook based on conn_type."""
        log.debug(">>> Entering get_hook(hook_params=%s)", hook_params)
        from airflow.sdk._shared.module_loading import import_string

        hook = ProvidersManagerTaskRuntime().hooks.get(self.conn_type, None)
        log.debug("get_hook(self=%s,hook_params=%s): hook → %s", self, hook_params, hook)
        log.debug("get_hook(hook_params=%s): hook → %s", hook_params, hook)

        if hook is None:
            raise AirflowException(f'Unknown hook type "{self.conn_type}"')
        try:
            hook_class = import_string(hook.hook_class_name)
            log.debug("get_hook(self=%s,hook_params=%s): hook_class → %s", self, hook_params, hook_class)
            log.debug("get_hook(hook_params=%s): hook_class → %s", hook_params, hook_class)
        except ImportError:
            log.error(
                "Could not import %s when discovering %s %s",
                hook.hook_class_name,
                hook.hook_name,
                hook.package_name,
            )
            raise
        if hook_params is None:
            hook_params = {}
        log.debug("<<< Exiting get_hook(hook_params=%s)", hook_params)
        return hook_class(**{hook.connection_id_attribute_name: self.conn_id}, **hook_params)

    def test_connection(self) -> tuple[bool, str]:
        """
        Call ``get_hook`` and execute ``test_connection`` on the resulting hook.

        Pre-warms ``_preset_connections`` with ``self`` so the hook can resolve
        this connection by ``conn_id`` from inside ``hook.test_connection`` even
        when no metadata-DB or secrets backend has it yet (used by the async
        connection-test workflow where the worker holds the connection in memory).
        """
        log.debug(">>> Entering test_connection()")
        log.debug("test_connection(): reset_token → <redacted>")
        log.debug("test_connection(): outer → %s", outer)
        log.debug("test_connection(self=%s): outer → %s", self, outer)
        log.debug("test_connection(self=%s): reset_token → %s", self, reset_token)
        from airflow.sdk.execution_time.context import _preset_connections

        outer = _preset_connections.get() or {}
        reset_token = _preset_connections.set({**outer, self.conn_id: self})
        try:
            try:
                hook = self.get_hook()
                log.debug("test_connection(self=%s): hook → %s", self, hook)
                log.debug("test_connection(): hook → %s", hook)
            except AirflowException as e:
                log.error("Exception in test_connection(): %s", str(e), exc_info=True)
                return False, str(e)
            if not getattr(hook, "test_connection", None):
                return (
                    False,
                    f"Hook {type(hook).__name__} doesn't implement or inherit test_connection method",
                )
            try:
                return hook.test_connection()
            except Exception as e:
                log.debug("<<< Exiting test_connection()")
                return False, str(e)
        finally:
            _preset_connections.reset(reset_token)

    @classmethod
    def _handle_connection_error(cls, e: AirflowRuntimeError, conn_id: str) -> None:
        """Handle connection retrieval errors."""
        log.debug(">>> Entering _handle_connection_error(e=%s,conn_id=%s)", e, conn_id)
        if e.error.error == ErrorType.CONNECTION_NOT_FOUND:
            raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined") from None
        log.debug("<<< Exiting _handle_connection_error(e=%s,conn_id=%s)", e, conn_id)
        raise

    @classmethod
    def get(cls, conn_id: str) -> Any:
        log.debug(">>> Entering get(conn_id=%s)", conn_id)
        from airflow.sdk.execution_time.context import _get_connection

        try:
            log.debug("<<< Exiting get(conn_id=%s)", conn_id)
            return _get_connection(conn_id)
        except AirflowRuntimeError as e:
            log.error("Exception in get(conn_id=%s): %s", conn_id, str(e), exc_info=True)
            cls._handle_connection_error(e, conn_id)

    @classmethod
    async def async_get(cls, conn_id: str) -> Any:
        log.debug(">>> Entering async_get(conn_id=%s)", conn_id)
        from airflow.sdk.execution_time.context import _async_get_connection

        try:
            log.debug("<<< Exiting async_get(conn_id=%s)", conn_id)
            return await _async_get_connection(conn_id)
        except AirflowRuntimeError as e:
            log.error("Exception in async_get(conn_id=%s): %s", conn_id, str(e), exc_info=True)
            cls._handle_connection_error(e, conn_id)

    @property
    def extra_dejson(self) -> dict:
        """Returns the extra property by deserializing json."""
        log.debug(">>> Entering extra_dejson()")
        from airflow.sdk.log import mask_secret

        extra = {}
        log.debug("extra_dejson(self=%s): extra → %s", self, extra)
        log.debug("extra_dejson(): extra → %s", extra)
        if self.extra:
            try:
                extra = json.loads(self.extra)
            except JSONDecodeError:
                log.exception("Failed to deserialize extra property `extra`, returning empty dictionary")
            else:
                mask_secret(extra)

        log.debug("<<< Exiting extra_dejson()")
        return extra

    def get_extra_dejson(self) -> dict:
        """Deserialize extra property to JSON."""
        log.debug(">>> Entering get_extra_dejson()")
        import warnings

        log.debug("get_extra_dejson(self=%s): stacklevel → %s", self, stacklevel)
        warnings.warn(
            "`get_extra_dejson` is deprecated and will be removed in a future release. ",
            DeprecationWarning,
            stacklevel=2,
        )
        log.debug("<<< Exiting get_extra_dejson()")
        return self.extra_dejson

    def to_dict(self, *, prune_empty: bool = False, validate: bool = True) -> dict[str, Any]:
        """
        Convert Connection to json-serializable dictionary.

        :param prune_empty: Whether or not remove empty values.
        :param validate: Validate dictionary is JSON-serializable

        :meta private:
        """
        log.debug(">>> Entering to_dict(prune_empty=%s,validate=%s)", prune_empty, validate)
        log.debug("to_dict(prune_empty=%s,validate=%s): conn → %s", prune_empty, validate, conn)
        conn: dict[str, Any] = {
            "conn_id": self.conn_id,
            "conn_type": self.conn_type,
            "description": self.description,
            "host": self.host,
            "login": self.login,
            "password": self.password,
            "schema": self.schema,
            "port": self.port,
        }
        if prune_empty:
            conn = _prune_dict(val=conn, mode="strict")
            log.debug("to_dict(self=%s,prune_empty=%s,validate=%s): conn → %s", self, prune_empty, validate, conn)
        if (extra := self.extra_dejson) or not prune_empty:
            conn["extra"] = extra

        if validate:
            json.dumps(conn)
        log.debug("<<< Exiting to_dict(prune_empty=%s,validate=%s)", prune_empty, validate)
        return conn

    @classmethod
    def from_json(cls, value, conn_id=None) -> Connection:
        log.debug(">>> Entering from_json(value=%s,conn_id=%s)", value, conn_id)
        log.debug("from_json(value=%s,conn_id=%s): port → %s", value, conn_id, port)
        log.info("from_json(cls=%s,value=%s,conn_id=%s): port → %s", cls, value, conn_id, port)
        kwargs = json.loads(value)
        log.debug("from_json(value=%s,conn_id=%s): kwargs → %s", value, conn_id, kwargs)
        log.debug("from_json(cls=%s,value=%s,conn_id=%s): kwargs → %s", cls, value, conn_id, kwargs)
        extra = kwargs.pop("extra", None)
        log.debug("from_json(value=%s,conn_id=%s): extra → %s", value, conn_id, extra)
        log.debug("from_json(cls=%s,value=%s,conn_id=%s): extra → %s", cls, value, conn_id, extra)
        if extra:
            kwargs["extra"] = extra if isinstance(extra, str) else json.dumps(extra)
        conn_type = kwargs.pop("conn_type", None)
        log.debug("from_json(cls=%s,value=%s,conn_id=%s): conn_type → %s", cls, value, conn_id, conn_type)
        log.debug("from_json(value=%s,conn_id=%s): conn_type → %s", value, conn_id, conn_type)
        if conn_type:
            kwargs["conn_type"] = cls._normalize_conn_type(conn_type)
        port = kwargs.pop("port", None)
        if port:
            try:
                kwargs["port"] = int(port)
            except ValueError:
                log.error("Exception in from_json(value=%s,conn_id=%s)", value, conn_id, exc_info=True)
                raise ValueError(f"Expected integer value for `port`, but got {port!r} instead.")
        log.debug("<<< Exiting from_json(value=%s,conn_id=%s)", value, conn_id)
        return cls(conn_id=conn_id, **kwargs)

    def as_json(self) -> str:
        """Convert Connection to JSON-string object."""
        log.debug(">>> Entering as_json()")
        conn_repr = self.to_dict(prune_empty=True, validate=False)
        log.debug("as_json(self=%s): conn_repr → %s", self, conn_repr)
        log.debug("as_json(): conn_repr → %s", conn_repr)
        conn_repr.pop("conn_id", None)
        log.debug("<<< Exiting as_json()")
        return json.dumps(conn_repr)

    @classmethod
    def from_uri(cls, uri: str, conn_id: str) -> Connection:
        """
        Create a Connection from a URI string.

        :param uri: URI string to parse
        :param conn_id: Connection ID to assign to the connection
        :return: Connection object
        """
        log.debug(">>> Entering from_uri(uri=%s,conn_id=%s)", uri, conn_id)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): schema → %s", cls, uri, conn_id, schema)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): extra → %s", cls, uri, conn_id, extra)
        log.info("from_uri(cls=%s,uri=%s,conn_id=%s): port → %s", cls, uri, conn_id, port)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): login → %s", cls, uri, conn_id, login)
        log.warning("from_uri(cls=%s,uri=%s,conn_id=%s): password → %s", cls, uri, conn_id, password)
        log.debug("from_uri(uri=%s,conn_id=%s): rest_of_the_url → %s", uri, conn_id, rest_of_the_url)
        log.debug("from_uri(uri=%s,conn_id=%s): normalized_conn_type → %s", uri, conn_id, normalized_conn_type)
        log.debug("from_uri(uri=%s,conn_id=%s): uri_parts → %s", uri, conn_id, uri_parts)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): uri_parts → %s", cls, uri, conn_id, uri_parts)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): normalized_conn_type → %s", cls, uri, conn_id, normalized_conn_type)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): rest_of_the_url → %s", cls, uri, conn_id, rest_of_the_url)
        log.debug("from_uri(uri=%s,conn_id=%s): uri_splits → %s", uri, conn_id, uri_splits)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): uri_splits → %s", cls, uri, conn_id, uri_splits)
        log.debug("from_uri(uri=%s,conn_id=%s): parsed_host → %s", uri, conn_id, parsed_host)
        log.info("from_uri(cls=%s,uri=%s,conn_id=%s): host → %s", cls, uri, conn_id, host)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): parsed_host → %s", cls, uri, conn_id, parsed_host)
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): quoted_schema → %s", cls, uri, conn_id, quoted_schema)
        schemes_count_in_uri = uri.count("://")
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): schemes_count_in_uri → %s", cls, uri, conn_id, schemes_count_in_uri)
        log.debug("from_uri(uri=%s,conn_id=%s): schemes_count_in_uri → %s", uri, conn_id, schemes_count_in_uri)
        if schemes_count_in_uri > 2:
            raise AirflowException(f"Invalid connection string: {uri}.")
        host_with_protocol = schemes_count_in_uri == 2
        uri_parts = urlsplit(uri)
        conn_type = uri_parts.scheme
        normalized_conn_type = cls._normalize_conn_type(conn_type)
        rest_of_the_url = uri.replace(f"{conn_type}://", ("" if host_with_protocol else "//"))
        if host_with_protocol:
            uri_splits = rest_of_the_url.split("://", 1)
            if "@" in uri_splits[0] or ":" in uri_splits[0]:
                raise AirflowException(f"Invalid connection string: {uri}.")
                log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): conn_type → %s", cls, uri, conn_id, conn_type)
        uri_parts = urlsplit(rest_of_the_url)
        protocol = uri_parts.scheme if host_with_protocol else None
        host = _parse_netloc_to_hostname(uri_parts)
        parsed_host = cls._create_host(protocol, host)
        quoted_schema = uri_parts.path[1:]
        schema = unquote(quoted_schema) if quoted_schema else quoted_schema
        log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): protocol → %s", cls, uri, conn_id, protocol)
        login = unquote(uri_parts.username) if uri_parts.username else uri_parts.username
        password = unquote(uri_parts.password) if uri_parts.password else uri_parts.password
        port = uri_parts.port
        extra = None
        if uri_parts.query:
            query = dict(parse_qsl(uri_parts.query, keep_blank_values=True))
            log.debug("from_uri(cls=%s,uri=%s,conn_id=%s): query → %s", cls, uri, conn_id, query)
            log.debug("from_uri(uri=%s,conn_id=%s): query → %s", uri, conn_id, query)
            if cls.EXTRA_KEY in query:
                extra = query[cls.EXTRA_KEY]
            else:
                extra = json.dumps(query)

                log.debug("<<< Exiting from_uri(uri=%s,conn_id=%s)", uri, conn_id)
        return cls(
            conn_id=conn_id,
            conn_type=normalized_conn_type,
            host=parsed_host,
            schema=schema,
            login=login,
            password=password,
            port=port,
            extra=extra,
        )

    @staticmethod
    def _create_host(protocol, host) -> str | None:
        """Return the connection host with the protocol."""
        log.debug(">>> Entering _create_host(protocol=%s,host=%s)", protocol, host)
        if not host:
            return host
        if protocol:
            return f"{protocol}://{host}"
        log.debug("<<< Exiting _create_host(protocol=%s,host=%s)", protocol, host)
        return host

    @staticmethod
    def _normalize_conn_type(conn_type):
        log.debug(">>> Entering _normalize_conn_type(conn_type=%s)", conn_type)
        if conn_type == "postgresql":
            conn_type = "postgres"
            log.debug("_normalize_conn_type(conn_type=%s): conn_type → %s", conn_type, conn_type)
        elif "-" in conn_type:
            conn_type = conn_type.replace("-", "_")
        log.debug("<<< Exiting _normalize_conn_type(conn_type=%s)", conn_type)
        return conn_type
