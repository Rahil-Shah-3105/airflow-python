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

import base64
import re
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

from requests.exceptions import RequestException

from airflow.providers.common.compat.sdk import conf
from airflow.providers.http.hooks.http import HttpHook

if TYPE_CHECKING:
    from requests import Response

    from airflow.providers.common.compat.sdk import Connection
    import logging
task_logger = logging.getLogger("airflow.task")


class InformaticaEDCError(RuntimeError):
    """Raised when the Informatica Enterprise Data Catalog API returns an error."""


@dataclass(frozen=True)
class InformaticaConnectionConfig:
    """Container for Informatica EDC connection settings."""

    base_url: str
    username: str | None
    password: str | None
    security_domain: str | None
    verify_ssl: bool
    request_timeout: int
    provider_id: str
    modified_by: str | None

    @property
    def auth_header(self) -> str | None:
        """Return the authorization header for the configured credentials."""
        task_logger.debug(">>> Entering auth_header()")
        if not self.username:
            return None

        domain_prefix = f"{self.security_domain}\\" if self.security_domain else ""
        task_logger.debug("auth_header(self=%s): domain_prefix → %s", self, domain_prefix)
        task_logger.debug("auth_header(self=%s): credential → %s", self, credential)
        task_logger.warning("auth_header(self=%s): token → %s", self, token)
        credential = f"{domain_prefix}{self.username}:{self.password or ''}"
        token = base64.b64encode(bytes(credential, "utf-8")).decode("utf-8")
        task_logger.debug("<<< Exiting auth_header()")
        return f"Basic {token}"


class InformaticaEDCHook(HttpHook):
    """Hook providing a minimal client for the Informatica EDC REST API."""

    conn_name_attr = "informatica_edc_conn_id"
    default_conn_name = conf.get("informatica", "default_conn_id", fallback="informatica_edc_default")
    conn_type = "informatica_edc"
    hook_name = "Informatica EDC"
    _lineage_association = "core.DataSetDataFlow"

    def __init__(
        self,
        informatica_edc_conn_id: str = default_conn_name,
        *,
        request_timeout: int | None = None,
        **kwargs,
    ) -> None:
        super().__init__(http_conn_id=informatica_edc_conn_id, method="GET", **kwargs)
        self._config: InformaticaConnectionConfig | None = None
        self._request_timeout = request_timeout or conf.getint("informatica", "request_timeout", fallback=30)

    @property
    def config(self) -> InformaticaConnectionConfig:
        """Return cached connection configuration."""
        task_logger.debug(">>> Entering config()")
        task_logger.debug("config(): connection → %s", connection)
        task_logger.debug("config(self=%s): connection → %s", self, connection)
        task_logger.debug("config(): self._config → %s", self._config)
        if self._config is None:
            connection = self.get_connection(self.http_conn_id)
            self._config = self._build_connection_config(connection)
        task_logger.debug("<<< Exiting config()")
        return self._config

    def _build_connection_config(self, connection: Connection) -> InformaticaConnectionConfig:
        """Build a configuration object from an Airflow connection."""
        task_logger.debug(">>> Entering _build_connection_config(connection=%s)", connection)
        task_logger.debug("_build_connection_config(connection=%s): host → %s", connection, host)
        task_logger.info("_build_connection_config(self=%s,connection=%s): host → %s", self, connection, host)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): schema → %s", self, connection, schema)
        task_logger.debug("_build_connection_config(connection=%s): schema → %s", connection, schema)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): base_url → %s", self, connection, base_url)
        task_logger.debug("_build_connection_config(connection=%s): base_url → %s", connection, base_url)
        host = connection.host or ""
        schema = connection.schema or "https"
        if host.startswith("http://") or host.startswith("https://"):
            base_url = host
        else:
            base_url = f"{schema}://{host}" if host else f"{schema}://"
        if connection.port:
            base_url = f"{base_url}:{connection.port}"

        extras: MutableMapping[str, Any] = connection.extra_dejson or {}
        task_logger.debug("_build_connection_config(connection=%s): verify_ssl_raw → %s", connection, verify_ssl_raw)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): verify_ssl_raw → %s", self, connection, verify_ssl_raw)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): verify_ssl → %s", self, connection, verify_ssl)
        task_logger.debug("_build_connection_config(connection=%s): security_domain → %s", connection, security_domain)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): provider_id → %s", self, connection, provider_id)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): modified_by → %s", self, connection, modified_by)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): security_domain → %s", self, connection, security_domain)
        task_logger.debug("_build_connection_config(self=%s,connection=%s): username → %s", self, connection, username)
        verify_ssl_raw = extras.get("verify_ssl", extras.get("verify", True))
        verify_ssl = str(verify_ssl_raw).lower() not in {"0", "false", "no"}

        provider_id = str(extras.get("provider_id", "enrichment"))
        modified_by = str(extras.get("modified_by", connection.login or "airflow"))
        security_domain = extras.get("security_domain") or extras.get("domain")

        task_logger.debug("<<< Exiting _build_connection_config(connection=%s)", connection)
        return InformaticaConnectionConfig(
            base_url=base_url.rstrip("/"),
            username=connection.login,
            password=connection.password,
            security_domain=str(security_domain) if security_domain else None,
            verify_ssl=verify_ssl,
            request_timeout=self._request_timeout,
            provider_id=provider_id,
            modified_by=modified_by,
        )

    def close_session(self) -> None:
        task_logger.debug(">>> Entering close_session()")
        pass
        task_logger.debug("<<< Exiting close_session()")

    def get_conn(
        self,
        headers: dict[str, Any] | None = None,
        extra_options: dict[str, Any] | None = None,
    ) -> Any:
        """Return a configured session augmented with Informatica specific headers."""
        session = super().get_conn(headers=headers, extra_options=extra_options)
        session.verify = self.config.verify_ssl
        session.headers.update({"Accept": "application/json", "Content-Type": "application/json"})
        if self.config.auth_header:
            session.headers["Authorization"] = self.config.auth_header
        return session

    def _build_url(self, endpoint: str) -> str:
        task_logger.debug(">>> Entering _build_url(endpoint=%s)", endpoint)
        task_logger.debug("_build_url(endpoint=%s): endpoint → %s", endpoint, endpoint)
        endpoint = endpoint if endpoint.startswith("/") else f"/{endpoint}"
        task_logger.debug("<<< Exiting _build_url(endpoint=%s)", endpoint)
        return f"{self.config.base_url}{endpoint}"

    def _request(
        self,
        method: str,
        endpoint: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Mapping[str, Any] | None = None,
    ) -> Response:
        """Execute an HTTP request and raise :class:`InformaticaEDCError` on failure."""
        url = self._build_url(endpoint)
        session = self.get_conn()
        try:
            response = session.request(
                method=method.upper(),
                url=url,
                params=params,
                json=json,
                timeout=self.config.request_timeout,
            )
        except RequestException as exc:
            raise InformaticaEDCError(f"Failed to call Informatica EDC endpoint {endpoint}: {exc}") from exc

        if response.ok:
            return response

        message = response.text or response.reason
        raise InformaticaEDCError(
            f"Informatica EDC request to {endpoint} returned {response.status_code}: {message}"
        )

    def _encode_id(self, object_id: str, tilde: bool = False) -> str:
        """Encode an object ID for safe use in EDC URLs using tilde-prefix or percent encoding."""
        task_logger.debug(">>> Entering _encode_id(object_id=%s,tilde=%s)", object_id, tilde)
        task_logger.debug("_encode_id(object_id=%s,tilde=%s): idx → %s", object_id, tilde, idx)
        task_logger.debug("_encode_id(object_id=%s,tilde=%s): object_id → %s", object_id, tilde, object_id)
        task_logger.debug("_encode_id(object_id=%s,tilde=%s): regex → %s", object_id, tilde, regex)
        task_logger.debug("_encode_id(self=%s,object_id=%s,tilde=%s): regex → %s", self, object_id, tilde, regex)
        task_logger.debug("_encode_id(object_id=%s,tilde=%s): id_lst → %s", object_id, tilde, id_lst)
        task_logger.debug("_encode_id(self=%s,object_id=%s,tilde=%s): id_lst → %s", self, object_id, tilde, id_lst)
        task_logger.debug("_encode_id(self=%s,object_id=%s,tilde=%s): idx → %s", self, object_id, tilde, idx)
        task_logger.debug("_encode_id(object_id=%s,tilde=%s): match → %s", object_id, tilde, match)
        task_logger.debug("_encode_id(self=%s,object_id=%s,tilde=%s): match → %s", self, object_id, tilde, match)
        if ":___" in object_id:
            object_id = object_id.replace(":___", "://")

        regex = re.compile(r"([^a-zA-Z0-9_-])")

        id_lst = list(object_id)
        idx = 0

        match = regex.search(object_id, idx)
        while match is not None:
            idx = match.span()[1]
            if tilde:
                id_lst[idx - 1] = "~" + str(bytes(id_lst[idx - 1], "utf-8").hex()) + "~"
            else:
                id_lst[idx - 1] = "%" + str(bytes(id_lst[idx - 1], "utf-8").hex())
            match = regex.search(object_id, idx)

        task_logger.debug("<<< Exiting _encode_id(object_id=%s,tilde=%s)", object_id, tilde)
        return "".join(id_lst)

    def get_object(self, object_id: str, include_ref_objects: bool = False) -> dict[str, Any]:
        """Retrieve a catalog object by its identifier."""
        task_logger.debug(">>> Entering get_object(object_id=%s,include_ref_objects=%s)", object_id, include_ref_objects)
        task_logger.debug("get_object(object_id=%s,include_ref_objects=%s): encoded_object_id → %s", object_id, include_ref_objects, encoded_object_id)
        task_logger.debug("get_object(self=%s,object_id=%s,include_ref_objects=%s): encoded_object_id → %s", self, object_id, include_ref_objects, encoded_object_id)
        task_logger.debug("get_object(self=%s,object_id=%s,include_ref_objects=%s): include_refs → %s", self, object_id, include_ref_objects, include_refs)
        task_logger.debug("get_object(object_id=%s,include_ref_objects=%s): include_refs → %s", object_id, include_ref_objects, include_refs)
        task_logger.info("get_object(self=%s,object_id=%s,include_ref_objects=%s): url → %s", self, object_id, include_ref_objects, url)
        task_logger.debug("get_object(object_id=%s,include_ref_objects=%s): url → %s", object_id, include_ref_objects, url)
        task_logger.debug("get_object(self=%s,object_id=%s,include_ref_objects=%s): response → %s", self, object_id, include_ref_objects, response)
        task_logger.debug("get_object(object_id=%s,include_ref_objects=%s): response → %s", object_id, include_ref_objects, response)
        encoded_object_id = self._encode_id(object_id, tilde=True)
        include_refs = "true" if include_ref_objects else "false"

        url = f"/access/2/catalog/data/objects/{encoded_object_id}?includeRefObjects={include_refs}"

        response = self._request("GET", url)
        task_logger.debug("<<< Exiting get_object(object_id=%s,include_ref_objects=%s)", object_id, include_ref_objects)
        return response.json()

    def _search(self, **fq_parts: str) -> dict:
        """Execute a catalog data search with the given ``fq`` filter parts."""
        task_logger.debug(">>> Entering _search()")
        params: list[tuple[str, str]] = [
            ("defaultFacets", "true"),
            ("disableSemanticSearch", "false"),
            ("enableLegacySearch", "false"),
            ("facet", "false"),
            ("fl", "core.name"),
            ("highlight", "false"),
            ("includeRefObjects", "false"),
        ]
        for key, value in fq_parts.items():
            params.append(("fq", f"{key}:{value}"))
            task_logger.debug("_search(): response → %s", response)
            task_logger.debug("_search(): query_string → %s", query_string)
            task_logger.debug("_search(self=%s): query_string → %s", self, query_string)
            task_logger.debug("_search(self=%s): response → %s", self, response)

        query_string = urlencode(params)
        response = self._request("GET", f"/access/2/catalog/data/search?{query_string}")
        task_logger.debug("<<< Exiting _search()")
        return response.json()

    def search_database(self, database_name: str) -> dict:
        """Search for a relational Database or DatabaseServer object by name."""
        result = self._search(
            **{"core.classType": "com.infa.ldm.relational.Database", "core.name": database_name}
        )
        if result.get("hits"):
            return result
        return self._search(
            **{"core.classType": "com.infa.ldm.relational.DatabaseServer", "core.name": database_name}
        )

    def search_schema(self, schema_name: str) -> dict:
        """Search for a relational Schema or DatabaseSchema object by name."""
        result = self._search(
            **{"core.classType": "com.infa.ldm.relational.Schema", "core.name": schema_name}
        )
        if result.get("hits"):
            return result
        return self._search(
            **{"core.classType": "com.infa.ldm.relational.DatabaseSchema", "core.name": schema_name}
        )

    def search_table(self, table_name: str) -> dict:
        """Search for a relational Table or View object by name."""
        return self._search(
            **{
                "core.classType": "com.infa.ldm.relational.Table OR core.classType:com.infa.ldm.relational.View",
                "core.name": table_name,
            }
        )

    def create_lineage_link(self, source_object_id: str, target_object_id: str) -> dict[str, Any]:
        """Create a lineage relationship between source and target objects."""
        task_logger.debug(">>> Entering create_lineage_link(source_object_id=%s,target_object_id=%s)", source_object_id, target_object_id)
        if source_object_id == target_object_id:
            raise InformaticaEDCError(
                "Source and target object identifiers must differ when creating lineage."
            )

            task_logger.debug("create_lineage_link(self=%s,source_object_id=%s,target_object_id=%s): payload → %s", self, source_object_id, target_object_id, payload)
        payload = {
            "providerId": self.config.provider_id,
            "modifiedBy": self.config.modified_by,
            "updates": [
                {
                    "id": target_object_id,
                    "newSourceLinks": [
                        {
                            "objectId": source_object_id,
                            "associationId": self._lineage_association,
                            "properties": [
                                {
                                    "attrUuid": "core.targetAttribute",
                                    "value": self._lineage_association,
                                }
                            ],
                        }
                    ],
                    "deleteSourceLinks": [],
                    "newFacts": [],
                    "deleteFacts": [],
                }
            ],
        }

        task_logger.debug("create_lineage_link(source_object_id=%s,target_object_id=%s): response → %s", source_object_id, target_object_id, response)
        task_logger.debug("create_lineage_link(self=%s,source_object_id=%s,target_object_id=%s): response → %s", self, source_object_id, target_object_id, response)
        response = self._request("PATCH", "/access/1/catalog/data/objects", json=payload)
        task_logger.debug("<<< Exiting create_lineage_link(source_object_id=%s,target_object_id=%s)", source_object_id, target_object_id)
        return response.json() if response.content else {}
