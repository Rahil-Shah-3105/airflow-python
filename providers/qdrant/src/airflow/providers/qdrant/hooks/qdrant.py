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

from functools import cached_property
from typing import Any

from grpc import RpcError
from qdrant_client import QdrantClient
from qdrant_client.http.exceptions import UnexpectedResponse

from airflow.providers.common.compat.sdk import BaseHook
import logging
logger = logging.getLogger(__name__)


class QdrantHook(BaseHook):
    """
    Hook for interfacing with a Qdrant instance.

    :param conn_id: The connection id to use when connecting to Qdrant. Defaults to `qdrant_default`.
    """

    conn_name_attr = "conn_id"
    conn_type = "qdrant"
    default_conn_name = "qdrant_default"
    hook_name = "Qdrant"

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        logger.debug("get_connection_form_widgets(cls=%s): description → %s", cls, description)
        logger.debug("get_connection_form_widgets(cls=%s): widget → %s", cls, widget)
        from flask_appbuilder.fieldwidgets import BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, IntegerField, StringField

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "url": StringField(
                lazy_gettext("URL"),
                widget=BS3TextFieldWidget(),
                description="Optional. Qualified URL of the Qdrant instance."
                "Example: https://xyz-example.eu-central.aws.cloud.qdrant.io:6333",
            ),
            "grpc_port": IntegerField(
                lazy_gettext("GPRC Port"),
                widget=BS3TextFieldWidget(),
                description="Optional. Port of the gRPC interface.",
                default=6334,
            ),
            "prefer_gprc": BooleanField(
                lazy_gettext("Prefer GRPC"),
                widget=BS3TextFieldWidget(),
                description="Optional. Whether to use gPRC interface whenever possible in custom methods.",
                default=False,
            ),
            "https": BooleanField(
                lazy_gettext("HTTPS"),
                widget=BS3TextFieldWidget(),
                description="Optional. Whether to use HTTPS(SSL) protocol.",
            ),
            "prefix": StringField(
                lazy_gettext("Prefix"),
                widget=BS3TextFieldWidget(),
                description="Optional. Prefix to the REST URL path."
                "Example: `service/v1` will result in http://localhost:6333/service/v1/{qdrant-endpoint} for REST API.",
            ),
        }
        logger.debug("get_connection_form_widgets(cls=%s): default → %s", cls, default)

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "login", "extra"],
            "relabeling": {"password": "API Key"},
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def __init__(self, conn_id: str = default_conn_name, **kwargs) -> None:
        super().__init__(**kwargs)
        logger.debug(">>> Entering __init__(conn_id=%s)", conn_id)
        self.conn_id = conn_id
        logger.debug("__init__(self=%s,conn_id=%s): self.conn_id → %s", self, conn_id, self.conn_id)
        logger.debug("<<< Exiting __init__(conn_id=%s)", conn_id)

    def get_conn(self) -> QdrantClient:
        """Get a Qdrant client instance for interfacing with the database."""
        logger.debug(">>> Entering get_conn()")
        connection = self.get_connection(self.conn_id)
        logger.debug("get_conn(self=%s): connection → %s", self, connection)
        logger.debug("get_conn(): connection → %s", connection)
        host = connection.host or None
        logger.info("get_conn(self=%s): host → %s", self, host)
        port = connection.port or 6333
        logger.info("get_conn(self=%s): port → %s", self, port)
        api_key = connection.password
        logger.debug("get_conn(self=%s): api_key → %s", self, api_key)
        extra = connection.extra_dejson
        logger.debug("get_conn(self=%s): extra → %s", self, extra)
        url = extra.get("url", None)
        logger.info("get_conn(self=%s): url → %s", self, url)
        grpc_port = extra.get("grpc_port", 6334)
        logger.debug("get_conn(self=%s): grpc_port → %s", self, grpc_port)
        prefer_gprc = extra.get("prefer_gprc", False)
        logger.debug("get_conn(): prefer_gprc → %s", prefer_gprc)
        logger.debug("get_conn(self=%s): prefer_gprc → %s", self, prefer_gprc)
        https = extra.get("https", None)
        logger.debug("get_conn(self=%s): https → %s", self, https)
        prefix = extra.get("prefix", None)
        logger.debug("get_conn(self=%s): prefix → %s", self, prefix)

        logger.debug("<<< Exiting get_conn()")
        return QdrantClient(
            host=host,
            port=port,
            url=url,
            api_key=api_key,
            grpc_port=grpc_port,
            prefer_grpc=prefer_gprc,
            https=https,
            prefix=prefix,
        )

    @cached_property
    def conn(self) -> QdrantClient:
        """Get a Qdrant client instance for interfacing with the database."""
        logger.debug(">>> Entering conn()")
        logger.debug("<<< Exiting conn()")
        return self.get_conn()

    def verify_connection(self) -> tuple[bool, str]:
        """Check the connection to the Qdrant instance."""
        logger.debug(">>> Entering verify_connection()")
        try:
            self.conn.get_collections()
            return True, "Connection established!"
        except (UnexpectedResponse, RpcError, ValueError) as e:
            logger.error("Exception in verify_connection(): %s", str(e), exc_info=True)
            logger.debug("<<< Exiting verify_connection()")
            return False, str(e)

    def test_connection(self) -> tuple[bool, str]:
        """Test the connection to the Qdrant instance."""
        logger.debug(">>> Entering test_connection()")
        logger.debug("<<< Exiting test_connection()")
        return self.verify_connection()
