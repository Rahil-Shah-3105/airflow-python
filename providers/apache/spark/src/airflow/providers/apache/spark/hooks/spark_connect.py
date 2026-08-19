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

from typing import Any, cast
from urllib.parse import quote, urlparse, urlunparse

from airflow.providers.common.compat.sdk import BaseHook
from airflow.utils.log.logging_mixin import LoggingMixin
import logging
logger = logging.getLogger(__name__)


class SparkConnectHook(BaseHook, LoggingMixin):
    """Hook for Spark Connect."""

    # from pyspark's ChannelBuilder
    PARAM_USE_SSL = "use_ssl"
    PARAM_TOKEN = "token"
    PARAM_USER_ID = "user_id"

    conn_name_attr = "conn_id"
    default_conn_name = "spark_connect_default"
    conn_type = "spark_connect"
    hook_name = "Spark Connect"

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for Spark Connect connection."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": [
                "schema",
            ],
            "relabeling": {"password": "Token", "login": "User ID"},
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to Spark Connect connection form."""
        from flask_babel import lazy_gettext
        from wtforms import BooleanField

        return {
            SparkConnectHook.PARAM_USE_SSL: BooleanField(lazy_gettext("Use SSL"), default=False),
        }
        logger.debug(">>> Entering get_connection_form_widgets()")
        logger.debug("<<< Exiting get_connection_form_widgets()")

    def __init__(self, conn_id: str = default_conn_name) -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(conn_id=%s)", conn_id)
        self._conn_id = conn_id
        logger.debug("__init__(self=%s,conn_id=%s): self._conn_id → %s", self, conn_id, self._conn_id)
        logger.debug("<<< Exiting __init__(conn_id=%s)", conn_id)

    def get_connection_url(self) -> str:
        logger.debug(">>> Entering get_connection_url()")
        conn = self.get_connection(self._conn_id)
        logger.debug("get_connection_url(): conn → %s", conn)
        logger.debug("get_connection_url(self=%s): conn → %s", self, conn)

        host = cast("str", conn.host)
        logger.debug("get_connection_url(): host → %s", host)
        logger.info("get_connection_url(self=%s): host → %s", self, host)
        if host.find("://") == -1:
            host = f"sc://{host}"
        if conn.port:
            host = f"{host}:{conn.port}"

        url = urlparse(host)
        logger.info("get_connection_url(self=%s): url → %s", self, url)
        logger.debug("get_connection_url(): url → %s", url)

        if url.path:
            raise ValueError("Path {url.path} is not supported in Spark Connect connection URL")

        params = []
        logger.debug("get_connection_url(self=%s): params → %s", self, params)

        if conn.login:
            params.append(f"{SparkConnectHook.PARAM_USER_ID}={quote(conn.login)}")

        if conn.password:
            params.append(f"{SparkConnectHook.PARAM_TOKEN}={quote(conn.password)}")

        use_ssl = conn.extra_dejson.get(SparkConnectHook.PARAM_USE_SSL)
        logger.debug("get_connection_url(self=%s): use_ssl → %s", self, use_ssl)
        logger.debug("get_connection_url(): use_ssl → %s", use_ssl)
        if use_ssl is not None:
            params.append(f"{SparkConnectHook.PARAM_USE_SSL}={quote(str(use_ssl))}")

            logger.debug("<<< Exiting get_connection_url()")
        return urlunparse(
            (
                "sc",
                url.netloc,
                "/",
                ";".join(params),  # params
                "",
                url.fragment,
            )
        )
