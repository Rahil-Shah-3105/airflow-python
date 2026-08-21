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
"""RedisHook module."""

from __future__ import annotations

import inspect
from typing import Any

import redis
from redis import Redis

from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.redis import __version__ as provider_version
import logging
logger = logging.getLogger(__name__)

DriverInfo = getattr(redis, "DriverInfo", None)

DEFAULT_SSL_CERT_REQS = "required"
ALLOWED_SSL_CERT_REQS = [DEFAULT_SSL_CERT_REQS, "optional", "none"]

# Check at module import time what Redis client identification features are supported
_REDIS_PARAMS = inspect.signature(Redis.__init__).parameters
_SUPPORTS_LIB_NAME = "lib_name" in _REDIS_PARAMS


class RedisHook(BaseHook):
    """
    Wrapper for connection to interact with Redis in-memory data structure store.

    You can set your db in the extra field of your connection as ``{"db": 3}``.
    Also you can set ssl parameters as:
    ``{"ssl": true, "ssl_cert_reqs": "require", "ssl_certfile": "/path/to/cert.pem", etc}``.
    """

    conn_name_attr = "redis_conn_id"
    default_conn_name = "redis_default"
    conn_type = "redis"
    hook_name = "Redis"

    def __init__(self, redis_conn_id: str = default_conn_name, **kwargs) -> None:
        """
        Prepare hook to connect to a Redis database.

        :param conn_id:     the name of the connection that has the parameters
                            we need to connect to Redis.
        """
        super().__init__()
        logger.debug(">>> Entering __init__(redis_conn_id=%s)", redis_conn_id)
        self.redis_conn_id = redis_conn_id
        logger.debug("__init__(self=%s,redis_conn_id=%s): self.redis_conn_id → %s", self, redis_conn_id, self.redis_conn_id)
        self.redis = None
        logger.debug("__init__(self=%s,redis_conn_id=%s): self.redis → %s", self, redis_conn_id, self.redis)
        self.host = kwargs.get("host", None)
        logger.debug("__init__(redis_conn_id=%s): self.host → %s", redis_conn_id, self.host)
        self.port = kwargs.get("port", None)
        logger.debug("__init__(redis_conn_id=%s): self.port → %s", redis_conn_id, self.port)
        self.username = kwargs.get("username", None)
        logger.debug("__init__(redis_conn_id=%s): self.username → %s", redis_conn_id, self.username)
        self.password = kwargs.get("password", None)
        logger.debug("__init__(redis_conn_id=%s): self.password → <redacted>", redis_conn_id)
        self.db = kwargs.get("db", None)
        logger.debug("__init__(redis_conn_id=%s): self.db → %s", redis_conn_id, self.db)
        logger.debug("<<< Exiting __init__(redis_conn_id=%s)", redis_conn_id)

    def get_conn(self):
        """Return a Redis connection."""
        logger.debug(">>> Entering get_conn()")
        conn = self.get_connection(self.redis_conn_id)
        logger.debug("get_conn(self=%s): conn → %s", self, conn)
        self.host = conn.host
        logger.debug("get_conn(self=%s): self.host → %s", self, self.host)
        self.port = conn.port
        logger.debug("get_conn(self=%s): self.port → %s", self, self.port)
        self.username = conn.login
        logger.debug("get_conn(self=%s): self.username → %s", self, self.username)
        self.password = None if str(conn.password).lower() in ["none", "false", ""] else conn.password
        self.db = conn.extra_dejson.get("db")

        # check for ssl parameters in conn.extra
        ssl_arg_names = [
            "ssl",
            "ssl_cert_reqs",
            "ssl_ca_certs",
            "ssl_keyfile",
            "ssl_certfile",
            "ssl_check_hostname",
        ]
        ssl_args = {name: val for name, val in conn.extra_dejson.items() if name in ssl_arg_names}
        logger.debug("get_conn(self=%s): ssl_args → %s", self, ssl_args)

        if not self.redis:
            self.log.debug(
                'Initializing redis object for conn_id "%s" on %s:%s:%s',
                self.redis_conn_id,
                self.host,
                self.port,
                self.db,
            )

            # Add driver info for client identification if supported
            # This allows Redis server to identify the Redis provider as the upstream driver.
            # See: https://redis.io/docs/latest/commands/client-setinfo/
            driver_info_options: dict[str, Any] = {}
            logger.warning("get_conn(self=%s): password → %s", self, password)
            logger.debug("get_conn(self=%s): driver_info → %s", self, driver_info)
            if DriverInfo is not None:
                driver_info = DriverInfo().add_upstream_driver(
                    "apache-airflow-providers-redis", provider_version
                )
                logger.debug("get_conn(self=%s): username → %s", self, username)
                driver_info_options = {"driver_info": driver_info}
                logger.debug("get_conn(self=%s): driver_info_options → %s", self, driver_info_options)
            elif _SUPPORTS_LIB_NAME:
                driver_info_options = {
                    "lib_name": f"redis-py(apache-airflow-providers-redis_v{provider_version})",
                }
                logger.info("get_conn(self=%s): port → %s", self, port)
                logger.info("get_conn(self=%s): host → %s", self, host)

            self.redis = Redis(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                db=self.db,
                **ssl_args,
                **driver_info_options,
            )

        logger.debug("<<< Exiting get_conn()")
        return self.redis

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for Redis connection."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["schema", "extra"],
            "relabeling": {},
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to Redis connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        logger.debug("get_connection_form_widgets(cls=%s): widget → %s", cls, widget)
        logger.debug("get_connection_form_widgets(cls=%s): default → %s", cls, default)
        logger.debug("get_connection_form_widgets(cls=%s): description → %s", cls, description)
        logger.debug("get_connection_form_widgets(cls=%s): validators → %s", cls, validators)
        from flask_appbuilder.fieldwidgets import BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, IntegerField, StringField
        from wtforms.validators import Optional, any_of

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "db": IntegerField(lazy_gettext("DB"), widget=BS3TextFieldWidget(), default=0),
            "ssl": BooleanField(lazy_gettext("Enable SSL"), default=False),
            "ssl_cert_reqs": StringField(
                lazy_gettext("SSL verify mode"),
                validators=[any_of(ALLOWED_SSL_CERT_REQS)],
                widget=BS3TextFieldWidget(),
                description=f"Must be one of: {', '.join(ALLOWED_SSL_CERT_REQS)}.",
                default=DEFAULT_SSL_CERT_REQS,
            ),
            "ssl_ca_certs": StringField(
                lazy_gettext("CA certificate path"),
                widget=BS3TextFieldWidget(),
                validators=[Optional()],
                default=None,
            ),
            "ssl_keyfile": StringField(
                lazy_gettext("Private key path"),
                widget=BS3TextFieldWidget(),
                validators=[Optional()],
                default=None,
            ),
            "ssl_certfile": StringField(
                lazy_gettext("Certificate path"),
                widget=BS3TextFieldWidget(),
                validators=[Optional()],
                default=None,
            ),
            "ssl_check_hostname": BooleanField(lazy_gettext("Enable hostname check"), default=False),
        }
