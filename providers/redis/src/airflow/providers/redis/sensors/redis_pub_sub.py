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

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import BaseSensorOperator
from airflow.providers.redis.hooks.redis import RedisHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    import logging
logger = logging.getLogger(__name__)


class RedisPubSubSensor(BaseSensorOperator):
    """
    Redis sensor for reading a message from pub sub channels.

    :param channels: The channels to be subscribed to (templated)
    :param redis_conn_id: the redis connection id
    """

    template_fields: Sequence[str] = ("channels",)
    ui_color = "#f0eee4"

    def __init__(self, *, channels: list[str] | str, redis_conn_id: str, **kwargs) -> None:
        super().__init__(**kwargs)
        logger.debug(">>> Entering __init__(channels=%s,redis_conn_id=%s)", channels, redis_conn_id)
        self.channels = channels
        logger.debug("__init__(self=%s,channels=%s,redis_conn_id=%s): self.channels → %s", self, channels, redis_conn_id, self.channels)
        logger.debug("<<< Exiting __init__(channels=%s,redis_conn_id=%s)", channels, redis_conn_id)
        self.redis_conn_id = redis_conn_id
        logger.debug("__init__(self=%s,channels=%s,redis_conn_id=%s): self.redis_conn_id → %s", self, channels, redis_conn_id, self.redis_conn_id)

    @cached_property
    def pubsub(self):
        logger.debug(">>> Entering pubsub()")
        hook = RedisHook(redis_conn_id=self.redis_conn_id).get_conn().pubsub()
        logger.debug("pubsub(): hook → %s", hook)
        logger.debug("pubsub(self=%s): hook → %s", self, hook)
        hook.subscribe(self.channels)
        logger.debug("<<< Exiting pubsub()")
        return hook

    def poke(self, context: Context) -> bool:
        """
        Check for message on subscribed channels and write to xcom the message with key ``message``.

        An example of message ``{'type': 'message', 'pattern': None, 'channel': b'test', 'data': b'hello'}``

        :param context: the context object
        :return: ``True`` if message (with type 'message') is available or ``False`` if not
        """
        self.log.info("RedisPubSubSensor checking for message on channels: %s", self.channels)
        message = self.pubsub.get_message()
        self.log.info("Message %s from channel %s", message, self.channels)

        # Process only message types
        if message and message["type"] == "message":
            context["ti"].xcom_push(key="message", value=message)
            self.pubsub.unsubscribe(self.channels)

            return True

        return False
