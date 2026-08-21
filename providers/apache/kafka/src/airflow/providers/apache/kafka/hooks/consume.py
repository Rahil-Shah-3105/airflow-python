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

from confluent_kafka import Consumer, KafkaError

from airflow.providers.apache.kafka.hooks.base import KafkaBaseHook
import logging
local_logger = logging.getLogger("airflow")


class KafkaAuthenticationError(Exception):
    """Custom exception for Kafka authentication failures."""

    pass


def error_callback(err):
    """Handle kafka errors."""
    local_logger.debug(">>> Entering error_callback(err=%s)", err)
    if err.code() == KafkaError._AUTHENTICATION:
        raise KafkaAuthenticationError(f"Authentication failed: {err}")
    print("Exception received: ", err)
    local_logger.debug("<<< Exiting error_callback(err=%s)", err)


class KafkaConsumerHook(KafkaBaseHook):
    """
    A hook for creating a Kafka Consumer.

    :param kafka_config_id: The connection object to use, defaults to "kafka_default"
    :param topics: A list of topics to subscribe to.
    """

    def __init__(self, topics: Sequence[str], kafka_config_id=KafkaBaseHook.default_conn_name) -> None:
        super().__init__(kafka_config_id=kafka_config_id)
        local_logger.debug(">>> Entering __init__(topics=%s,kafka_config_id=%s)", topics, kafka_config_id)
        local_logger.debug("__init__(self=%s,topics=%s,kafka_config_id=%s): self.topics → %s", self, topics, kafka_config_id, self.topics)
        self.topics = topics
        local_logger.debug("<<< Exiting __init__(topics=%s,kafka_config_id=%s)", topics, kafka_config_id)

    def _get_client(self, config) -> Consumer:
        local_logger.debug(">>> Entering _get_client(config=%s)", config)
        local_logger.debug("_get_client(self=%s,config=%s): config_shallow → %s", self, config, config_shallow)
        local_logger.debug("_get_client(config=%s): config_shallow → %s", config, config_shallow)
        config_shallow = config.copy()
        # KafkaBaseHook resolves user-provided callbacks. Set a default if
        # none was provided for ``error_cb``.
        if config_shallow.get("error_cb") is None:
            config_shallow["error_cb"] = error_callback
        local_logger.debug("<<< Exiting _get_client(config=%s)", config)
        return Consumer(config_shallow)

    def get_consumer(self) -> Consumer:
        """Return a Consumer that has been subscribed to topics."""
        local_logger.debug(">>> Entering get_consumer()")
        local_logger.debug("get_consumer(self=%s): consumer → %s", self, consumer)
        consumer = self.get_conn
        consumer.subscribe(self.topics)

        local_logger.debug("<<< Exiting get_consumer()")
        return consumer
