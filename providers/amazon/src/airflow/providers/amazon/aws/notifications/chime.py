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
from typing import TYPE_CHECKING

from airflow.providers.amazon.aws.hooks.chime import ChimeWebhookHook
from airflow.providers.common.compat.notifier import BaseNotifier

if TYPE_CHECKING:
    from airflow.sdk import Context
    import logging
log = logging.getLogger(__name__)


class ChimeNotifier(BaseNotifier):
    """
    Chime notifier to send messages to a chime room via callbacks.

    :param chime_conn_id: The chime connection to use with Endpoint as "https://hooks.chime.aws" and
        the webhook token in the form of ```{webhook.id}?token{webhook.token}```
    :param message: The message to send to the chime room associated with the webhook.

    """

    template_fields = ("message",)

    def __init__(self, *, chime_conn_id: str, message: str = "This is the default chime notifier message"):
        super().__init__()
        log.debug(">>> Entering __init__(chime_conn_id=%s,message=%s)", chime_conn_id, message)
        self.chime_conn_id = chime_conn_id
        log.debug("__init__(self=%s,chime_conn_id=%s,message=%s): self.chime_conn_id → %s", self, chime_conn_id, message, self.chime_conn_id)
        log.debug("<<< Exiting __init__(chime_conn_id=%s,message=%s)", chime_conn_id, message)
        self.message = message
        log.debug("__init__(self=%s,chime_conn_id=%s,message=%s): self.message → %s", self, chime_conn_id, message, self.message)

    @cached_property
    def hook(self):
        """To reduce overhead cache the hook for the notifier."""
        log.debug(">>> Entering hook()")
        log.debug("<<< Exiting hook()")
        return ChimeWebhookHook(chime_conn_id=self.chime_conn_id)

    def notify(self, context: Context) -> None:
        """Send a message to a Chime Chat Room."""
        log.debug(">>> Entering notify(context=%s)", context)
        self.hook.send_message(message=self.message)
        log.debug("<<< Exiting notify(context=%s)", context)


send_chime_notification = ChimeNotifier
