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

from typing import TYPE_CHECKING

from botocore.waiter import Waiter, WaiterModel, create_waiter_with_client

if TYPE_CHECKING:
    import boto3
    import logging
log = logging.getLogger(__name__)


class BaseBotoWaiter:
    """
    Used to create custom Boto3 Waiters.

    For more details, see airflow/providers/amazon/aws/waiters/README.md
    """

    def __init__(self, client: boto3.client, model_config: dict, deferrable: bool = False) -> None:
        log.debug(">>> Entering __init__(client=%s,model_config=%s,deferrable=%s)", client, model_config, deferrable)
        self.model = WaiterModel(model_config)
        log.debug("__init__(client=%s,model_config=%s,deferrable=%s): self.model → %s", client, model_config, deferrable, self.model)
        self.client = client
        log.debug("__init__(self=%s,client=%s,model_config=%s,deferrable=%s): self.client → %s", self, client, model_config, deferrable, self.client)
        self.deferrable = deferrable
        log.debug("__init__(self=%s,client=%s,model_config=%s,deferrable=%s): self.deferrable → %s", self, client, model_config, deferrable, self.deferrable)
        log.debug("<<< Exiting __init__(client=%s,model_config=%s,deferrable=%s)", client, model_config, deferrable)

    def _get_async_waiter_with_client(self, waiter_name: str):
        log.debug(">>> Entering _get_async_waiter_with_client(waiter_name=%s)", waiter_name)
        from aiobotocore.waiter import create_waiter_with_client as create_async_waiter_with_client

        log.debug("<<< Exiting _get_async_waiter_with_client(waiter_name=%s)", waiter_name)
        return create_async_waiter_with_client(
            waiter_name=waiter_name, waiter_model=self.model, client=self.client
        )

    def waiter(self, waiter_name: str) -> Waiter:
        log.debug(">>> Entering waiter(waiter_name=%s)", waiter_name)
        if self.deferrable:
            return self._get_async_waiter_with_client(waiter_name=waiter_name)

        return create_waiter_with_client(waiter_name=waiter_name, waiter_model=self.model, client=self.client)
