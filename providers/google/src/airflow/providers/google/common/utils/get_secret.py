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

from google.cloud.exceptions import NotFound

from airflow.providers.google.cloud.hooks.secret_manager import (
    GoogleCloudSecretManagerHook,
)
log = structlog.get_logger(__name__)


def get_secret(secret_id: str) -> str:
    log.debug(">>> Entering get_secret(secret_id=<redacted>)")
    hook = GoogleCloudSecretManagerHook()
    log.debug("get_secret(secret_id=<redacted>): hook → %s", hook)
    if hook.secret_exists(secret_id=secret_id):
        log.debug("<<< Exiting get_secret(secret_id=<redacted>)")
        return hook.access_secret(secret_id=secret_id).payload.data.decode()
    raise NotFound("The secret '%s' not found", secret_id)
