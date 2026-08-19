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

import re
from functools import cached_property
from typing import TYPE_CHECKING

from google.api_core.exceptions import InvalidArgument, NotFound, PermissionDenied
from google.cloud.secretmanager_v1 import SecretManagerServiceClient

from airflow.providers.google.common.consts import CLIENT_INFO
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from google.auth.credentials import Credentials
    log = structlog.get_logger(__name__)

SECRET_ID_PATTERN = r"^[a-zA-Z0-9-_]*$"


class _SecretManagerClient(LoggingMixin):
    """
    Retrieve Secrets object from Google Cloud Secrets Manager.

    This is a common class reused between SecretsManager and Secrets Hook that
    provides the shared authentication and verification mechanisms. This class
    should not be used directly; use SecretsManager or SecretsHook instead.

    :param credentials: Credentials used to authenticate to GCP
    """

    def __init__(
        self,
        credentials: Credentials,
    ) -> None:
        super().__init__()
        self.credentials = credentials

    @staticmethod
    def is_valid_secret_name(secret_name: str) -> bool:
        """
        Whether the secret name is valid.

        :param secret_name: name of the secret
        """
        log.debug(">>> Entering is_valid_secret_name(secret_name=<redacted>)")
        log.debug("<<< Exiting is_valid_secret_name(secret_name=<redacted>)")
        return bool(re.match(SECRET_ID_PATTERN, secret_name))

    @cached_property
    def client(self) -> SecretManagerServiceClient:
        """Create an authenticated KMS client."""
        log.debug(">>> Entering client()")
        _client = SecretManagerServiceClient(credentials=self.credentials, client_info=CLIENT_INFO)
        log.debug("client(self=%s): _client → %s", self, _client)
        log.debug("client(): _client → %s", _client)
        log.debug("<<< Exiting client()")
        return _client

    def get_secret(self, secret_id: str, project_id: str, secret_version: str = "latest") -> str | None:
        """
        Get secret value from the Secret Manager.

        :param secret_id: Secret Key
        :param project_id: Project id to use
        :param secret_version: version of the secret (default is 'latest')
        """
        log.debug(">>> Entering get_secret(secret_id=<redacted>,project_id=%s,secret_version=<redacted>)", project_id)
        name = self.client.secret_version_path(project_id, secret_id, secret_version)
        log.debug("get_secret(self=%s,secret_id=<redacted>,project_id=%s,secret_version=<redacted>): name → %s", self, project_id, name)
        try:
            response = self.client.access_secret_version(request={"name": name})
            log.debug("get_secret(self=%s,secret_id=<redacted>,project_id=%s,secret_version=<redacted>): response → %s", self, project_id, response)
            value = response.payload.data.decode("UTF-8")
            log.debug("get_secret(self=%s,secret_id=<redacted>,project_id=%s,secret_version=<redacted>): value → %s", self, project_id, value)
            return value
        except NotFound:
            self.log.debug("Google Cloud API Call Error (NotFound): Secret ID %s not found.", secret_id)
            return None
        except PermissionDenied:
            self.log.error(
                """Google Cloud API Call Error (PermissionDenied): No access for Secret ID %s.
                Did you add 'secretmanager.versions.access' permission?""",
                secret_id,
            )
            log.debug("<<< Exiting get_secret(secret_id=<redacted>,project_id=%s,secret_version=<redacted>)", project_id)
            return None
        except InvalidArgument:
            self.log.error(
                """Google Cloud API Call Error (InvalidArgument): Invalid secret ID %s.
                Only ASCII alphabets (a-Z), numbers (0-9), dashes (-), and underscores (_)
                are allowed in the secret ID.
                """,
                secret_id,
            )
            return None
