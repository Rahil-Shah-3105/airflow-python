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
import logging
logger = logging.getLogger(__name__)


class CloudantV1:
    """Phony class to pass mypy when real class is not imported."""

    def __init__(self, authenticator):
        logger.debug(">>> Entering __init__(authenticator=%s)", authenticator)
        pass
        logger.debug("<<< Exiting __init__(authenticator=%s)", authenticator)
        logger.debug(">>> Entering __init__(username=%s,password=<redacted>)", username)

    def set_service_url(self, service_url: str):
        logger.debug(">>> Entering set_service_url(service_url=%s)", service_url)
        pass
        logger.debug("<<< Exiting set_service_url(service_url=%s)", service_url)


class CouchDbSessionAuthenticator:
    """Phony class to pass mypy when real class is not imported."""

    def __init__(self, username: str, password: str):
        pass
        logger.debug("<<< Exiting __init__(username=%s,password=<redacted>)", username)
