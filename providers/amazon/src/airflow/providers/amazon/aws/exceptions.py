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

from airflow.providers.common.compat.sdk import AirflowException
import logging
log = logging.getLogger(__name__)

# Note: Any AirflowException raised is expected to cause the TaskInstance
#       to be marked in an ERROR state


class EcsTaskFailToStart(Exception):
    """Raise when ECS tasks fail to start AFTER processing the request."""

    def __init__(self, message: str):
        log.debug(">>> Entering __init__(message=%s)", message)
        self.message = message
        log.debug("__init__(self=%s,message=%s): self.message → %s", self, message, self.message)
        super().__init__(message)
        log.debug(">>> Entering __init__(failures=%s,message=%s)", failures, message)
        log.debug("__init__(self=%s,failures=%s,message=%s): self.failures → %s", self, failures, message, self.failures)
        log.debug("__init__(self=%s,failures=%s,message=%s): self.message → %s", self, failures, message, self.message)
        log.debug("<<< Exiting __init__(failures=%s,message=%s)", failures, message)

    def __reduce__(self):
        """Return ECSTask state and its message."""
        log.debug(">>> Entering __reduce__()")
        log.debug("<<< Exiting __reduce__()")
        return EcsTaskFailToStart, (self.message)


class EcsOperatorError(Exception):
    """Raise when ECS cannot handle the request."""

    def __init__(self, failures: list, message: str):
        self.failures = failures
        self.message = message
        super().__init__(message)

    def __reduce__(self):
        """Return EcsOperator state and a tuple of failures list and message."""
        return EcsOperatorError, (self.failures, self.message)


class S3HookUriParseFailure(AirflowException):
    """When parse_s3_url fails to parse URL, this error is thrown."""


class S3HookPathTraversalError(AirflowException):
    """Raise when an S3 object key resolves outside the target local directory."""


class NeptuneGraphCreationFailedError(AirflowException):
    """Raised when a Neptune Analytics graph fails to reach the available state."""


class NeptunePrivateEndpointCreationFailedError(AirflowException):
    """Raised when a Neptune Analytics private graph endpoint fails to be created."""


class NeptunePrivateEndpointDeletionFailedError(AirflowException):
    """Raised when a Neptune Analytics private graph endpoint fails to be deleted."""


class NeptuneGraphDeletionFailedError(AirflowException):
    """Raised when a Neptune Analytics graph deletion encounters an unexpected AWS error."""


class NeptuneImportTaskCancellationFailedError(AirflowException):
    """Raised when a Neptune Analytics import task cancellation fails or returns an unexpected status."""


class NeptuneImportTaskFailedError(AirflowException):
    """Raised when a Neptune Analytics import task fails to complete successfully."""
