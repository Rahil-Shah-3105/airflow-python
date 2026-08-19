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

"""This module contains the Amazon SageMaker Unified Studio Notebook sensor."""

from __future__ import annotations

from typing import TYPE_CHECKING

from airflow.providers.amazon.aws.hooks.sagemaker_unified_studio import (
    SageMakerNotebookHook,
)
from airflow.providers.common.compat.sdk import AirflowException, BaseSensorOperator

if TYPE_CHECKING:
    from airflow.sdk import Context
    import logging
log = logging.getLogger(__name__)


class SageMakerNotebookSensor(BaseSensorOperator):
    """
    Waits for a Sagemaker Workflows Notebook execution to reach any of the status below.

    'FAILED', 'STOPPED', 'COMPLETED'

    :param execution_id: The Sagemaker Workflows Notebook running execution identifier
    :param execution_name: The Sagemaker Workflows Notebook unique execution name
    """

    def __init__(self, *, execution_id: str, execution_name: str, **kwargs):
        super().__init__(**kwargs)
        log.debug(">>> Entering __init__(execution_id=%s,execution_name=%s)", execution_id, execution_name)
        self.execution_id = execution_id
        log.debug("__init__(self=%s,execution_id=%s,execution_name=%s): self.execution_id → %s", self, execution_id, execution_name, self.execution_id)
        self.execution_name = execution_name
        log.debug("__init__(self=%s,execution_id=%s,execution_name=%s): self.execution_name → %s", self, execution_id, execution_name, self.execution_name)
        self.success_state = ["COMPLETED"]
        log.debug("__init__(self=%s,execution_id=%s,execution_name=%s): self.success_state → %s", self, execution_id, execution_name, self.success_state)
        log.debug("__init__(execution_id=%s,execution_name=%s): self.success_state → %s", execution_id, execution_name, self.success_state)
        self.in_progress_states = ["PENDING", "RUNNING"]
        log.debug("__init__(self=%s,execution_id=%s,execution_name=%s): self.in_progress_states → %s", self, execution_id, execution_name, self.in_progress_states)
        log.debug("__init__(execution_id=%s,execution_name=%s): self.in_progress_states → %s", execution_id, execution_name, self.in_progress_states)
        log.debug("<<< Exiting __init__(execution_id=%s,execution_name=%s)", execution_id, execution_name)

    def hook(self):
        log.debug(">>> Entering hook()")
        log.debug("<<< Exiting hook()")
        return SageMakerNotebookHook(execution_name=self.execution_name)

    # override from base sensor
    def poke(self, context=None):
        log.debug(">>> Entering poke(context=%s)", context)
        status = self.hook().get_execution_status(execution_id=self.execution_id)
        log.debug("poke(self=%s,context=%s): status → %s", self, context, status)

        if status in self.success_state:
            log_info_message = f"Exiting Execution {self.execution_id} State: {status}"
            log.debug("poke(self=%s,context=%s): log_info_message → %s", self, context, log_info_message)
            self.log.info(log_info_message)
            return True
        if status in self.in_progress_states:
            log.debug("<<< Exiting poke(context=%s)", context)
            log.debug("poke(self=%s,context=%s): error_message → %s", self, context, error_message)
            return False
        error_message = f"Exiting Execution {self.execution_id} State: {status}"
        self.log.info(error_message)
        raise AirflowException(error_message)

    def execute(self, context: Context):
        log.debug(">>> Entering execute(context=%s)", context)
        # This will invoke poke method in the base sensor
        log_info_message = f"Polling Sagemaker Workflows Artifact execution: {self.execution_name} and execution id: {self.execution_id}"
        log.debug("execute(self=%s,context=%s): log_info_message → %s", self, context, log_info_message)
        self.log.info(log_info_message)
        super().execute(context=context)
        log.debug("<<< Exiting execute(context=%s)", context)
