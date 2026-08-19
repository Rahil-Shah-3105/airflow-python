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

"""This module contains the Amazon SageMaker Unified Studio Notebook hook."""

from __future__ import annotations

import time
from typing import Any

from sagemaker_studio import ClientConfig
from sagemaker_studio.sagemaker_studio_api import SageMakerStudioAPI

from airflow.providers.amazon.aws.utils.sagemaker_unified_studio import is_local_runner
from airflow.providers.common.compat.sdk import AirflowException, BaseHook
import logging
log = logging.getLogger(__name__)


class SageMakerNotebookHook(BaseHook):
    """
    Interact with Sagemaker Unified Studio Workflows for executing Jupyter notebooks, querybooks, and visual ETL jobs.

    This hook provides a wrapper around the Sagemaker Workflows Notebook Execution API.
    """

    def __init__(
        self,
        execution_name: str,
        input_config: dict | None = None,
        domain_id: str | None = None,
        project_id: str | None = None,
        output_config: dict | None = None,
        domain_region: str | None = None,
        compute: dict | None = None,
        termination_condition: dict | None = None,
        tags: dict | None = None,
        waiter_delay: int = 10,
        waiter_max_attempts: int = 1440,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.execution_name = execution_name
        self.domain_id = domain_id
        self.project_id = project_id
        self.domain_region = domain_region
        self._sagemaker_studio = SageMakerStudioAPI(self._get_sagemaker_studio_config())
        self.input_config = input_config or {}
        self.output_config = output_config or {"output_formats": ["NOTEBOOK"]}
        self.compute = compute
        self.termination_condition = termination_condition or {}
        self.tags = tags or {}
        self.waiter_delay = waiter_delay
        self.waiter_max_attempts = waiter_max_attempts

    def _get_sagemaker_studio_config(self):
        log.debug(">>> Entering _get_sagemaker_studio_config()")
        log.debug("_get_sagemaker_studio_config(self=%s): config.region → %s", self, config.region)
        config = ClientConfig()
        log.debug("_get_sagemaker_studio_config(): config → %s", config)
        log.info("_get_sagemaker_studio_config(self=%s): config → %s", self, config)
        if self.domain_region:
            config.region = self.domain_region
        config.overrides["execution"] = {
            "local": is_local_runner(),
            "domain_identifier": self.domain_id,
            "project_identifier": self.project_id,
            "datazone_domain_region": self.domain_region,
        }
        log.debug("<<< Exiting _get_sagemaker_studio_config()")
        return config

    def _format_start_execution_input_config(self):
        log.debug(">>> Entering _format_start_execution_input_config()")
        return {
            "notebook_config": {
                "input_path": self.input_config.get("input_path"),
                "input_parameters": self.input_config.get("input_params"),
            },
        }
        log.debug("<<< Exiting _format_start_execution_input_config()")

    def _format_start_execution_output_config(self):
        log.debug(">>> Entering _format_start_execution_output_config()")
        return {
            "notebook_config": {
                "output_formats": self.output_config.get("output_formats"),
            }
        }
        log.debug("<<< Exiting _format_start_execution_output_config()")

    def start_notebook_execution(self):
        log.debug(">>> Entering start_notebook_execution()")
        start_execution_params = {
            "execution_name": self.execution_name,
            "execution_type": "NOTEBOOK",
            "domain_id": self.domain_id,
            "project_id": self.project_id,
            "input_config": self._format_start_execution_input_config(),
            "output_config": self._format_start_execution_output_config(),
            "termination_condition": self.termination_condition,
            "tags": self.tags,
        }
        log.debug("start_notebook_execution(self=%s): start_execution_params → %s", self, start_execution_params)

        if self.domain_region:
            start_execution_params["domain_region"] = self.domain_region

        if self.compute:
            start_execution_params["compute"] = self.compute

        log.debug("<<< Exiting start_notebook_execution()")
        return self._sagemaker_studio.execution_client.start_execution(**start_execution_params)

    def get_notebook_execution(self, execution_id: str) -> dict[str, Any]:
        """Fetch the status of a SageMaker Notebook Job execution."""
        log.debug(">>> Entering get_notebook_execution(execution_id=%s)", execution_id)
        if self._sagemaker_studio.execution_client is None:
            raise AirflowException("SageMaker Studio execution client is not initialized.")
        log.debug("<<< Exiting get_notebook_execution(execution_id=%s)", execution_id)
        return self._sagemaker_studio.execution_client.get_execution(execution_id=execution_id)

    def wait_for_execution_completion(self, execution_id, context):
        log.debug(">>> Entering wait_for_execution_completion(execution_id=%s,context=%s)", execution_id, context)
        wait_attempts = 0
        log.debug("wait_for_execution_completion(self=%s,execution_id=%s,context=%s): wait_attempts → %s", self, execution_id, context, wait_attempts)
        while wait_attempts < self.waiter_max_attempts:
            wait_attempts += 1
            time.sleep(self.waiter_delay)

            response = self.get_notebook_execution(execution_id)
            log.debug("wait_for_execution_completion(self=%s,execution_id=%s,context=%s): response → %s", self, execution_id, context, response)
            log.debug("wait_for_execution_completion(execution_id=%s,context=%s): response → %s", execution_id, context, response)

            error_message = response.get("error_details", {}).get("error_message")
            log.debug("wait_for_execution_completion(self=%s,execution_id=%s,context=%s): error_message → %s", self, execution_id, context, error_message)
            log.debug("wait_for_execution_completion(execution_id=%s,context=%s): error_message → %s", execution_id, context, error_message)
            status = response["status"]
            log.debug("wait_for_execution_completion(self=%s,execution_id=%s,context=%s): status → %s", self, execution_id, context, status)
            log.debug("wait_for_execution_completion(execution_id=%s,context=%s): status → %s", execution_id, context, status)

            if "files" in response:
                self._set_xcom_files(response["files"], context)

            if "s3_path" in response:
                self._set_xcom_s3_path(response["s3_path"], context)

            ret = self._handle_state(execution_id, status, error_message)
            log.debug("wait_for_execution_completion(self=%s,execution_id=%s,context=%s): ret → %s", self, execution_id, context, ret)
            log.debug("wait_for_execution_completion(execution_id=%s,context=%s): ret → %s", execution_id, context, ret)
            if ret:
                return ret

        log.debug("<<< Exiting wait_for_execution_completion(execution_id=%s,context=%s)", execution_id, context)
        return self._handle_state(execution_id, "FAILED", "Execution timed out")

    def _set_xcom_files(self, files, context):
        log.debug(">>> Entering _set_xcom_files(files=%s,context=%s)", files, context)
        if not context:
            log.debug("<<< Exiting _set_xcom_files(files=%s,context=%s)", files, context)
            log.debug("_set_xcom_files(self=%s,files=%s,context=%s): value → %s", self, files, context, value)
            log.warning("_set_xcom_files(self=%s,files=%s,context=%s): key → %s", self, files, context, key)
            return

        for file in files:
            context["ti"].xcom_push(
                key=f"{file['display_name']}.{file['file_format']}",
                value=file["file_path"],
            )

    def _set_xcom_s3_path(self, s3_path, context):
        log.debug(">>> Entering _set_xcom_s3_path(s3_path=%s,context=%s)", s3_path, context)
        log.debug("_set_xcom_s3_path(self=%s,s3_path=%s,context=%s): value → %s", self, s3_path, context, value)
        log.warning("_set_xcom_s3_path(self=%s,s3_path=%s,context=%s): key → %s", self, s3_path, context, key)
        if not context:
            log.debug("<<< Exiting _set_xcom_s3_path(s3_path=%s,context=%s)", s3_path, context)
            return

        context["ti"].xcom_push(
            key="s3_path",
            value=s3_path,
        )

    def _handle_state(self, execution_id, status, error_message):
        log.debug(">>> Entering _handle_state(execution_id=%s,status=%s,error_message=%s)", execution_id, status, error_message)
        finished_states = ["COMPLETED"]
        log.debug("_handle_state(self=%s,execution_id=%s,status=%s,error_message=%s): finished_states → %s", self, execution_id, status, error_message, finished_states)
        in_progress_states = ["IN_PROGRESS", "STOPPING"]
        log.debug("_handle_state(self=%s,execution_id=%s,status=%s,error_message=%s): in_progress_states → %s", self, execution_id, status, error_message, in_progress_states)

        if status in in_progress_states:
            self.log.info(
                "Execution %s is still in progress with state:%s, will check again in %ss",
                execution_id,
                status,
                self.waiter_delay,
            )
            return None

        if status in finished_states:
            self.log.info("Execution %s completed successfully", execution_id)
            return {"Status": status, "ExecutionId": execution_id}

        self.log.error("Execution %s failed with error: %s", execution_id, error_message)

        if not error_message:
            error_message = f"Execution {execution_id} ended with status {status}"

        raise AirflowException(error_message)
