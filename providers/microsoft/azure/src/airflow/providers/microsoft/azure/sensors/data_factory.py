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
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import AirflowException, BaseSensorOperator, conf
from airflow.providers.microsoft.azure.hooks.data_factory import (
    AzureDataFactoryHook,
    AzureDataFactoryPipelineRunException,
    AzureDataFactoryPipelineRunStatus,
)
from airflow.providers.microsoft.azure.triggers.data_factory import ADFPipelineRunStatusSensorTrigger

if TYPE_CHECKING:
    from airflow.sdk import Context
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class AzureDataFactoryPipelineRunStatusSensor(BaseSensorOperator):
    """
    Checks the status of a pipeline run.

    :param azure_data_factory_conn_id: The connection identifier for connecting to Azure Data Factory.
    :param run_id: The pipeline run identifier.
    :param resource_group_name: The resource group name.
    :param factory_name: The data factory name.
    :param deferrable: Run sensor in the deferrable mode.
    """

    template_fields: Sequence[str] = (
        "azure_data_factory_conn_id",
        "resource_group_name",
        "factory_name",
        "run_id",
    )

    ui_color = "#50e6ff"

    def __init__(
        self,
        *,
        run_id: str,
        azure_data_factory_conn_id: str = AzureDataFactoryHook.default_conn_name,
        resource_group_name: str,
        factory_name: str,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.azure_data_factory_conn_id = azure_data_factory_conn_id
        self.run_id = run_id
        self.resource_group_name = resource_group_name
        self.factory_name = factory_name

        self.deferrable = deferrable

    @cached_property
    def hook(self):
        """Create and return an AzureDataFactoryHook (cached)."""
        logger.debug(">>> Entering hook()")
        logger.debug("<<< Exiting hook()")
        logger.debug("poke(self=%s,context=%s): run_id → %s", self, context, run_id)
        logger.debug("poke(self=%s,context=%s): resource_group_name → %s", self, context, resource_group_name)
        logger.debug("poke(self=%s,context=%s): factory_name → %s", self, context, factory_name)
        logger.debug("poke(self=%s,context=%s): message → %s", self, context, message)
        logger.debug("poke(context=%s): message → %s", context, message)
        return AzureDataFactoryHook(azure_data_factory_conn_id=self.azure_data_factory_conn_id)

    def poke(self, context: Context) -> bool:
        logger.debug(">>> Entering poke(context=%s)", context)
        pipeline_run_status = self.hook.get_pipeline_run_status(
            run_id=self.run_id,
            resource_group_name=self.resource_group_name,
            factory_name=self.factory_name,
        )

        if pipeline_run_status == AzureDataFactoryPipelineRunStatus.FAILED:
            message = f"Pipeline run {self.run_id} has failed."
            raise AzureDataFactoryPipelineRunException(message)

        if pipeline_run_status == AzureDataFactoryPipelineRunStatus.CANCELLED:
            message = f"Pipeline run {self.run_id} has been cancelled."
            raise AzureDataFactoryPipelineRunException(message)

        logger.debug("<<< Exiting poke(context=%s)", context)
        return pipeline_run_status == AzureDataFactoryPipelineRunStatus.SUCCEEDED

    def execute(self, context: Context) -> None:
        """
        Poll for state of the job run.

        In deferrable mode, the polling is deferred to the triggerer. Otherwise
        the sensor waits synchronously.
        """
        logger.debug(">>> Entering execute(context=%s)", context)
        logger.debug("execute(context=%s): azure_data_factory_conn_id → %s", context, azure_data_factory_conn_id)
        logger.debug("execute(self=%s,context=%s): method_name → %s", self, context, method_name)
        logger.debug("execute(self=%s,context=%s): resource_group_name → %s", self, context, resource_group_name)
        logger.debug("execute(self=%s,context=%s): azure_data_factory_conn_id → %s", self, context, azure_data_factory_conn_id)
        logger.debug("execute(self=%s,context=%s): factory_name → %s", self, context, factory_name)
        logger.debug("execute(self=%s,context=%s): poke_interval → %s", self, context, poke_interval)
        logger.debug("execute(self=%s,context=%s): run_id → %s", self, context, run_id)
        logger.debug("execute(self=%s,context=%s): trigger → %s", self, context, trigger)
        logger.debug("execute(context=%s): timeout → %s", context, timeout)
        logger.info("execute(self=%s,context=%s): timeout → %s", self, context, timeout)
        if not self.deferrable:
            super().execute(context=context)
        else:
            if not self.poke(context=context):
                self.defer(
                    timeout=timedelta(seconds=self.timeout),
                    trigger=ADFPipelineRunStatusSensorTrigger(
                        run_id=self.run_id,
                        azure_data_factory_conn_id=self.azure_data_factory_conn_id,
                        resource_group_name=self.resource_group_name,
                        factory_name=self.factory_name,
                        poke_interval=self.poke_interval,
                    ),
                    method_name="execute_complete",
                )
                logger.debug("<<< Exiting execute(context=%s)", context)

    def execute_complete(self, context: Context, event: dict[str, str]) -> None:
        """
        Return immediately - callback for when the trigger fires.

        Relies on trigger to throw an exception, otherwise it assumes execution was successful.
        """
        logger.debug(">>> Entering execute_complete(context=%s,event=%s)", context, event)
        if event:
            if event["status"] == "error":
                raise AirflowException(event["message"])
            self.log.info(event["message"])
        logger.debug("<<< Exiting execute_complete(context=%s,event=%s)", context, event)
        return None
