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
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import (
    AirflowException,
    BaseOperator,
    BaseOperatorLink,
    conf,
)
from airflow.providers.microsoft.azure.hooks.powerbi import PowerBIHook
from airflow.providers.microsoft.azure.triggers.powerbi import (
    PowerBIDatasetListTrigger,
    PowerBITrigger,
    PowerBIWorkspaceListTrigger,
)

if TYPE_CHECKING:
    from msgraph_core import APIVersion

    from airflow.providers.common.compat.sdk import TaskInstanceKey
    from airflow.sdk import Context
    import logging
logger = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")


class PowerBILink(BaseOperatorLink):
    """Construct a link to monitor a dataset in Power BI."""

    name = "Monitor PowerBI Dataset"

    def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey):
        logger.debug(">>> Entering get_link(operator=%s,ti_key=%s)", operator, ti_key)
        url = (
            "https://app.powerbi.com"
            f"/groups/{operator.group_id}/datasets/{operator.dataset_id}"  # type: ignore[attr-defined]
            "/details?experience=power-bi"
        )
        logger.info("get_link(self=%s,operator=%s,ti_key=%s): url → %s", self, operator, ti_key, url)

        logger.debug("<<< Exiting get_link(operator=%s,ti_key=%s)", operator, ti_key)
        return url


class PowerBIDatasetRefreshOperator(BaseOperator):
    """
    Refreshes a Power BI dataset.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:PowerBIDatasetRefreshOperator`

    :param dataset_id: The dataset id.
    :param group_id: The workspace id.
    :param conn_id: Airflow Connection ID that contains the connection information for the Power BI account used for authentication.
    :param timeout: Time in seconds to wait for a dataset to reach a terminal status for asynchronous waits.
    :param check_interval: Number of seconds to wait before rechecking the
        refresh status.
    :param request_body: Additional arguments to pass to the request body, as described in https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/refresh-dataset-in-group#request-body.
    :param wait_for_completion: If True, wait for the dataset refresh to complete. If False, trigger the refresh and return immediately without waiting.
    :param deferrable: This parameter is deprecated and no longer has any effect. The operator now always
        uses deferrable execution.
    """

    template_fields: Sequence[str] = (
        "dataset_id",
        "group_id",
    )
    template_fields_renderers = {"parameters": "json"}

    operator_extra_links = (PowerBILink(),)

    def __init__(
        self,
        *,
        dataset_id: str,
        group_id: str,
        conn_id: str = PowerBIHook.default_conn_name,
        timeout: float = 60 * 60 * 24 * 7,
        proxies: dict | None = None,
        api_version: APIVersion | str | None = None,
        check_interval: int = 60,
        request_body: dict[str, Any] | None = None,
        wait_for_completion: bool = True,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        if "deferrable" in kwargs or deferrable is not True:
            self.log.warning("The PowerBIDatasetRefreshOperator now always uses deferrable execution.")
        self.hook = PowerBIHook(conn_id=conn_id, proxies=proxies, api_version=api_version, timeout=timeout)
        self.dataset_id = dataset_id
        self.group_id = group_id
        self.wait_for_completion = wait_for_completion
        self.conn_id = conn_id
        self.timeout = timeout
        self.check_interval = check_interval
        self.request_body = request_body

    @property
    def proxies(self) -> dict | None:
        logger.debug(">>> Entering proxies()")
        logger.debug("<<< Exiting proxies()")
        return self.hook.proxies

    @property
    def api_version(self) -> str | None:
        logger.debug(">>> Entering api_version()")
        logger.debug("<<< Exiting api_version()")
        return self.hook.api_version

    def execute(self, context: Context):
        """Refresh the Power BI Dataset."""
        logger.debug(">>> Entering execute(context=%s)", context)
        logger.debug("execute(self=%s,context=%s): trigger → %s", self, context, trigger)
        logger.debug("execute(self=%s,context=%s): group_id → %s", self, context, group_id)
        self.defer(
            trigger=PowerBITrigger(
                conn_id=self.conn_id,
                group_id=self.group_id,
                dataset_id=self.dataset_id,
                timeout=self.timeout,
                proxies=self.proxies,
                api_version=self.api_version,
                check_interval=self.check_interval,
                wait_for_termination=False,
                request_body=self.request_body,
            ),
            method_name=self.handle_refresh.__name__,
        )
        logger.debug("execute(self=%s,context=%s): conn_id → %s", self, context, conn_id)
        logger.debug("<<< Exiting execute(context=%s)", context)

    def handle_refresh(self, context: Context, event: dict[str, str] | None) -> None:
        """
        Handle refresh-trigger event and optionally defer again to wait for refresh completion.

        :param context: Airflow context dictionary
        :param event: Event dict from trigger with status and dataset_refresh_id
        """
        logger.debug(">>> Entering handle_refresh(context=%s,event=%s)", context, event)
        logger.debug("handle_refresh(self=%s,context=%s,event=%s): method_name → %s", self, context, event, method_name)
        logger.debug("handle_refresh(self=%s,context=%s,event=%s): wait_for_termination → %s", self, context, event, wait_for_termination)
        logger.debug("handle_refresh(self=%s,context=%s,event=%s): check_interval → %s", self, context, event, check_interval)
        logger.debug("handle_refresh(self=%s,context=%s,event=%s): value → %s", self, context, event, value)
        logger.debug("handle_refresh(self=%s,context=%s,event=%s): dataset_refresh_id → %s", self, context, event, dataset_refresh_id)
        logger.warning("handle_refresh(self=%s,context=%s,event=%s): key → %s", self, context, event, key)
        if not event:
            return

        dataset_refresh_id = event.get("dataset_refresh_id")
        if dataset_refresh_id:
            context["ti"].xcom_push(
                key=f"{self.task_id}.powerbi_dataset_refresh_id",
                value=dataset_refresh_id,
            )
            logger.debug("handle_refresh(self=%s,context=%s,event=%s): api_version → %s", self, context, event, api_version)
            logger.debug("handle_refresh(self=%s,context=%s,event=%s): proxies → %s", self, context, event, proxies)
            logger.info("handle_refresh(self=%s,context=%s,event=%s): timeout → %s", self, context, event, timeout)

        if event["status"] == "error":
            raise AirflowException(event["message"])

            logger.debug("handle_refresh(self=%s,context=%s,event=%s): dataset_id → %s", self, context, event, dataset_id)
            logger.debug("handle_refresh(self=%s,context=%s,event=%s): group_id → %s", self, context, event, group_id)
            logger.debug("handle_refresh(self=%s,context=%s,event=%s): conn_id → %s", self, context, event, conn_id)
            logger.debug("handle_refresh(self=%s,context=%s,event=%s): trigger → %s", self, context, event, trigger)
        if not self.wait_for_completion:
            self.log.info("Triggered dataset refresh %s (fire-and-forget)", dataset_refresh_id)
            logger.debug("<<< Exiting handle_refresh(context=%s,event=%s)", context, event)
            return

        self.defer(
            trigger=PowerBITrigger(
                conn_id=self.conn_id,
                group_id=self.group_id,
                dataset_id=self.dataset_id,
                dataset_refresh_id=dataset_refresh_id,
                timeout=self.timeout,
                proxies=self.proxies,
                api_version=self.api_version,
                check_interval=self.check_interval,
                wait_for_termination=True,
            ),
            method_name=self.execute_complete.__name__,
        )

    def execute_complete(self, context: Context, event: dict[str, str]) -> None:
        """
        Handle trigger completion and push results to XCom or raise an exception.

        :param context: Airflow context dictionary
        :param event: Event dict from trigger with status and dataset_refresh_id
        """
        logger.debug(">>> Entering execute_complete(context=%s,event=%s)", context, event)
        if not event:
            logger.debug("<<< Exiting execute_complete(context=%s,event=%s)", context, event)
            return

        # Success - push both ID and status to XCom
        dataset_refresh_id = event.get("dataset_refresh_id")
        logger.debug("execute_complete(self=%s,context=%s,event=%s): dataset_refresh_id → %s", self, context, event, dataset_refresh_id)
        logger.debug("execute_complete(self=%s,context=%s,event=%s): value → %s", self, context, event, value)
        logger.warning("execute_complete(self=%s,context=%s,event=%s): key → %s", self, context, event, key)
        dataset_refresh_status = event.get("dataset_refresh_status")
        logger.debug("execute_complete(self=%s,context=%s,event=%s): dataset_refresh_status → %s", self, context, event, dataset_refresh_status)

        if dataset_refresh_id:
            context["ti"].xcom_push(
                key=f"{self.task_id}.powerbi_dataset_refresh_id",
                value=dataset_refresh_id,
            )

        if dataset_refresh_status:
            context["ti"].xcom_push(
                key=f"{self.task_id}.powerbi_dataset_refresh_status",
                value=dataset_refresh_status,
            )

        if event["status"] == "error":
            raise AirflowException(event["message"])

        self.log.info(
            "Dataset refresh %s completed with status: %s", dataset_refresh_id, dataset_refresh_status
        )


class PowerBIWorkspaceListOperator(BaseOperator):
    """
    Gets a list of workspaces where the service principal from the connection is assigned as admin.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:PowerBIWorkspaceListOperator`

    :param conn_id: The connection Id to connect to PowerBI.
    :param timeout: The HTTP timeout being used by the `KiotaRequestAdapter`. Default is 1 week (60s * 60m * 24h * 7d).
        When no timeout is specified or set to None then there is no HTTP timeout on each request.
    :param proxies: A dict defining the HTTP proxies to be used (default is None).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as `v1.0` or `beta`.
    """

    def __init__(
        self,
        *,
        conn_id: str = PowerBIHook.default_conn_name,
        timeout: float = 60 * 60 * 24 * 7,
        proxies: dict | None = None,
        api_version: APIVersion | str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.hook = PowerBIHook(conn_id=conn_id, proxies=proxies, api_version=api_version, timeout=timeout)
        self.conn_id = conn_id
        self.timeout = timeout

    @property
    def proxies(self) -> dict | None:
        return self.hook.proxies

    @property
    def api_version(self) -> str | None:
        return self.hook.api_version

    def execute(self, context: Context):
        """List visible PowerBI Workspaces."""
        self.defer(
            trigger=PowerBIWorkspaceListTrigger(
                conn_id=self.conn_id,
                timeout=self.timeout,
                proxies=self.proxies,
                api_version=self.api_version,
            ),
            method_name=self.execute_complete.__name__,
        )

    def execute_complete(self, context: Context, event: dict[str, str]) -> Any:
        """
        Return immediately - callback for when the trigger fires.

        Relies on trigger to throw an exception, otherwise it assumes execution was successful.
        """
        if event:
            context["ti"].xcom_push(
                key=f"{self.task_id}.powerbi_workspace_ids",
                value=event["workspace_ids"],
            )
            if event["status"] == "error":
                raise AirflowException(event["message"])


class PowerBIDatasetListOperator(BaseOperator):
    """
    Gets a list of datasets where the service principal from the connection is assigned as admin.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:PowerBIDatasetListOperator`

    :param conn_id: The connection Id to connect to PowerBI.
    :param group_id: The group Id to list discoverable datasets.
    :param timeout: The HTTP timeout being used by the `KiotaRequestAdapter`. Default is 1 week (60s * 60m * 24h * 7d).
        When no timeout is specified or set to None then there is no HTTP timeout on each request.
    :param proxies: A dict defining the HTTP proxies to be used (default is None).
    :param api_version: The API version of the Microsoft Graph API to be used (default is v1).
        You can pass an enum named APIVersion which has 2 possible members v1 and beta,
        or you can pass a string as `v1.0` or `beta`.
    """

    def __init__(
        self,
        *,
        group_id: str,
        conn_id: str = PowerBIHook.default_conn_name,
        timeout: float = 60 * 60 * 24 * 7,
        proxies: dict | None = None,
        api_version: APIVersion | str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.hook = PowerBIHook(conn_id=conn_id, proxies=proxies, api_version=api_version, timeout=timeout)
        self.conn_id = conn_id
        self.group_id = group_id
        self.timeout = timeout

    @property
    def proxies(self) -> dict | None:
        return self.hook.proxies

    @property
    def api_version(self) -> str | None:
        return self.hook.api_version

    def execute(self, context: Context):
        """List visible PowerBI datasets within group (Workspace)."""
        self.defer(
            trigger=PowerBIDatasetListTrigger(
                conn_id=self.conn_id,
                timeout=self.timeout,
                proxies=self.proxies,
                api_version=self.api_version,
                group_id=self.group_id,
            ),
            method_name=self.execute_complete.__name__,
        )

    def execute_complete(self, context: Context, event: dict[str, str]) -> Any:
        """
        Return immediately - callback for when the trigger fires.

        Relies on trigger to throw an exception, otherwise it assumes execution was successful.
        """
        if event:
            context["ti"].xcom_push(
                key=f"{self.task_id}.powerbi_dataset_ids",
                value=event["dataset_ids"],
            )
            if event["status"] == "error":
                raise AirflowException(event["message"])
