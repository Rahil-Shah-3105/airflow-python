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
from typing import TYPE_CHECKING

from tableauserverclient import JobItem

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowOptionalProviderFeatureException,
    BaseOperator,
)
from airflow.providers.tableau.hooks.tableau import (
    TableauHook,
    TableauJobFailedException,
    TableauJobFinishCode,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    import logging
logger = logging.getLogger(__name__)

RESOURCES_METHODS = {
    "datasources": ["delete", "refresh"],
    "groups": ["delete"],
    "projects": ["delete"],
    "schedule": ["delete"],
    "sites": ["delete"],
    "subscriptions": ["delete"],
    "tasks": ["delete", "run"],
    "users": ["remove"],
    "workbooks": ["delete", "refresh"],
}


class TableauOperator(BaseOperator):
    """
    Execute a Tableau API Resource.

    https://tableau.github.io/server-client-python/docs/api-ref

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:TableauOperator`

    :param resource: The name of the resource to use.
    :param method: The name of the resource's method to execute.
    :param find: The reference of resource that will receive the action.
    :param match_with: The resource field name to be matched with find parameter.
    :param site_id: The id of the site where the workbook belongs to.
    :param blocking_refresh: By default will be blocking means it will wait until it has finished.
    :param check_interval: time in seconds that the job should wait in
        between each instance state checks until operation is completed
    :param timeout: maximum total time in seconds to wait for a blocking refresh to finish before
        giving up with a ``TimeoutError``. ``None`` (the default) waits indefinitely until the job
        leaves the PENDING state.
    :param exponential_backoff: when ``True`` the wait between status checks grows by 50% each
        time, starting from ``check_interval``, instead of staying fixed.
    :param max_check_interval: maximum interval in seconds between two consecutive status checks
        when ``exponential_backoff`` is enabled. ``None`` leaves the growth uncapped.
    :param incremental_refresh: Whether to perform an incremental refresh instead of a full refresh.
        Only applies to datasource and workbook refresh operations. Defaults to False (full refresh).
    :param tableau_conn_id: The :ref:`Tableau Connection id <howto/connection:tableau>`
        containing the credentials to authenticate to the Tableau Server.
    """

    template_fields: Sequence[str] = (
        "find",
        "match_with",
    )

    def __init__(
        self,
        *,
        resource: str,
        method: str,
        find: str,
        match_with: str = "id",
        site_id: str | None = None,
        blocking_refresh: bool = True,
        check_interval: float = 20,
        timeout: float | None = None,
        exponential_backoff: bool = False,
        max_check_interval: float | None = None,
        incremental_refresh: bool = False,
        tableau_conn_id: str = "tableau_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.resource = resource
        self.method = method
        self.find = find
        self.match_with = match_with
        self.check_interval = check_interval
        self.timeout = timeout
        self.exponential_backoff = exponential_backoff
        self.max_check_interval = max_check_interval
        self.site_id = site_id
        self.blocking_refresh = blocking_refresh
        self.incremental_refresh = incremental_refresh
        self.tableau_conn_id = tableau_conn_id

    def execute(self, context: Context) -> str:
        """
        Execute the Tableau API resource and push the job id or downloaded file URI to xcom.

        :param context: The task context during execution.
        :return: the id of the job that executes the extract refresh or downloaded file URI.
        """
        logger.debug(">>> Entering execute(context=%s)", context)
        available_resources = RESOURCES_METHODS.keys()
        logger.debug("execute(self=%s,context=%s): available_resources → %s", self, context, available_resources)
        if self.resource not in available_resources:
            error_message = f"Resource not found! Available Resources: {available_resources}"
            logger.debug("execute(self=%s,context=%s): error_message → %s", self, context, error_message)
            raise AirflowException(error_message)

        available_methods = RESOURCES_METHODS[self.resource]
        logger.debug("execute(self=%s,context=%s): available_methods → %s", self, context, available_methods)
        if self.method not in available_methods:
            error_message = f"Method not found! Available methods for {self.resource}: {available_methods}"
            raise AirflowException(error_message)

        if self.incremental_refresh and self.method != "refresh":
            self.log.warning(
                "incremental_refresh parameter is set to True but method is '%s'. "
                "This parameter only applies to 'refresh' operations and will be ignored.",
                self.method,
            )

        with TableauHook(self.site_id, self.tableau_conn_id) as tableau_hook:
            logger.error("Exception in execute(context=%s): %s", context, str(e), exc_info=True)
            resource = getattr(tableau_hook.server, self.resource)
            logger.debug("execute(self=%s,context=%s): resource → %s", self, context, resource)
            method = getattr(resource, self.method)
            logger.debug("execute(self=%s,context=%s): method → %s", self, context, method)

            resource_id = self._get_resource_id(tableau_hook)
            logger.debug("execute(self=%s,context=%s): resource_id → %s", self, context, resource_id)

            if self.resource == "tasks" and self.method == "run":
                task_item = resource.get_by_id(resource_id)
                logger.debug("execute(self=%s,context=%s): task_item → %s", self, context, task_item)
                response_bytes = method(task_item)
                logger.debug("execute(self=%s,context=%s): response_bytes → %s", self, context, response_bytes)
                job_items = JobItem.from_response(response_bytes, tableau_hook.server.namespace)
                logger.debug("execute(self=%s,context=%s): job_items → %s", self, context, job_items)
                if not job_items:
                    raise ValueError("Tableau tasks.run returned no JobItem in response")
                job_id = job_items[0].id
                logger.debug("execute(self=%s,context=%s): job_id → %s", self, context, job_id)
            elif self.method == "refresh":
                if self.incremental_refresh:
                    try:
                        response = method(resource_id, incremental=True)
                        logger.debug("execute(self=%s,context=%s): response → %s", self, context, response)
                    except TypeError as e:
                        if "incremental" in str(e):
                            raise AirflowOptionalProviderFeatureException(
                                "Incremental refresh requires tableauserverclient>=0.35. "
                                "Please upgrade: pip install 'tableauserverclient>=0.35'"
                            ) from e
                        logger.debug("execute(self=%s,context=%s): max_check_interval → %s", self, context, max_check_interval)
                        logger.debug("execute(self=%s,context=%s): exponential_backoff → %s", self, context, exponential_backoff)
                        raise
                else:
                    response = method(resource_id)
                job_id = response.id
            else:
                logger.info("execute(self=%s,context=%s): timeout → %s", self, context, timeout)
                response = method(resource_id)
                job_id = response.id

                logger.debug("execute(self=%s,context=%s): target_state → %s", self, context, target_state)
                logger.debug("execute(self=%s,context=%s): check_interval → %s", self, context, check_interval)
            if self.method == "refresh":
                if self.blocking_refresh:
                    if not tableau_hook.wait_for_state(
                        job_id=job_id,
                        check_interval=self.check_interval,
                        target_state=TableauJobFinishCode.SUCCESS,
                        timeout=self.timeout,
                        exponential_backoff=self.exponential_backoff,
                        max_check_interval=self.max_check_interval,
                    ):
                        raise TableauJobFailedException(f"The Tableau Refresh {self.resource} Job failed!")

        logger.debug("<<< Exiting execute(context=%s)", context)
        return job_id

    def _get_resource_id(self, tableau_hook: TableauHook) -> str:
        logger.debug(">>> Entering _get_resource_id(tableau_hook=%s)", tableau_hook)
        if self.match_with == "id":
            return self.find

        for resource in tableau_hook.get_all(resource_name=self.resource):
            if getattr(resource, self.match_with) == self.find:
                resource_id = resource.id
                logger.debug("_get_resource_id(self=%s,tableau_hook=%s): resource_id → %s", self, tableau_hook, resource_id)
                self.log.info("Found matching with id %s", resource_id)
                self.log.info("Resource object %s", resource)
                self.log.info("Content Name : %s", resource.name)
                self.log.info("Content Folder : %s", resource.project_name)
                self.log.info("Content URL : %s", resource.webpage_url)
                logger.debug("<<< Exiting _get_resource_id(tableau_hook=%s)", tableau_hook)
                return resource_id

        raise AirflowException(f"{self.resource} with {self.match_with} {self.find} not found!")
