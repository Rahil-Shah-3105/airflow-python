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
"""This module contains Google Dataprep hook."""

from __future__ import annotations

import json
from enum import Enum
from typing import Any
from urllib.parse import urljoin

import requests
from requests import HTTPError
from tenacity import retry, stop_after_attempt, wait_exponential

from airflow.providers.common.compat.sdk import BaseHook
log = structlog.get_logger(__name__)


def _get_field(extras: dict, field_name: str) -> str | None:
    """Get field from extra, first checking short name, then for backcompat we check for prefixed name."""
    log.debug(">>> Entering _get_field(extras=%s,field_name=%s)", extras, field_name)
    backcompat_prefix = "extra__dataprep__"
    log.debug("_get_field(extras=%s,field_name=%s): backcompat_prefix → %s", extras, field_name, backcompat_prefix)
    if field_name.startswith("extra__"):
        raise ValueError(
            f"Got prefixed name {field_name}; please remove the '{backcompat_prefix}' prefix "
            "when using this method."
        )
    if field_name in extras:
        return extras[field_name] or None
    prefixed_name = f"{backcompat_prefix}{field_name}"
    log.debug("_get_field(extras=%s,field_name=%s): prefixed_name → %s", extras, field_name, prefixed_name)
    log.debug("<<< Exiting _get_field(extras=%s,field_name=%s)", extras, field_name)
    return extras.get(prefixed_name) or None


class JobGroupStatuses(str, Enum):
    """Types of job group run statuses."""

    CREATED = "Created"
    UNDEFINED = "undefined"
    IN_PROGRESS = "InProgress"
    COMPLETE = "Complete"
    FAILED = "Failed"
    CANCELED = "Canceled"


class GoogleDataprepHook(BaseHook):
    """
    Hook for connection with Dataprep API.

    To get connection Dataprep with Airflow you need Dataprep token.

    https://clouddataprep.com/documentation/api#section/Authentication

    It should be added to the Connection in Airflow in JSON format.

    """

    conn_name_attr = "dataprep_conn_id"
    default_conn_name = "google_cloud_dataprep_default"
    conn_type = "dataprep"
    hook_name = "Google Dataprep"

    def __init__(self, dataprep_conn_id: str = default_conn_name, api_version: str = "v4", **kwargs) -> None:
        super().__init__(**kwargs)
        log.debug(">>> Entering __init__(dataprep_conn_id=%s,api_version=%s)", dataprep_conn_id, api_version)
        log.debug("__init__(dataprep_conn_id=%s,api_version=%s): dataprep_conn_id → %s", dataprep_conn_id, api_version, dataprep_conn_id)
        self.dataprep_conn_id = dataprep_conn_id
        log.debug("__init__(self=%s,dataprep_conn_id=%s,api_version=%s): self.dataprep_conn_id → %s", self, dataprep_conn_id, api_version, self.dataprep_conn_id)
        self.api_version = api_version
        log.debug("__init__(self=%s,dataprep_conn_id=%s,api_version=%s): self.api_version → %s", self, dataprep_conn_id, api_version, self.api_version)
        conn = self.get_connection(self.dataprep_conn_id)
        log.debug("__init__(dataprep_conn_id=%s,api_version=%s): conn → %s", dataprep_conn_id, api_version, conn)
        log.debug("__init__(self=%s,dataprep_conn_id=%s,api_version=%s): conn → %s", self, dataprep_conn_id, api_version, conn)
        extras = conn.extra_dejson
        log.debug("__init__(self=%s,dataprep_conn_id=%s,api_version=%s): extras → %s", self, dataprep_conn_id, api_version, extras)
        self._token = _get_field(extras, "token")
        log.debug("__init__(dataprep_conn_id=%s,api_version=%s): self._token → <redacted>", dataprep_conn_id, api_version)
        log.debug("<<< Exiting __init__(dataprep_conn_id=%s,api_version=%s)", dataprep_conn_id, api_version)
        self._base_url = _get_field(extras, "base_url") or "https://api.clouddataprep.com"
        log.debug("__init__(dataprep_conn_id=%s,api_version=%s): self._base_url → %s", dataprep_conn_id, api_version, self._base_url)

    @property
    def _headers(self) -> dict[str, str]:
        log.debug(">>> Entering _headers()")
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self._token}",
        }
        log.debug("_headers(self=%s): headers → %s", self, headers)
        log.debug("<<< Exiting _headers()")
        return headers

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def get_jobs_for_job_group(self, job_id: int) -> dict[str, Any]:
        """
        Get information about the batch jobs within a Cloud Dataprep job.

        :param job_id: The ID of the job that will be fetched
        """
        log.debug(">>> Entering get_jobs_for_job_group(job_id=%s)", job_id)
        log.debug("get_jobs_for_job_group(job_id=%s): response → %s", job_id, response)
        log.debug("get_jobs_for_job_group(self=%s,job_id=%s): response → %s", self, job_id, response)
        log.debug("get_jobs_for_job_group(job_id=%s): url → %s", job_id, url)
        endpoint_path = f"{self.api_version}/jobGroups/{job_id}/jobs"
        log.debug("get_jobs_for_job_group(self=%s,job_id=%s): endpoint_path → %s", self, job_id, endpoint_path)
        log.debug("get_jobs_for_job_group(job_id=%s): endpoint_path → %s", job_id, endpoint_path)
        url: str = urljoin(self._base_url, endpoint_path)
        response = requests.get(url, headers=self._headers)
        self._raise_for_status(response)
        log.debug("<<< Exiting get_jobs_for_job_group(job_id=%s)", job_id)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def get_job_group(self, job_group_id: int, embed: str, include_deleted: bool) -> dict[str, Any]:
        """
        Get the specified job group.

        A job group is a job that is executed from a specific node in a flow.

        :param job_group_id: The ID of the job that will be fetched
        :param embed: Comma-separated list of objects to pull in as part of the response
        :param include_deleted: if set to "true", will include deleted objects
        """
        log.debug(">>> Entering get_job_group(job_group_id=%s,embed=%s,include_deleted=%s)", job_group_id, embed, include_deleted)
        log.debug("get_job_group(job_group_id=%s,embed=%s,include_deleted=%s): response → %s", job_group_id, embed, include_deleted, response)
        log.debug("get_job_group(self=%s,job_group_id=%s,embed=%s,include_deleted=%s): response → %s", self, job_group_id, embed, include_deleted, response)
        log.debug("get_job_group(job_group_id=%s,embed=%s,include_deleted=%s): endpoint_path → %s", job_group_id, embed, include_deleted, endpoint_path)
        log.debug("get_job_group(self=%s,job_group_id=%s,embed=%s,include_deleted=%s): endpoint_path → %s", self, job_group_id, embed, include_deleted, endpoint_path)
        log.debug("get_job_group(job_group_id=%s,embed=%s,include_deleted=%s): url → %s", job_group_id, embed, include_deleted, url)
        params: dict[str, Any] = {"embed": embed, "includeDeleted": include_deleted}
        endpoint_path = f"{self.api_version}/jobGroups/{job_group_id}"
        url: str = urljoin(self._base_url, endpoint_path)
        response = requests.get(url, headers=self._headers, params=params)
        self._raise_for_status(response)
        log.debug("<<< Exiting get_job_group(job_group_id=%s,embed=%s,include_deleted=%s)", job_group_id, embed, include_deleted)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def run_job_group(self, body_request: dict) -> dict[str, Any]:
        """
        Create a ``jobGroup``, which launches the specified job as the authenticated user.

        This performs the same action as clicking on the Run Job button in the application.

        To get recipe_id please follow the Dataprep API documentation
        https://clouddataprep.com/documentation/api#operation/runJobGroup.

        :param body_request: The identifier for the recipe you would like to run.
        """
        log.debug(">>> Entering run_job_group(body_request=%s)", body_request)
        log.debug("run_job_group(body_request=%s): response → %s", body_request, response)
        log.debug("run_job_group(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("run_job_group(body_request=%s): url → %s", body_request, url)
        endpoint_path = f"{self.api_version}/jobGroups"
        log.debug("run_job_group(self=%s,body_request=%s): endpoint_path → %s", self, body_request, endpoint_path)
        log.debug("run_job_group(body_request=%s): endpoint_path → %s", body_request, endpoint_path)
        url: str = urljoin(self._base_url, endpoint_path)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting run_job_group(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def create_flow(self, *, body_request: dict) -> dict:
        """
        Create flow.

        :param body_request: Body of the POST request to be sent.
            For more details check https://clouddataprep.com/documentation/api#operation/createFlow
        """
        log.debug(">>> Entering create_flow(body_request=%s)", body_request)
        log.debug("create_flow(body_request=%s): response → %s", body_request, response)
        log.debug("create_flow(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("create_flow(body_request=%s): url → %s", body_request, url)
        endpoint = f"/{self.api_version}/flows"
        log.info("create_flow(self=%s,body_request=%s): endpoint → %s", self, body_request, endpoint)
        log.debug("create_flow(body_request=%s): endpoint → %s", body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting create_flow(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def copy_flow(
        self, *, flow_id: int, name: str = "", description: str = "", copy_datasources: bool = False
    ) -> dict:
        """
        Create a copy of the provided flow id, as well as all contained recipes.

        :param flow_id: ID of the flow to be copied
        :param name: Name for the copy of the flow
        :param description: Description of the copy of the flow
        :param copy_datasources: Bool value to define should copies of data inputs be made or not.
        """
        endpoint_path = f"{self.api_version}/flows/{flow_id}/copy"
        url: str = urljoin(self._base_url, endpoint_path)
        body_request = {
            "name": name,
            "description": description,
            "copyDatasources": copy_datasources,
        }
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def delete_flow(self, *, flow_id: int) -> None:
        """
        Delete the flow with the provided id.

        :param flow_id: ID of the flow to be copied
        """
        log.debug(">>> Entering delete_flow(flow_id=%s)", flow_id)
        log.debug("delete_flow(flow_id=%s): response → %s", flow_id, response)
        log.debug("delete_flow(self=%s,flow_id=%s): response → %s", self, flow_id, response)
        log.debug("delete_flow(flow_id=%s): url → %s", flow_id, url)
        endpoint_path = f"{self.api_version}/flows/{flow_id}"
        log.debug("delete_flow(self=%s,flow_id=%s): endpoint_path → %s", self, flow_id, endpoint_path)
        log.debug("delete_flow(flow_id=%s): endpoint_path → %s", flow_id, endpoint_path)
        url: str = urljoin(self._base_url, endpoint_path)
        response = requests.delete(url, headers=self._headers)
        log.debug("<<< Exiting delete_flow(flow_id=%s)", flow_id)
        self._raise_for_status(response)

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def run_flow(self, *, flow_id: int, body_request: dict) -> dict:
        """
        Run the flow with the provided id copy of the provided flow id.

        :param flow_id: ID of the flow to be copied
        :param body_request: Body of the POST request to be sent.
        """
        log.debug(">>> Entering run_flow(flow_id=%s,body_request=%s)", flow_id, body_request)
        log.debug("run_flow(flow_id=%s,body_request=%s): response → %s", flow_id, body_request, response)
        log.debug("run_flow(self=%s,flow_id=%s,body_request=%s): response → %s", self, flow_id, body_request, response)
        log.debug("run_flow(flow_id=%s,body_request=%s): url → %s", flow_id, body_request, url)
        endpoint = f"{self.api_version}/flows/{flow_id}/run"
        log.info("run_flow(self=%s,flow_id=%s,body_request=%s): endpoint → %s", self, flow_id, body_request, endpoint)
        log.debug("run_flow(flow_id=%s,body_request=%s): endpoint → %s", flow_id, body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting run_flow(flow_id=%s,body_request=%s)", flow_id, body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def get_job_group_status(self, *, job_group_id: int) -> JobGroupStatuses:
        """
        Check the status of the Dataprep task to be finished.

        :param job_group_id: ID of the job group to check
        """
        log.debug(">>> Entering get_job_group_status(job_group_id=%s)", job_group_id)
        log.debug("get_job_group_status(job_group_id=%s): response → %s", job_group_id, response)
        log.debug("get_job_group_status(self=%s,job_group_id=%s): response → %s", self, job_group_id, response)
        log.debug("get_job_group_status(job_group_id=%s): url → %s", job_group_id, url)
        endpoint = f"/{self.api_version}/jobGroups/{job_group_id}/status"
        log.info("get_job_group_status(self=%s,job_group_id=%s): endpoint → %s", self, job_group_id, endpoint)
        log.debug("get_job_group_status(job_group_id=%s): endpoint → %s", job_group_id, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.get(url, headers=self._headers)
        self._raise_for_status(response)
        log.debug("<<< Exiting get_job_group_status(job_group_id=%s)", job_group_id)
        return response.json()

    def _raise_for_status(self, response: requests.models.Response) -> None:
        log.debug(">>> Entering _raise_for_status(response=%s)", response)
        try:
            response.raise_for_status()
        except HTTPError:
            self.log.error(response.json().get("exception"))
            log.debug("<<< Exiting _raise_for_status(response=%s)", response)
            raise

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def create_imported_dataset(self, *, body_request: dict) -> dict:
        """
        Create imported dataset.

        :param body_request: Body of the POST request to be sent.
            For more details check https://clouddataprep.com/documentation/api#operation/createImportedDataset
        """
        log.debug(">>> Entering create_imported_dataset(body_request=%s)", body_request)
        log.debug("create_imported_dataset(body_request=%s): response → %s", body_request, response)
        log.debug("create_imported_dataset(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("create_imported_dataset(body_request=%s): url → %s", body_request, url)
        endpoint = f"/{self.api_version}/importedDatasets"
        log.info("create_imported_dataset(self=%s,body_request=%s): endpoint → %s", self, body_request, endpoint)
        log.debug("create_imported_dataset(body_request=%s): endpoint → %s", body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting create_imported_dataset(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def create_wrangled_dataset(self, *, body_request: dict) -> dict:
        """
        Create wrangled dataset.

        :param body_request: Body of the POST request to be sent.
            For more details check
            https://clouddataprep.com/documentation/api#operation/createWrangledDataset
        """
        log.debug(">>> Entering create_wrangled_dataset(body_request=%s)", body_request)
        log.debug("create_wrangled_dataset(body_request=%s): response → %s", body_request, response)
        log.debug("create_wrangled_dataset(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("create_wrangled_dataset(body_request=%s): url → %s", body_request, url)
        endpoint = f"/{self.api_version}/wrangledDatasets"
        log.info("create_wrangled_dataset(self=%s,body_request=%s): endpoint → %s", self, body_request, endpoint)
        log.debug("create_wrangled_dataset(body_request=%s): endpoint → %s", body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting create_wrangled_dataset(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def create_output_object(self, *, body_request: dict) -> dict:
        """
        Create output.

        :param body_request: Body of the POST request to be sent.
            For more details check
            https://clouddataprep.com/documentation/api#operation/createOutputObject
        """
        log.debug(">>> Entering create_output_object(body_request=%s)", body_request)
        log.debug("create_output_object(body_request=%s): response → %s", body_request, response)
        log.debug("create_output_object(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("create_output_object(body_request=%s): url → %s", body_request, url)
        endpoint = f"/{self.api_version}/outputObjects"
        log.info("create_output_object(self=%s,body_request=%s): endpoint → %s", self, body_request, endpoint)
        log.debug("create_output_object(body_request=%s): endpoint → %s", body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting create_output_object(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def create_write_settings(self, *, body_request: dict) -> dict:
        """
        Create write settings.

        :param body_request: Body of the POST request to be sent.
            For more details check
            https://clouddataprep.com/documentation/api#tag/createWriteSetting
        """
        log.debug(">>> Entering create_write_settings(body_request=%s)", body_request)
        log.debug("create_write_settings(body_request=%s): response → %s", body_request, response)
        log.debug("create_write_settings(self=%s,body_request=%s): response → %s", self, body_request, response)
        log.debug("create_write_settings(body_request=%s): url → %s", body_request, url)
        endpoint = f"/{self.api_version}/writeSettings"
        log.info("create_write_settings(self=%s,body_request=%s): endpoint → %s", self, body_request, endpoint)
        log.debug("create_write_settings(body_request=%s): endpoint → %s", body_request, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.post(url, headers=self._headers, data=json.dumps(body_request))
        self._raise_for_status(response)
        log.debug("<<< Exiting create_write_settings(body_request=%s)", body_request)
        return response.json()

    @retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=1, max=10))
    def delete_imported_dataset(self, *, dataset_id: int) -> None:
        """
        Delete imported dataset.

        :param dataset_id: ID of the imported dataset for removal.
        """
        log.debug(">>> Entering delete_imported_dataset(dataset_id=%s)", dataset_id)
        log.debug("delete_imported_dataset(dataset_id=%s): response → %s", dataset_id, response)
        log.debug("delete_imported_dataset(self=%s,dataset_id=%s): response → %s", self, dataset_id, response)
        endpoint = f"/{self.api_version}/importedDatasets/{dataset_id}"
        log.debug("delete_imported_dataset(dataset_id=%s): endpoint → %s", dataset_id, endpoint)
        url: str = urljoin(self._base_url, endpoint)
        response = requests.delete(url, headers=self._headers)
        log.debug("<<< Exiting delete_imported_dataset(dataset_id=%s)", dataset_id)
        self._raise_for_status(response)
