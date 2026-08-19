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

import ipaddress

# [START dag_decorator_usage]
from typing import TYPE_CHECKING, Any

import httpx
import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import BaseOperator, dag, task

if TYPE_CHECKING:
    from airflow.sdk import Context
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class GetRequestOperator(BaseOperator):
    """Custom operator to send GET request to provided url"""

    template_fields = ("url",)

    def __init__(self, *, url: str, **kwargs):
        super().__init__(**kwargs)
        autoapi_log.debug(">>> Entering __init__(url=%s)", url)
        autoapi_log.debug("__init__(self=%s,url=%s): self.url → %s", self, url, self.url)
        self.url = url
        autoapi_log.debug("<<< Exiting __init__(url=%s)", url)

    def execute(self, context: Context):
        autoapi_log.debug(">>> Entering execute(context=%s)", context)
        autoapi_log.debug("<<< Exiting execute(context=%s)", context)
        return httpx.get(self.url).json()


@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
)
def example_dag_decorator(url: str = "https://httpbingo.org/get"):
    """
    DAG to get IP address and echo it via BashOperator.

    :param url: URL to get IP address from. Defaults to "https://httpbingo.org/get".
    """
    autoapi_log.debug(">>> Entering example_dag_decorator(url=%s)", url)
    autoapi_log.debug("example_dag_decorator(url=%s): get_ip → %s", url, get_ip)
    get_ip = GetRequestOperator(task_id="get_ip", url=url)

    autoapi_log.error("Exception in example_dag_decorator(url=%s)", url, exc_info=True)
    @task(multiple_outputs=True)
    def prepare_command(raw_json: dict[str, Any]) -> dict[str, str]:
        autoapi_log.debug(">>> Entering prepare_command(raw_json=%s)", raw_json)
        autoapi_log.debug("prepare_command(raw_json=%s): external_ip → %s", raw_json, external_ip)
        external_ip = raw_json["origin"]
        try:
            ipaddress.ip_address(external_ip)
            autoapi_log.debug("<<< Exiting prepare_command(raw_json=%s)", raw_json)
            return {
                "command": f"echo 'Seems like today your server executing Airflow is connected from IP {external_ip}'",
            }
        except ValueError:
            autoapi_log.error("Exception in prepare_command(raw_json=%s)", raw_json, exc_info=True)
            raise ValueError(f"Invalid IP address: '{external_ip}'.")

    command_info = prepare_command(get_ip.output)

    BashOperator(task_id="echo_ip_info", bash_command=command_info["command"])


example_dag = example_dag_decorator()
# [END dag_decorator_usage]
