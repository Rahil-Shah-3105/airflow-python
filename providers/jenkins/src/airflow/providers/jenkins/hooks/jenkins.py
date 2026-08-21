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

from typing import Any

import jenkins

from airflow.providers.common.compat.sdk import BaseHook
import logging
logger = logging.getLogger(__name__)


class JenkinsHook(BaseHook):
    """Hook to manage connection to jenkins server."""

    conn_name_attr = "conn_id"
    default_conn_name = "jenkins_default"
    conn_type = "jenkins"
    hook_name = "Jenkins"

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to Jenkins connection form."""
        logger.debug(">>> Entering get_connection_form_widgets()")
        logger.debug("get_connection_form_widgets(cls=%s): description → %s", cls, description)
        logger.debug("get_connection_form_widgets(cls=%s): label → %s", cls, label)
        from flask_babel import lazy_gettext
        from wtforms import BooleanField

        logger.debug("<<< Exiting get_connection_form_widgets()")
        return {
            "use_https": BooleanField(
                label=lazy_gettext("Use Https"),
                description="Specifies whether to use https scheme. Defaults to http",
            ),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for Jenkins connection."""
        logger.debug(">>> Entering get_ui_field_behaviour()")
        return {
            "hidden_fields": ["extra"],
            "relabeling": {},
            "placeholders": {
                "login": "Login for the Jenkins service you would like to connect to",
                "password": "Password for the Jenkins service you would like to connect too",
                "host": "Host for your Jenkins server. Should NOT contain scheme (http:// or https://)",
                "port": "Specify a port number",
            },
        }
        logger.debug("<<< Exiting get_ui_field_behaviour()")

    def __init__(self, conn_id: str = default_conn_name) -> None:
        super().__init__()
        logger.debug(">>> Entering __init__(conn_id=%s)", conn_id)
        connection = self.get_connection(conn_id)
        logger.debug("__init__(self=%s,conn_id=%s): connection → %s", self, conn_id, connection)
        self.connection = connection
        logger.debug("__init__(self=%s,conn_id=%s): self.connection → %s", self, conn_id, self.connection)
        connection_prefix = "http"
        logger.debug("__init__(self=%s,conn_id=%s): connection_prefix → %s", self, conn_id, connection_prefix)
        # connection.extra contains info about using https (true) or http (false)
        if connection.extra_dejson.get("use_https"):
            connection_prefix = "https"
        url = f"{connection_prefix}://{connection.host}:{connection.port}"
        logger.info("__init__(self=%s,conn_id=%s): url → %s", self, conn_id, url)
        if connection.schema:
            url = f"{url}/{connection.schema}"
        self.log.info("Trying to connect to %s", url)
        self.jenkins_server = jenkins.Jenkins(url, connection.login, connection.password)
        logger.debug("<<< Exiting __init__(conn_id=%s)", conn_id)

    def get_jenkins_server(self) -> jenkins.Jenkins:
        """Get jenkins server."""
        logger.debug(">>> Entering get_jenkins_server()")
        logger.debug("<<< Exiting get_jenkins_server()")
        return self.jenkins_server

    def get_latest_build_number(self, job_name) -> int:
        logger.debug(">>> Entering get_latest_build_number(job_name=%s)", job_name)
        self.log.info("Build number not specified, getting latest build info from Jenkins")
        job_info = self.jenkins_server.get_job_info(job_name)
        logger.debug("get_latest_build_number(self=%s,job_name=%s): job_info → %s", self, job_name, job_info)
        logger.debug("<<< Exiting get_latest_build_number(job_name=%s)", job_name)
        return job_info["lastBuild"]["number"]

    def get_build_result(self, job_name: str, build_number) -> str:
        logger.debug(">>> Entering get_build_result(job_name=%s,build_number=%s)", job_name, build_number)
        build_info = self.jenkins_server.get_build_info(job_name, build_number)
        logger.debug("get_build_result(job_name=%s,build_number=%s): build_info → %s", job_name, build_number, build_info)
        logger.debug("get_build_result(self=%s,job_name=%s,build_number=%s): build_info → %s", self, job_name, build_number, build_info)
        logger.debug("<<< Exiting get_build_result(job_name=%s,build_number=%s)", job_name, build_number)
        return build_info["result"]

    def get_build_building_state(self, job_name: str, build_number: int | None) -> bool:
        logger.debug(">>> Entering get_build_building_state(job_name=%s,build_number=%s)", job_name, build_number)
        if not build_number:
            build_number_to_check = self.get_latest_build_number(job_name)
            logger.debug("get_build_building_state(self=%s,job_name=%s,build_number=%s): build_number_to_check → %s", self, job_name, build_number, build_number_to_check)
        else:
            build_number_to_check = build_number

        self.log.info("Getting build info for %s build number: #%s", job_name, build_number_to_check)
        build_info = self.jenkins_server.get_build_info(job_name, build_number_to_check)
        logger.debug("get_build_building_state(self=%s,job_name=%s,build_number=%s): build_info → %s", self, job_name, build_number, build_info)
        building = build_info["building"]
        logger.debug("get_build_building_state(self=%s,job_name=%s,build_number=%s): building → %s", self, job_name, build_number, building)
        logger.debug("<<< Exiting get_build_building_state(job_name=%s,build_number=%s)", job_name, build_number)
        return building
