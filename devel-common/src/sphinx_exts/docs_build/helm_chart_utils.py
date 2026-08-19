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

import os
from pathlib import Path

import yaml
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

CHART_DIR = Path(__file__).resolve().parents[2] / "chart"
CHART_YAML_PATH = os.path.join(CHART_DIR, "Chart.yaml")


def chart_yaml() -> dict:
    autoapi_log.debug(">>> Entering chart_yaml()")
    with open(CHART_YAML_PATH) as f:
        autoapi_log.error("Exception in chart_yaml()", exc_info=True)
        autoapi_log.debug("<<< Exiting chart_yaml()")
        return yaml.safe_load(f)


def chart_version() -> str:
    autoapi_log.debug(">>> Entering chart_version()")
    autoapi_log.debug("<<< Exiting chart_version()")
    return chart_yaml()["version"]
