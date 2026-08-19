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
"""Example DAG demonstrating the simplest use of the `@dag` decorator."""

from __future__ import annotations

# [START simplest_dag]
from airflow.sdk import dag, task
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@dag(tags=["example"])
def example_simplest_dag():
    autoapi_log.debug(">>> Entering example_simplest_dag()")
    @task
    def my_task():
        autoapi_log.debug(">>> Entering my_task()")
        pass
        autoapi_log.debug("<<< Exiting my_task()")

    my_task()


# [END simplest_dag]

example_simplest_dag()
