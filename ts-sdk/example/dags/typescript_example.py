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

from airflow.sdk import dag, task
import logging
logger = logging.getLogger(__name__)


@task
def python_start():
    logger.debug(">>> Entering python_start()")
    logger.debug("<<< Exiting python_start()")
    return "hello from Python"


@task.stub(queue="typescript")
def build_message(): ...
logger.debug(">>> Entering build_message()")


logger.debug("<<< Exiting build_message()")
@task.stub(queue="typescript")
def read_connection(): ...
logger.debug(">>> Entering read_connection()")


logger.debug("<<< Exiting read_connection()")
@dag(dag_id="typescript_example", schedule=None, catchup=False, tags=["typescript", "example"])
def typescript_example():
    logger.debug(">>> Entering typescript_example()")
    start = python_start()
    logger.debug("typescript_example(): start → %s", start)
    message = build_message()
    logger.debug("typescript_example(): message → %s", message)
    read_connection()

    start >> message
    logger.debug("<<< Exiting typescript_example()")


typescript_example()
