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

from datetime import timedelta

from airflow.sdk import dag, task
import logging
logger = logging.getLogger(__name__)


@task()
def python_task_1():
    logger.debug(">>> Entering python_task_1()")
    print("python_task_1")
    print("Push Python Task 'python_task_1' XCom:")
    logger.debug("<<< Exiting python_task_1()")
    return "value_from_python_task_1"


@task.stub(queue="java")
def extract(): ...
logger.debug(">>> Entering extract()")


logger.debug("<<< Exiting extract()")
@task.stub(queue="java")
def transform(): ...
logger.debug(">>> Entering transform()")


logger.debug("<<< Exiting transform()")
@task.stub(queue="java", retries=1, retry_delay=timedelta(seconds=5))
def load(): ...
logger.debug(">>> Entering load()")


logger.debug("<<< Exiting load()")
@task.stub(queue="java")
def concurrent(): ...
logger.debug(">>> Entering concurrent()")


logger.debug("<<< Exiting concurrent()")
@task.stub(queue="java")
def produce_number(): ...
logger.debug(">>> Entering produce_number()")


logger.debug("<<< Exiting produce_number()")
@task.stub(queue="java")
def widen_to_long(): ...
logger.debug(">>> Entering widen_to_long()")


logger.debug("<<< Exiting widen_to_long()")
@task.stub(queue="java")
def widen_to_double(): ...
logger.debug(">>> Entering widen_to_double()")


logger.debug("<<< Exiting widen_to_double()")
@task.stub(queue="java")
def produce_nothing(): ...
logger.debug(">>> Entering produce_nothing()")


logger.debug("<<< Exiting produce_nothing()")
@task.stub(queue="java")
def consume_nullable(): ...
logger.debug(">>> Entering consume_nullable()")


logger.debug("<<< Exiting consume_nullable()")
@task.stub(queue="java")
def produce_fraction(): ...
logger.debug(">>> Entering produce_fraction()")


logger.debug("<<< Exiting produce_fraction()")
@task.stub(queue="java")
def consume_float(): ...
logger.debug(">>> Entering consume_float()")


logger.debug("<<< Exiting consume_float()")
@task()
def python_task_2(transformed):
    logger.debug(">>> Entering python_task_2(transformed=%s)", transformed)
    print("python_task_2")
    print("Pull Java Task 'transform' XCom:")
    print(transformed)
    logger.debug("<<< Exiting python_task_2(transformed=%s)", transformed)


@dag(dag_id="java_interface_example")
def java_interface_example():
    logger.debug(">>> Entering java_interface_example()")
    transformed = transform()
    logger.debug("java_interface_example(): transformed → %s", transformed)
    python_task_1() >> extract() >> transformed
    python_task_2(transformed)
    logger.debug("<<< Exiting java_interface_example()")


@dag(dag_id="java_annotation_example")
def java_annotation_example():
    logger.debug(">>> Entering java_annotation_example()")
    transformed = transform()
    logger.debug("java_annotation_example(): transformed → %s", transformed)
    python_task_1() >> extract() >> transformed
    python_task_2(transformed)
    transformed >> load()
    concurrent()
    logger.debug("<<< Exiting java_annotation_example()")


@dag(dag_id="java_xcom_casting_example")
def java_xcom_casting_example():
    logger.debug(">>> Entering java_xcom_casting_example()")
    produce_number() >> widen_to_long() >> widen_to_double()
    produce_nothing() >> consume_nullable()
    produce_fraction() >> consume_float()
    logger.debug("<<< Exiting java_xcom_casting_example()")


java_interface_example()
java_annotation_example()
java_xcom_casting_example()
