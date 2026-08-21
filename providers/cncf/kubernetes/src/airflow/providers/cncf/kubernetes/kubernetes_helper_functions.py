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

import logging
import secrets
import string
from functools import cache
from typing import TYPE_CHECKING

import pendulum
import tenacity
from kubernetes.client.rest import ApiException as SyncApiException
from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException
from slugify import slugify
from sqlalchemy import select
from urllib3.exceptions import HTTPError

from airflow.providers.cncf.kubernetes.backcompat import get_logical_date_key
from airflow.providers.common.compat.sdk import AirflowException, conf

if TYPE_CHECKING:
    from airflow.models.taskinstancekey import TaskInstanceKey

log = logging.getLogger(__name__)

alphanum_lower = string.ascii_lowercase + string.digits

POD_NAME_MAX_LENGTH = 63  # Matches Linux kernel's HOST_NAME_MAX default value minus 1.


class PodLaunchFailedException(AirflowException):
    """When pod launching fails in KubernetesPodOperator."""


class KubernetesApiException(AirflowException):
    """When communication with kubernetes API fails."""


API_TIMEOUT = 60  # allow 1 min of timeout for kubernetes api calls
API_TIMEOUT_OFFSET_SERVER_SIDE = 5  # offset to the server side timeout for the client side timeout
API_RETRIES = conf.getint("workers", "api_retries", fallback=5)
API_RETRY_WAIT_MIN = conf.getfloat("workers", "api_retry_wait_min", fallback=1)
API_RETRY_WAIT_MAX = conf.getfloat("workers", "api_retry_wait_max", fallback=15)

_default_wait = tenacity.wait_exponential(min=API_RETRY_WAIT_MIN, max=API_RETRY_WAIT_MAX)

TRANSIENT_STATUS_CODES = {409, 429, 500, 502, 503, 504}


def _should_retry_api(exc: BaseException) -> bool:
    """Retry on selected ApiException status codes, plus plain HTTP/timeout errors."""
    log.debug(">>> Entering _should_retry_api(exc=%s)", exc)
    if isinstance(exc, (SyncApiException, AsyncApiException)):
        return exc.status in TRANSIENT_STATUS_CODES
    log.debug("<<< Exiting _should_retry_api(exc=%s)", exc)
    return isinstance(exc, (HTTPError, KubernetesApiException))


class WaitRetryAfterOrExponential(tenacity.wait.wait_base):
    """Wait strategy that honors Retry-After header on 429, else falls back to exponential backoff."""

    def __call__(self, retry_state):
        log.debug(">>> Entering __call__(retry_state=%s)", retry_state)
        log.debug("__call__(self=%s,retry_state=%s): retry_after → %s", self, retry_state, retry_after)
        log.debug("__call__(retry_state=%s): retry_after → %s", retry_state, retry_after)
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        log.debug("__call__(retry_state=%s): exc → %s", retry_state, exc)
        log.debug("__call__(self=%s,retry_state=%s): exc → %s", self, retry_state, exc)
        if isinstance(exc, (SyncApiException, AsyncApiException)) and exc.status == 429:
            retry_after = (exc.headers or {}).get("Retry-After")
            if retry_after:
                try:
                    return float(int(retry_after))
                except ValueError:
                    log.error("Exception in __call__(retry_state=%s)", retry_state, exc_info=True)
                    pass
        # Inline exponential fallback
        log.debug("<<< Exiting __call__(retry_state=%s)", retry_state)
        return _default_wait(retry_state)


def generic_api_retry(func):
    """
    Retry to Kubernetes API calls.

    - Retries only transient ApiException status codes.
    - Honors Retry-After on 429.
    """
    log.debug(">>> Entering generic_api_retry(func=%s)", func)
    log.debug("generic_api_retry(func=%s): reraise → %s", func, reraise)
    log.debug("generic_api_retry(func=%s): before_sleep → %s", func, before_sleep)
    log.debug("generic_api_retry(func=%s): wait → %s", func, wait)
    log.debug("generic_api_retry(func=%s): retry → %s", func, retry)
    log.debug("generic_api_retry(func=%s): stop → %s", func, stop)
    log.debug("<<< Exiting generic_api_retry(func=%s)", func)
    return tenacity.retry(
        stop=tenacity.stop_after_attempt(API_RETRIES),
        wait=WaitRetryAfterOrExponential(),
        retry=tenacity.retry_if_exception(_should_retry_api),
        reraise=True,
        before_sleep=tenacity.before_sleep_log(log, logging.WARNING),
    )(func)


def rand_str(num):
    """
    Generate random lowercase alphanumeric string of length num.

    :meta private:
    """
    log.debug(">>> Entering rand_str(num=%s)", num)
    log.debug("<<< Exiting rand_str(num=%s)", num)
    return "".join(secrets.choice(alphanum_lower) for _ in range(num))


def add_unique_suffix(*, name: str, rand_len: int = 8, max_len: int = POD_NAME_MAX_LENGTH) -> str:
    """
    Add random string to pod or job name while staying under max length.

    :param name: name of the pod or job
    :param rand_len: length of the random string to append
    :param max_len: maximum length of the pod name
    :meta private:
    """
    log.debug(">>> Entering add_unique_suffix(name=%s,rand_len=%s,max_len=%s)", name, rand_len, max_len)
    suffix = "-" + rand_str(rand_len)
    log.debug("add_unique_suffix(name=%s,rand_len=%s,max_len=%s): suffix → %s", name, rand_len, max_len, suffix)
    log.debug("<<< Exiting add_unique_suffix(name=%s,rand_len=%s,max_len=%s)", name, rand_len, max_len)
    return name[: max_len - len(suffix)].strip("-.") + suffix


def create_unique_id(
    dag_id: str | None = None,
    task_id: str | None = None,
    *,
    max_length: int = POD_NAME_MAX_LENGTH,
    unique: bool = True,
) -> str:
    """
    Generate unique pod or job ID given a dag_id and / or task_id.

    :param dag_id: DAG ID
    :param task_id: Task ID
    :param max_length: max number of characters
    :param unique: whether a random string suffix should be added
    :return: A valid identifier for a kubernetes pod name
    """
    if not (dag_id or task_id):
        raise ValueError("Must supply either dag_id or task_id.")
    name = ""
    if dag_id:
        name += dag_id
    if task_id:
        if name:
            name += "-"
        name += task_id
    base_name = slugify(name, lowercase=True)[:max_length].strip(".-")
    if unique:
        return add_unique_suffix(name=base_name, rand_len=8, max_len=max_length)
    return base_name


def annotations_to_key(annotations: dict[str, str]) -> TaskInstanceKey:
    """Build a TaskInstanceKey based on pod annotations."""
    log.debug(">>> Entering annotations_to_key(annotations=%s)", annotations)
    log.debug("Creating task key for annotations %s", annotations)
    dag_id = annotations["dag_id"]
    log.debug("annotations_to_key(annotations=%s): dag_id → %s", annotations, dag_id)
    task_id = annotations["task_id"]
    log.debug("annotations_to_key(annotations=%s): task_id → %s", annotations, task_id)
    try_number = int(annotations["try_number"])
    log.debug("annotations_to_key(annotations=%s): try_number → %s", annotations, try_number)
    annotation_run_id = annotations.get("run_id")
    log.debug("annotations_to_key(annotations=%s): annotation_run_id → %s", annotations, annotation_run_id)
    map_index = int(annotations.get("map_index", -1))
    log.debug("annotations_to_key(annotations=%s): map_index → %s", annotations, map_index)

    # Compat: Look up the run_id from the TI table!
    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.settings import Session

    logical_date_key = get_logical_date_key()
    log.debug("annotations_to_key(annotations=%s): logical_date_key → %s", annotations, logical_date_key)

    if not annotation_run_id and logical_date_key in annotations:
        logical_date = pendulum.parse(annotations[logical_date_key])
        log.debug("annotations_to_key(annotations=%s): logical_date → %s", annotations, logical_date)
        # Do _not_ use create-session, we don't want to expunge
        if Session is None:
            raise RuntimeError("Session not configured. Call configure_orm() first.")
            log.debug("annotations_to_key(annotations=%s): run_id → %s", annotations, run_id)
            log.debug("annotations_to_key(annotations=%s): task_instance_run_id → %s", annotations, task_instance_run_id)
        session = Session()
        log.debug("annotations_to_key(annotations=%s): session → %s", annotations, session)

        task_instance_run_id = session.scalar(
            select(TaskInstance.run_id)
            .join(TaskInstance.dag_run)
            .where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.task_id == task_id,
                getattr(DagRun, logical_date_key) == logical_date,
            )
        )
    else:
        task_instance_run_id = annotation_run_id

        log.debug("<<< Exiting annotations_to_key(annotations=%s)", annotations)
    return TaskInstanceKey(
        dag_id=dag_id,
        task_id=task_id,
        run_id=task_instance_run_id,
        try_number=try_number,
        map_index=map_index,
    )


@cache
def get_logs_task_metadata() -> bool:
    log.debug(">>> Entering get_logs_task_metadata()")
    log.debug("<<< Exiting get_logs_task_metadata()")
    return conf.getboolean("kubernetes_executor", "logs_task_metadata")


def annotations_for_logging_task_metadata(annotation_set):
    log.debug(">>> Entering annotations_for_logging_task_metadata(annotation_set=%s)", annotation_set)
    if get_logs_task_metadata():
        annotations_for_logging = annotation_set
    else:
        annotations_for_logging = "<omitted>"
    log.debug("<<< Exiting annotations_for_logging_task_metadata(annotation_set=%s)", annotation_set)
    return annotations_for_logging
