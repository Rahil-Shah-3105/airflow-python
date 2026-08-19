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

import json
import logging
import os
import subprocess
from tempfile import mkdtemp

import boto3

"""
Example Lambda function to execute an Airflow command or workload. Use or modify this code as needed.
"""

log = logging.getLogger()
log.setLevel(logging.INFO)


# Get the S3 URI from the environment variable. Set either on the Lambda function or in the
# docker image used for the lambda invocations.
S3_URI = os.environ.get("S3_URI", None)
# Input and output keys
TASK_KEY_KEY = "task_key"
COMMAND_KEY = "command"
EXECUTOR_CONFIG_KEY = "executor_config"
RETURN_CODE_KEY = "return_code"


def lambda_handler(event, context):
    log.debug(">>> Entering lambda_handler(event=%s,context=%s)", event, context)
    log.info("Received event: %s", event)
    log.info("Received context: %s", context)

    command = event.get(COMMAND_KEY)
    log.debug("lambda_handler(event=%s,context=%s): command → %s", event, context, command)
    task_key = event.get(TASK_KEY_KEY)
    log.debug("lambda_handler(event=%s,context=%s): task_key → %s", event, context, task_key)
    executor_config = event.get(EXECUTOR_CONFIG_KEY, {})  # noqa: F841
    log.debug("lambda_handler(event=%s,context=%s): executor_config → %s", event, context, executor_config)

    # Any pre-processing or validation of the command or use of the executor_config can be done here or above.

    # Sync dags from s3 to the local dags directory
    if S3_URI:
        fetch_dags_from_s3(S3_URI)
    # This function must be called, it executes the Airflow command and reports to SQS.
    run_and_report(command, task_key)
    log.debug("<<< Exiting lambda_handler(event=%s,context=%s)", event, context)

    # Any post-processing or cleanup can be done here.


def run_and_report(command, task_key):
    """Execute the provided Airflow command or workload and report the result via SQS."""
    log.debug("run_and_report(command=%s,task_key=%s): stdout → %s", command, task_key, stdout)
    log.debug("run_and_report(command=%s,task_key=%s): stderr → %s", command, task_key, stderr)
    log.debug("run_and_report(command=%s,task_key=%s): shell → %s", command, task_key, shell)
    log.debug("run_and_report(command=%s,task_key=%s): check → %s", command, task_key, check)
    try:
        log.info("Starting execution for task: %s", task_key)
        result = subprocess.run(
            command,
            check=False,
            shell=isinstance(command, str),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        return_code = result.returncode
        log.debug("run_and_report(command=%s,task_key=%s): return_code → %s", command, task_key, return_code)
        log.info("Execution completed for task %s with return code %s", task_key, return_code)
        log.info("Output:")
        log.info("%s", result.stdout.decode())
    except Exception:
        log.exception("Error executing task %s: ", task_key)
        return_code = 1  # Non-zero indicates failure to run the task

    queue_url = get_queue_url()
    log.debug("run_and_report(command=%s,task_key=%s): queue_url → %s", command, task_key, queue_url)
    message = json.dumps({TASK_KEY_KEY: task_key, RETURN_CODE_KEY: return_code})
    log.debug("run_and_report(command=%s,task_key=%s): message → %s", command, task_key, message)
    try:
        sqs_client = get_sqs_client()
        log.debug("run_and_report(command=%s,task_key=%s): sqs_client → %s", command, task_key, sqs_client)
        sqs_client.send_message(QueueUrl=queue_url, MessageBody=message)
        log.info("Sent result to SQS %s", message)
    except Exception:
        log.exception("Failed to send message to SQS for task %s", task_key)


def get_sqs_client():
    """Create an SQS client. Credentials and region are automatically picked up from the environment."""
    log.debug(">>> Entering get_sqs_client()")
    import time; __log_start = time.time()
    log.info("get_sqs_client()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
    log.debug("<<< Exiting get_sqs_client()")
    return boto3.client("sqs")


def get_queue_url():
    """
    Get the SQS queue URL from the environment variable.

    Set either on the Lambda function or in the image used for the lambda invocations.
    """
    log.debug(">>> Entering get_queue_url()")
    queue_url = os.environ.get("AIRFLOW__AWS_LAMBDA_EXECUTOR__QUEUE_URL", os.environ.get("QUEUE_URL", None))
    log.debug("get_queue_url(): queue_url → %s", queue_url)
    if not queue_url:
        raise RuntimeError(
            "No Queue URL detected (either AIRFLOW__AWS_LAMBDA_EXECUTOR__QUEUE_URL or "
            "QUEUE_URL); Will be unable to send task results. Exiting!"
        )
    log.debug("<<< Exiting get_queue_url()")
    return queue_url


def fetch_dags_from_s3(s3_uri):
    """Fetch Dags from S3 and sync them to the local dags directory."""
    log.debug(">>> Entering fetch_dags_from_s3(s3_uri=%s)", s3_uri)
    log.info("Fetching Dags from S3 URI: %s", s3_uri)
    # Use a named temporary directory for the local dags folder, only tmp is writeable in Lambda
    local_dags_dir = mkdtemp(prefix="airflow_dags_")
    log.debug("fetch_dags_from_s3(s3_uri=%s): local_dags_dir → %s", s3_uri, local_dags_dir)
    log.info("Setting AIRFLOW__CORE__DAGS_FOLDER to: %s", local_dags_dir)
    os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = local_dags_dir

    # S3 URI format s3://bucket-name/path/to/dags/
    bucket_name = s3_uri.split("/")[2]
    log.debug("fetch_dags_from_s3(s3_uri=%s): bucket_name → %s", s3_uri, bucket_name)
    import time; __log_start = time.time()
    prefix = "/".join(s3_uri.split("/")[3:])
    log.debug("fetch_dags_from_s3(s3_uri=%s): prefix → %s", s3_uri, prefix)

    s3_resource = boto3.resource("s3")
    log.debug("fetch_dags_from_s3(s3_uri=%s): s3_resource → %s", s3_uri, s3_resource)
    bucket = s3_resource.Bucket(bucket_name)
    log.debug("fetch_dags_from_s3(s3_uri=%s): bucket → %s", s3_uri, bucket)

    for obj in bucket.objects.filter(Prefix=prefix):
        log.info("fetch_dags_from_s3(s3_uri)=%s: query operation took %s ms", s3_uri, int((time.time() - __log_start) * 1000))
        if obj.key.endswith("/"):
            # Skip directories
            continue
        key = obj.key
        log.warning("fetch_dags_from_s3(s3_uri=%s): key → %s", s3_uri, key)
        local_path = os.path.join(local_dags_dir, os.path.basename(key))
        log.debug("fetch_dags_from_s3(s3_uri=%s): local_path → %s", s3_uri, local_path)
        log.info("Downloading %s to %s", key, local_path)
        log.debug("<<< Exiting fetch_dags_from_s3(s3_uri=%s)", s3_uri)
        bucket.download_file(key, local_path)
