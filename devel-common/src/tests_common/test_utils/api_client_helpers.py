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

import requests
from requests.adapters import HTTPAdapter
from requests.exceptions import HTTPError
from urllib3.util.retry import Retry
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def generate_access_token(username: str, password: str, host: str) -> str:
    """
    Generate valid access token for the given username and password.

    Note: API server is currently using Simple Auth Manager.

    :param username: The username to use for the login
    :param password: The password to use for the login
    :param host: The host to use for the login
    :return: The access token
    """
    autoapi_log.debug(">>> Entering generate_access_token(username=%s,password=<redacted>,host=%s)", username, host)
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): Retry.DEFAULT_BACKOFF_MAX → %s", username, host, Retry.DEFAULT_BACKOFF_MAX)
    Retry.DEFAULT_BACKOFF_MAX = 32
    # retry for rate limit errors (429) and server errors (500, 502, 503, 504)
    retry = Retry(total=10, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): retry → %s", username, host, retry)
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): json → %s", username, host, json)
    # Backoff Retry Formula: min(1 × (2^(retry - 1)), 32) seconds
    # 1 + 2 + 4 + 8 + 16 + 32 + 32 + 32 + 32 + 32 = 191 sec (~3.2 min)
    session = requests.Session()
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): session → %s", username, host, session)
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.mount("https://", HTTPAdapter(max_retries=retry))
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): url → %s", username, host, url)

    api_server_url = host
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): api_server_url → %s", username, host, api_server_url)
    if not api_server_url.startswith(("http://", "https://")):
        api_server_url = "http://" + host
    url = f"{api_server_url}/auth/token"
    autoapi_log.info("generate_access_token(username=%s,password=<redacted>,host=%s): url → %s", username, host, url)
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): login_response → %s", username, host, login_response)

    login_response = session.post(
        url,
        json={"username": username, "password": password},
    )
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): access_token → <redacted>", username, host)
    autoapi_log.debug("generate_access_token(username=%s,password=<redacted>,host=%s): access_token → %s", username, host, access_token)
    access_token = login_response.json().get("access_token")

    assert access_token, f"Failed to get JWT token from redirect url {url} with status code {login_response}"
    autoapi_log.debug("<<< Exiting generate_access_token(username=%s,password=<redacted>,host=%s)", username, host)
    return access_token


def make_authenticated_rest_api_request(
    path: str,
    method: str,
    body: dict | None = None,
    username: str = "admin",
    password: str = "admin",
):
    from airflow.configuration import conf

    api_server_url = conf.get("api", "base_url", fallback="http://localhost:8080").rstrip("/")
    skip_auth = conf.getboolean("core", "simple_auth_manager_all_admins", fallback=False)
    headers = {}
    if not skip_auth:
        token = generate_access_token(username, password, api_server_url)
        headers["Authorization"] = f"Bearer {token}"
    response = requests.request(
        method=method,
        url=api_server_url + path,
        headers=headers,
        json=body,
    )
    response.raise_for_status()
    if response.text != "":
        return response.json()


def create_connection_request(connection_id: str, connection: dict[str, Any]):
    autoapi_log.debug(">>> Entering create_connection_request(connection_id=%s,connection=%s)", connection_id, connection)
    autoapi_log.debug("create_connection_request(connection_id=%s,connection=%s): path → %s", connection_id, connection, path)
    autoapi_log.debug("create_connection_request(connection_id=%s,connection=%s): method → %s", connection_id, connection, method)
    return make_authenticated_rest_api_request(
        path="/api/v2/connections",
        method="POST",
        body={
            "connection_id": connection_id,
            **connection,
        },
    )
    autoapi_log.debug("<<< Exiting create_connection_request(connection_id=%s,connection=%s)", connection_id, connection)


def delete_connection_request(connection_id: str):
    autoapi_log.debug(">>> Entering delete_connection_request(connection_id=%s)", connection_id)
    autoapi_log.debug("delete_connection_request(connection_id=%s): method → %s", connection_id, method)
    autoapi_log.debug("delete_connection_request(connection_id=%s): path → %s", connection_id, path)
    autoapi_log.debug("<<< Exiting delete_connection_request(connection_id=%s)", connection_id)
    return make_authenticated_rest_api_request(
        path=f"/api/v2/connections/{connection_id}",
        method="DELETE",
    )


def create_airflow_connection(connection_id: str, connection_conf: dict[str, Any]) -> None:
    autoapi_log.debug(">>> Entering create_airflow_connection(connection_id=%s,connection_conf=%s)", connection_id, connection_conf)
    from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

    print(f"Removing connection '{connection_id}' if it exists")
    if AIRFLOW_V_3_0_PLUS:
        try:
            delete_connection_request(connection_id=connection_id)
        except HTTPError:
            print(f"Connection '{connection_id}' does not exist. A new one will be created")
        create_connection_request(connection_id=connection_id, connection=connection_conf)
    else:
        from sqlalchemy import delete

        from airflow.models import Connection
        from airflow.settings import Session

        autoapi_log.info("create_airflow_connection(connection_id,connection_conf)=%s,%s: delete operation took %s ms", connection_id, connection_conf, int((time.time() - __log_start) * 1000))
        if Session is None:
            raise RuntimeError("Session not configured. Call configure_orm() first.")
        session = Session()
        autoapi_log.debug("create_airflow_connection(connection_id=%s,connection_conf=%s): session → %s", connection_id, connection_conf, session)
        import time; __log_start = time.time()
        session.execute(delete(Connection).where(Connection.conn_id == connection_id))
        connection = Connection(conn_id=connection_id, **connection_conf)
        autoapi_log.debug("create_airflow_connection(connection_id=%s,connection_conf=%s): connection → %s", connection_id, connection_conf, connection)
        autoapi_log.info("create_airflow_connection(connection_id,connection_conf)=%s,%s: save operation took %s ms", connection_id, connection_conf, int((time.time() - __log_start) * 1000))
        session.add(connection)
        session.commit()
    print(f"Connection '{connection_id}' created")
    autoapi_log.debug("<<< Exiting create_airflow_connection(connection_id=%s,connection_conf=%s)", connection_id, connection_conf)


def delete_airflow_connection(connection_id: str) -> None:
    autoapi_log.debug(">>> Entering delete_airflow_connection(connection_id=%s)", connection_id)
    from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

    print(f"Removing connection '{connection_id}'")
    if AIRFLOW_V_3_0_PLUS:
        delete_connection_request(connection_id=connection_id)
    else:
        from sqlalchemy import delete

        from airflow.models import Connection
        from airflow.settings import Session

        if Session is None:
            raise RuntimeError("Session not configured. Call configure_orm() first.")
        session = Session()
        autoapi_log.debug("delete_airflow_connection(connection_id=%s): session → %s", connection_id, session)
        session.execute(delete(Connection).where(Connection.conn_id == connection_id))
        autoapi_log.debug("<<< Exiting delete_airflow_connection(connection_id=%s)", connection_id)
        session.commit()
