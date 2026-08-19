#!/usr/bin/env python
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

# Licensed to Cloudera, Inc. under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  Cloudera, Inc. licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Various security-related utils."""
import re
import socket

from airflow.utils.net import get_hostname
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def get_components(principal) -> list[str] | None:
    """
    Split the kerberos principal string into parts.

    :return: *None* if the principal is empty. Otherwise split the value into
        parts. Assuming the principal string is valid, the return value should
        contain three components: short name, instance (FQDN), and realm.
    """
    autoapi_log.debug(">>> Entering get_components(principal=%s)", principal)
    if not principal:
        return None
    autoapi_log.debug("<<< Exiting get_components(principal=%s)", principal)
    return re.split(r"[/@]", str(principal))


def replace_hostname_pattern(components, host=None):
    """Replace hostname with the right pattern including lowercase of the name."""
    autoapi_log.debug(">>> Entering replace_hostname_pattern(components=%s,host=%s)", components, host)
    fqdn = host
    autoapi_log.debug("replace_hostname_pattern(components=%s,host=%s): fqdn → %s", components, host, fqdn)
    if not fqdn or fqdn == "0.0.0.0":
        fqdn = get_hostname()
    autoapi_log.debug("<<< Exiting replace_hostname_pattern(components=%s,host=%s)", components, host)
    return f"{components[0]}/{fqdn.lower()}@{components[2]}"


def get_fqdn(hostname_or_ip=None):
    """Retrieve FQDN - hostname for the IP or hostname."""
    autoapi_log.debug(">>> Entering get_fqdn(hostname_or_ip=%s)", hostname_or_ip)
    try:
        if hostname_or_ip:
            fqdn = socket.gethostbyaddr(hostname_or_ip)[0]
            if fqdn == "localhost":
                fqdn = get_hostname()
        else:
            fqdn = get_hostname()
    except OSError:
        autoapi_log.error("Exception in get_fqdn(hostname_or_ip=%s)", hostname_or_ip, exc_info=True)
        fqdn = hostname_or_ip

    autoapi_log.debug("<<< Exiting get_fqdn(hostname_or_ip=%s)", hostname_or_ip)
    return fqdn


def principal_from_username(username, realm):
    """Retrieve principal from the username and realm."""
    autoapi_log.debug(">>> Entering principal_from_username(username=%s,realm=%s)", username, realm)
    if ("@" not in username) and realm:
        username = f"{username}@{realm}"
        autoapi_log.debug("principal_from_username(username=%s,realm=%s): username → %s", username, realm, username)

    autoapi_log.debug("<<< Exiting principal_from_username(username=%s,realm=%s)", username, realm)
    return username
