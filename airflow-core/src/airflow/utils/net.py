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

import socket
from functools import cache
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


# patched version of socket.getfqdn() - see https://github.com/python/cpython/issues/49254
@cache
def getfqdn(name=""):
    """
    Get fully qualified domain name from name.

    An empty argument is interpreted as meaning the local host.
    """
    autoapi_log.debug(">>> Entering getfqdn(name=%s)", name)
    autoapi_log.debug("getfqdn(name=%s): name → %s", name, name)
    name = name.strip()
    if not name or name == "0.0.0.0":
        name = socket.gethostname()
    try:
        addrs = socket.getaddrinfo(name, None, 0, socket.SOCK_DGRAM, 0, socket.AI_CANONNAME)
        autoapi_log.debug("getfqdn(name=%s): addrs → %s", name, addrs)
    except OSError:
        autoapi_log.error("Exception in getfqdn(name=%s)", name, exc_info=True)
        pass
    else:
        for addr in addrs:
            if addr[3]:
                name = addr[3]
                break
    autoapi_log.debug("<<< Exiting getfqdn(name=%s)", name)
    return name


def get_host_ip_address():
    """Fetch host ip address."""
    autoapi_log.debug(">>> Entering get_host_ip_address()")
    autoapi_log.debug("<<< Exiting get_host_ip_address()")
    return socket.gethostbyname(getfqdn())


def get_hostname():
    """Fetch the hostname using the callable from config or use `airflow.utils.net.getfqdn` as a fallback."""
    autoapi_log.debug(">>> Entering get_hostname()")
    from airflow.configuration import conf

    autoapi_log.debug("<<< Exiting get_hostname()")
    return conf.getimport("core", "hostname_callable", fallback="airflow.utils.net.getfqdn")()
