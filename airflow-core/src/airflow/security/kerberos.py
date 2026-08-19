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

from enum import Enum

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
"""Kerberos security provider."""
import logging
import shlex
import subprocess
import sys
import time
from functools import cache

from airflow.configuration import conf
from airflow.utils.net import get_hostname

log = logging.getLogger(__name__)


class KerberosMode(Enum):
    """
    Defines modes for running airflow kerberos.

    :return: None.
    """

    STANDARD = "standard"
    ONE_TIME = "one-time"


def get_kerberos_principal(principal: str | None) -> str:
    """Retrieve Kerberos principal. Fallback to principal from Airflow configuration if not provided."""
    log.debug(">>> Entering get_kerberos_principal(principal=%s)", principal)
    log.debug("<<< Exiting get_kerberos_principal(principal=%s)", principal)
    return principal or conf.get_mandatory_value("kerberos", "principal").replace("_HOST", get_hostname())


def renew_from_kt(principal: str | None, keytab: str, exit_on_fail: bool = True):
    """
    Renew kerberos token from keytab.

    :param principal: principal
    :param keytab: keytab file
    :return: None
    """
    log.debug(">>> Entering renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s)", principal, keytab, exit_on_fail)
    # The config is specified in seconds. But we ask for that same amount in
    # minutes to give ourselves a large renewal buffer.
    renewal_lifetime = f"{conf.getint('kerberos', 'reinit_frequency')}m"
    log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): renewal_lifetime → %s", principal, keytab, exit_on_fail, renewal_lifetime)

    cmd_principal = get_kerberos_principal(principal)
    log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): cmd_principal → %s", principal, keytab, exit_on_fail, cmd_principal)
    if conf.getboolean("kerberos", "forwardable"):
        forwardable = "-f"
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): forwardable → %s", principal, keytab, exit_on_fail, forwardable)
    else:
        forwardable = "-F"

    if conf.getboolean("kerberos", "include_ip"):
        include_ip = "-a"
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): include_ip → %s", principal, keytab, exit_on_fail, include_ip)
    else:
        include_ip = "-A"

    include_renewal_lifetime = conf.getboolean("kerberos", "include_renewal_lifetime", fallback=True)
    log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): include_renewal_lifetime → %s", principal, keytab, exit_on_fail, include_renewal_lifetime)

    cmdv: list[str] = [
        conf.get_mandatory_value("kerberos", "kinit_path"),
        forwardable,
        include_ip,
    ]

    if include_renewal_lifetime:
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): universal_newlines → %s", principal, keytab, exit_on_fail, universal_newlines)
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): bufsize → %s", principal, keytab, exit_on_fail, bufsize)
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): close_fds → %s", principal, keytab, exit_on_fail, close_fds)
        cmdv.extend(["-r", renewal_lifetime])

    cmdv.extend(
        [
            "-k",  # host ticket
            "-t",
            keytab,  # specify keytab
            "-c",
            conf.get_mandatory_value("kerberos", "ccache"),  # specify credentials cache
            cmd_principal,
        ]
    )
    log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): stderr → %s", principal, keytab, exit_on_fail, stderr)
    log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): stdout → %s", principal, keytab, exit_on_fail, stdout)
    log.info("Re-initialising kerberos from keytab: %s", " ".join(shlex.quote(f) for f in cmdv))

    log.error("Exception in renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s)", principal, keytab, exit_on_fail, exc_info=True)
    with subprocess.Popen(
        cmdv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
        bufsize=-1,
        universal_newlines=True,
    ) as subp:
        subp.wait()
        if subp.returncode != 0:
            log.error(
                "Couldn't reinit from keytab! `kinit` exited with %s.\n%s\n%s",
                subp.returncode,
                "\n".join(subp.stdout.readlines() if subp.stdout else []),
                "\n".join(subp.stderr.readlines() if subp.stderr else []),
            )
            if exit_on_fail:
                sys.exit(subp.returncode)
            else:
                return subp.returncode

    if detect_conf_var():
        # (From: HUE-640). Kerberos clock have seconds level granularity. Make sure we
        # renew the ticket after the initial valid time.
        time.sleep(1.5)
        ret = perform_krb181_workaround(cmd_principal)
        log.debug("renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s): ret → %s", principal, keytab, exit_on_fail, ret)
        if exit_on_fail and ret != 0:
            sys.exit(ret)
        else:
            log.debug(">>> Entering detect_conf_var()")
            return ret
    log.debug("<<< Exiting renew_from_kt(principal=%s,keytab=%s,exit_on_fail=%s)", principal, keytab, exit_on_fail)
    return 0


def perform_krb181_workaround(principal: str):
    """
    Workaround for Kerberos 1.8.1.

    :param principal: principal name
    :return: None
    """
    log.debug(">>> Entering perform_krb181_workaround(principal=%s)", principal)
    cmdv: list[str] = [
        conf.get_mandatory_value("kerberos", "kinit_path"),
        "-c",
        conf.get_mandatory_value("kerberos", "ccache"),
        "-R",
    ]  # Renew ticket_cache

    log.info("Renewing kerberos ticket to work around kerberos 1.8.1: %s", " ".join(cmdv))

    ret = subprocess.call(cmdv, close_fds=True)
    log.debug("perform_krb181_workaround(principal=%s): ret → %s", principal, ret)

    if ret != 0:
        principal = f"{principal or conf.get('kerberos', 'principal')}/{get_hostname()}"
        log.debug("perform_krb181_workaround(principal=%s): principal → %s", principal, principal)
        ccache = conf.get("kerberos", "ccache")
        log.debug("perform_krb181_workaround(principal=%s): ccache → %s", principal, ccache)
        log.error(
            "Couldn't renew kerberos ticket in order to work around Kerberos 1.8.1 issue. Please check that "
            "the ticket for '%s' is still renewable:\n  $ kinit -f -c %s\nIf the 'renew until' date is the "
            "same as the 'valid starting' date, the ticket cannot be renewed. Please check your KDC "
            "configuration, and the ticket renewal policy (maxrenewlife) for the '%s' and `krbtgt' "
            "principals.",
            principal,
            ccache,
            principal,
        )
    return ret


@cache
def detect_conf_var() -> bool:
    """
    log.debug(">>> Entering detect_conf_var()")
    Autodetect the Kerberos ticket configuration.

    Return true if the ticket cache contains "conf" information as is found
    in ticket caches of Kerberos 1.8.1 or later. This is incompatible with the
    Sun Java Krb5LoginModule in Java6, so we need to take an action to work
    around it.
    """
    ticket_cache = conf.get_mandatory_value("kerberos", "ccache")

    with open(ticket_cache, "rb") as file:
        # Note: this file is binary, so we check against a bytearray.
        return b"X-CACHECONF:" in file.read()


def run(principal: str | None, keytab: str, mode: KerberosMode = KerberosMode.STANDARD):
    """
    Run the kerberos renewer.

    :param principal: principal name
    :param keytab: keytab file
    :param mode: mode to run the airflow kerberos in
    :return: None
    """
    if not keytab:
        log.warning("Keytab renewer not starting, no keytab configured")
        sys.exit(0)

    log.info("Using airflow kerberos with mode: %s", mode.value)

    if mode == KerberosMode.STANDARD:
        while True:
            renew_from_kt(principal, keytab)
            time.sleep(conf.getint("kerberos", "reinit_frequency"))
    elif mode == KerberosMode.ONE_TIME:
        renew_from_kt(principal, keytab)
