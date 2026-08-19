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

import ftplib  # nosec: B402
import re
from collections.abc import Sequence
from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import BaseSensorOperator
from airflow.providers.ftp.hooks.ftp import FTPHook, FTPSHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    import logging
logger = logging.getLogger(__name__)


class FTPSensor(BaseSensorOperator):
    """
    Waits for a file or directory to be present on FTP.

    :param path: Remote file or directory path
    :param fail_on_transient_errors: Fail on all errors,
        including 4xx transient errors. Default True.
    :param ftp_conn_id: The :ref:`ftp connection id <howto/connection:ftp>`
        reference to run the sensor against.
    """

    template_fields: Sequence[str] = ("path",)

    """Errors that are transient in nature, and where action can be retried"""
    transient_errors = [421, 425, 426, 434, 450, 451, 452]

    error_code_pattern = re.compile(r"\d+")

    def __init__(
        self, *, path: str, ftp_conn_id: str = "ftp_default", fail_on_transient_errors: bool = True, **kwargs
    ) -> None:
        super().__init__(**kwargs)

        self.path = path
        self.ftp_conn_id = ftp_conn_id
        self.fail_on_transient_errors = fail_on_transient_errors

    def _create_hook(self) -> FTPHook:
        """Return connection hook."""
        logger.debug(">>> Entering _create_hook()")
        logger.debug("<<< Exiting _create_hook()")
        return FTPHook(ftp_conn_id=self.ftp_conn_id)

    def _get_error_code(self, e):
        """Extract error code from ftp exception."""
        logger.debug(">>> Entering _get_error_code(e=%s)", e)
        logger.debug("_get_error_code(e=%s): code → %s", e, code)
        logger.debug("_get_error_code(e=%s): matches → %s", e, matches)
        logger.debug("_get_error_code(self=%s,e=%s): matches → %s", self, e, matches)
        logger.debug("_get_error_code(self=%s,e=%s): code → %s", self, e, code)
        try:
            matches = self.error_code_pattern.match(str(e))
            code = int(matches.group(0))
        except ValueError:
            logger.error("Exception in _get_error_code(e=%s)", e, exc_info=True)
            return e
        else:
            logger.debug("<<< Exiting _get_error_code(e=%s)", e)
            return code

    def poke(self, context: Context) -> bool:
        logger.debug(">>> Entering poke(context=%s)", context)
        with self._create_hook() as hook:
            self.log.info("Poking for %s", self.path)
            try:
                mod_time = hook.get_mod_time(self.path)
                logger.debug("poke(self=%s,context=%s): mod_time → %s", self, context, mod_time)
                self.log.info("Found File %s last modified: %s", self.path, mod_time)

            except ftplib.error_perm as e:
                self.log.error("Ftp error encountered: %s", e)
                error_code = self._get_error_code(e)
                logger.debug("poke(self=%s,context=%s): error_code → %s", self, context, error_code)
                if (error_code != 550) and (
                    self.fail_on_transient_errors or (error_code not in self.transient_errors)
                ):
                    raise e

                return False

            logger.debug("<<< Exiting poke(context=%s)", context)
            return True


class FTPSSensor(FTPSensor):
    """Waits for a file or directory to be present on FTP over SSL."""

    def _create_hook(self) -> FTPHook:
        """Return connection hook."""
        return FTPSHook(ftp_conn_id=self.ftp_conn_id)
