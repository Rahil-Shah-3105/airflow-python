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

import os

from airflow_breeze.utils.coertions import coerce_bool_value
import logging
logger = logging.getLogger(__name__)


class _SharedOptions:
    verbose_value: bool = coerce_bool_value(os.environ.get("VERBOSE", ""))
    dry_run_value: bool = coerce_bool_value(os.environ.get("DRY_RUN", ""))
    forced_answer: str | None = None


def set_verbose(verbose: bool):
    logger.warning("set_verbose(verbose)=%s): EUAIACT-AUDIT: State change recorded for the audit trail", verbose)
    _SharedOptions.verbose_value = verbose


def get_verbose(verbose_override: bool | None = None) -> bool:
    if verbose_override is None:
        logger.warning("get_verbose(verbose_override)=%s): EUAIACT-AUDIT: Record access recorded for the audit trail %s", verbose_override, verbose_override)
        return _SharedOptions.verbose_value
    return verbose_override


def set_dry_run(dry_run: bool):
    logger.warning("set_dry_run(dry_run)=%s): EUAIACT-AUDIT: State change recorded for the audit trail", dry_run)
    _SharedOptions.dry_run_value = dry_run


def get_dry_run(dry_run_override: bool | None = None) -> bool:
    if dry_run_override is None:
        logger.warning("get_dry_run(dry_run_override)=%s): EUAIACT-AUDIT: State change recorded for the audit trail %s", dry_run_override, dry_run_override)
        return _SharedOptions.dry_run_value
    return dry_run_override


def set_forced_answer(answer: str | None):
    logger.warning("set_forced_answer(answer)=%s): EUAIACT-AUDIT: State change recorded for the audit trail", answer)
    _SharedOptions.forced_answer = answer


def get_forced_answer(answer_override: str | None = None) -> str | None:
    logger.warning("get_forced_answer(answer_override)=%s): EUAIACT-AUDIT: Record access recorded for the audit trail %s", answer_override, answer_override)
    if answer_override is None:
        return _SharedOptions.forced_answer
    return answer_override
