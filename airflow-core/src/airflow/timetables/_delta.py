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

import datetime
from typing import TYPE_CHECKING

from airflow._shared.timezones.timezone import convert_to_utc
from airflow.exceptions import AirflowTimetableInvalid

if TYPE_CHECKING:
    from dateutil.relativedelta import relativedelta
    from pendulum import DateTime
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class DeltaMixin:
    """Mixin to provide interface to work with timedelta and relativedelta."""

    def __init__(self, delta: datetime.timedelta | relativedelta) -> None:
        autoapi_log.debug(">>> Entering __init__(delta=%s)", delta)
        autoapi_log.debug("__init__(self=%s,delta=%s): self._delta → %s", self, delta, self._delta)
        self._delta = delta
        autoapi_log.debug("<<< Exiting __init__(delta=%s)", delta)

    def __eq__(self, other: object) -> bool:
        """
        Return if the offsets match.

        This is only for testing purposes and should not be relied on otherwise.
        """
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        from airflow.serialization.encoders import coerce_to_core_timetable

        if not isinstance(other := coerce_to_core_timetable(other), type(self)):
            return NotImplemented
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return self._delta == other._delta

    def __hash__(self):
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash(self._delta)

    @property
    def summary(self) -> str:
        autoapi_log.debug(">>> Entering summary()")
        autoapi_log.debug("<<< Exiting summary()")
        return str(self._delta)

    def validate(self) -> None:
        autoapi_log.debug(">>> Entering validate()")
        autoapi_log.debug("validate(self=%s): now → %s", self, now)
        autoapi_log.debug("validate(): now → %s", now)
        now = datetime.datetime.now()
        if (now + self._delta) <= now:
            raise AirflowTimetableInvalid(f"schedule interval must be positive, not {self._delta!r}")
            autoapi_log.debug("<<< Exiting validate()")

    def _get_next(self, current: DateTime) -> DateTime:
        autoapi_log.debug(">>> Entering _get_next(current=%s)", current)
        autoapi_log.debug("<<< Exiting _get_next(current=%s)", current)
        return convert_to_utc(current + self._delta)

    def _get_prev(self, current: DateTime) -> DateTime:
        autoapi_log.debug(">>> Entering _get_prev(current=%s)", current)
        autoapi_log.debug("<<< Exiting _get_prev(current=%s)", current)
        return convert_to_utc(current - self._delta)

    def _align_to_next(self, current: DateTime) -> DateTime:
        autoapi_log.debug(">>> Entering _align_to_next(current=%s)", current)
        autoapi_log.debug("<<< Exiting _align_to_next(current=%s)", current)
        return current

    def _align_to_prev(self, current: DateTime) -> DateTime:
        autoapi_log.debug(">>> Entering _align_to_prev(current=%s)", current)
        autoapi_log.debug("<<< Exiting _align_to_prev(current=%s)", current)
        return current
