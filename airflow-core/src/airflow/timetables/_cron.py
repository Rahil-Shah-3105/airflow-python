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

from cron_descriptor import CasingTypeEnum, ExpressionDescriptor, FormatException, MissingFieldException
from croniter import CroniterBadCronError, CroniterBadDateError, croniter

from airflow._shared.timezones.timezone import convert_to_utc, make_aware, make_naive, parse_timezone
from airflow.exceptions import AirflowTimetableInvalid
from airflow.utils.dates import cron_presets

if TYPE_CHECKING:
    from pendulum import DateTime
    from pendulum.tz.timezone import FixedTimezone, Timezone
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _covers_every_hour(cron: croniter) -> bool:
    """
    Check whether the given cron runs at least once an hour.

    This indicates whether we need to implement a workaround for (what I call)
    the "fold hour problem". Folding happens when a region switches time
    backwards, usually as a part of ending a DST period, causing a block of time
    to occur twice in the wall clock. This is indicated by the ``fold`` flag on
    datetime.

    As an example, Switzerland in 2023 ended DST on 3am (wall clock time, UTC+2)
    by dialing back the clock to 2am (UTC+1). So for (say) ``30 * * * *``, if
    the last run was 2:30am (UTC+2), the next needs to be 2:30am (UTC+1, folded)
    instead of 3:30am.

    While this technically happens for all cron schedules (in such a timezone),
    we only care about schedules that create at least one run every hour, and
    can provide a somewhat reasonable rationale to skip the fold hour for things
    such as ``*/2`` (every two hours). Therefore, we try to *minially* peak into
    croniter internals to work around the issue.

    The check is simple since croniter internally normalizes things to ``*``.
    More edge cases can be added later as needed.

    See also: https://github.com/kiorky/croniter/issues/56.
    """
    autoapi_log.debug(">>> Entering _covers_every_hour(cron=%s)", cron)
    autoapi_log.debug("<<< Exiting _covers_every_hour(cron=%s)", cron)
    return cron.expanded[1] == ["*"]


class CronMixin:
    """Mixin to provide interface to work with croniter."""

    def __init__(self, cron: str, timezone: str | Timezone | FixedTimezone) -> None:
        autoapi_log.debug(">>> Entering __init__(cron=%s,timezone=%s)", cron, timezone)
        autoapi_log.debug("__init__(cron=%s,timezone=%s): self._expression → %s", cron, timezone, self._expression)
        self._expression = cron_presets.get(cron, cron)

        if isinstance(timezone, str):
            timezone = parse_timezone(timezone)
            autoapi_log.debug("__init__(cron=%s,timezone=%s): timezone → %s", cron, timezone, timezone)
            autoapi_log.debug("__init__(self=%s,cron=%s,timezone=%s): self._timezone → %s", self, cron, timezone, self._timezone)
        self._timezone = timezone

        try:
            # checking for more than 5 parameters in Cron and avoiding evaluation for now,
            # as Croniter has inconsistent evaluation with other libraries
            if len(croniter(self._expression).expanded) > 5:
                raise FormatException()

                autoapi_log.debug("<<< Exiting __init__(cron=%s,timezone=%s)", cron, timezone)
                autoapi_log.debug("__init__(cron=%s,timezone=%s): self.description → %s", cron, timezone, self.description)
            self.description = self._describe_with_dom_dow_fix(self._expression)

        except (CroniterBadCronError, FormatException, MissingFieldException):
            autoapi_log.error("Exception in __init__(cron=%s,timezone=%s)", cron, timezone, exc_info=True)
            autoapi_log.debug("__init__(self=%s,cron=%s,timezone=%s): self.description → %s", self, cron, timezone, self.description)
            self.description = ""

    def _describe_with_dom_dow_fix(self, expression: str) -> str:
        """
        Return cron description with fix for DOM+DOW conflicts.

        If both DOM and DOW are restricted, explain them as OR.
        """
        autoapi_log.debug(">>> Entering _describe_with_dom_dow_fix(expression=%s)", expression)
        autoapi_log.debug("_describe_with_dom_dow_fix(expression=%s): cron_fields → %s", expression, cron_fields)
        autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): cron_fields → %s", self, expression, cron_fields)
        cron_fields = expression.split()

        if len(cron_fields) < 5:
            return ExpressionDescriptor(
                expression, casing_type=CasingTypeEnum.Sentence, use_24hour_time_format=True
            ).get_description()

        dom = cron_fields[2]
        autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): dom → %s", self, expression, dom)
        autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): dow → %s", self, expression, dow)
        dow = cron_fields[4]

        if dom != "*" and dow != "*":
            # Case: conflict → DOM OR DOW
            cron_fields_dom = cron_fields.copy()
            autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): cron_fields_dom → %s", self, expression, cron_fields_dom)
            autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): day_of_month_desc → %s", self, expression, day_of_month_desc)
            cron_fields_dom[4] = "*"
            day_of_month_desc = ExpressionDescriptor(
                " ".join(cron_fields_dom), casing_type=CasingTypeEnum.Sentence, use_24hour_time_format=True
            ).get_description()

            cron_fields_dow = cron_fields.copy()
            autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): cron_fields_dow → %s", self, expression, cron_fields_dow)
            autoapi_log.debug("_describe_with_dom_dow_fix(self=%s,expression=%s): day_of_week_desc → %s", self, expression, day_of_week_desc)
            cron_fields_dow[2] = "*"
            day_of_week_desc = ExpressionDescriptor(
                " ".join(cron_fields_dow), casing_type=CasingTypeEnum.Sentence, use_24hour_time_format=True
            ).get_description()

            return f"{day_of_month_desc} (or) {day_of_week_desc}"

        # no conflict → return normal description
        return ExpressionDescriptor(
            expression, casing_type=CasingTypeEnum.Sentence, use_24hour_time_format=True
        ).get_description()

    def __eq__(self, other: object) -> bool:
        """
        Both expression and timezone should match.

        This is only for testing purposes and should not be relied on otherwise.
        """
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        from airflow.serialization.encoders import coerce_to_core_timetable

        if not isinstance(other := coerce_to_core_timetable(other), type(self)):
            return NotImplemented
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return self._expression == other._expression and self._timezone == other._timezone

    def __hash__(self):
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash((self._expression, self._timezone))

    @property
    def summary(self) -> str:
        autoapi_log.debug(">>> Entering summary()")
        autoapi_log.debug("<<< Exiting summary()")
        return self._expression

    def validate(self) -> None:
        autoapi_log.debug(">>> Entering validate()")
        try:
            croniter(self._expression)
        except (CroniterBadCronError, CroniterBadDateError) as e:
            autoapi_log.error("Exception in validate(): %s", str(e), exc_info=True)
            autoapi_log.debug("<<< Exiting validate()")
            raise AirflowTimetableInvalid(str(e))

    def localize_partition_datetime(self, dt: datetime.datetime) -> DateTime:
        """
        Re-interpret *dt*'s wall-clock reading as a moment in this timetable's timezone.

        Overrides the base (UTC pass-through) so partition-date filter bounds are
        evaluated in the timetable's local timezone rather than at the raw UTC
        instant, while preserving sub-day precision.
        """
        autoapi_log.debug(">>> Entering localize_partition_datetime(dt=%s)", dt)
        autoapi_log.debug("<<< Exiting localize_partition_datetime(dt=%s)", dt)
        return convert_to_utc(make_aware(dt.replace(tzinfo=None), self._timezone))

    def _get_next(self, current: DateTime) -> DateTime:
        """Get the first schedule after specified time, with DST fixed."""
        autoapi_log.debug(">>> Entering _get_next(current=%s)", current)
        autoapi_log.debug("_get_next(current=%s): naive → %s", current, naive)
        autoapi_log.debug("_get_next(self=%s,current=%s): naive → %s", self, current, naive)
        autoapi_log.debug("_get_next(self=%s,current=%s): cron → %s", self, current, cron)
        autoapi_log.debug("_get_next(current=%s): cron → %s", current, cron)
        autoapi_log.debug("_get_next(self=%s,current=%s): scheduled → %s", self, current, scheduled)
        autoapi_log.debug("_get_next(current=%s): scheduled → %s", current, scheduled)
        naive = make_naive(current, self._timezone)
        cron = croniter(self._expression, start_time=naive)
        scheduled = cron.get_next(datetime.datetime)
        if TYPE_CHECKING:
            assert isinstance(scheduled, datetime.datetime)
        if not _covers_every_hour(cron):
            return convert_to_utc(make_aware(scheduled, self._timezone))
        delta = scheduled - naive
        autoapi_log.debug("_get_next(self=%s,current=%s): delta → %s", self, current, delta)
        autoapi_log.debug("<<< Exiting _get_next(current=%s)", current)
        return convert_to_utc(current.in_timezone(self._timezone) + delta)

    def _get_prev(self, current: DateTime) -> DateTime:
        """Get the first schedule before specified time, with DST fixed."""
        autoapi_log.debug(">>> Entering _get_prev(current=%s)", current)
        autoapi_log.debug("_get_prev(current=%s): naive → %s", current, naive)
        autoapi_log.debug("_get_prev(self=%s,current=%s): naive → %s", self, current, naive)
        autoapi_log.debug("_get_prev(self=%s,current=%s): cron → %s", self, current, cron)
        autoapi_log.debug("_get_prev(current=%s): cron → %s", current, cron)
        autoapi_log.debug("_get_prev(self=%s,current=%s): scheduled → %s", self, current, scheduled)
        autoapi_log.debug("_get_prev(current=%s): scheduled → %s", current, scheduled)
        naive = make_naive(current, self._timezone)
        cron = croniter(self._expression, start_time=naive)
        scheduled = cron.get_prev(datetime.datetime)
        if TYPE_CHECKING:
            assert isinstance(scheduled, datetime.datetime)
        if not _covers_every_hour(cron):
            return convert_to_utc(make_aware(scheduled, self._timezone))
        delta = naive - scheduled
        autoapi_log.debug("_get_prev(self=%s,current=%s): delta → %s", self, current, delta)
        autoapi_log.debug("<<< Exiting _get_prev(current=%s)", current)
        return convert_to_utc(current.in_timezone(self._timezone) - delta)

    def _align_to_next(self, current: DateTime) -> DateTime:
        """
        Get the next scheduled time.

        This is ``current + interval``, unless ``current`` falls right on the
        interval boundary, when ``current`` is returned.
        """
        autoapi_log.debug(">>> Entering _align_to_next(current=%s)", current)
        autoapi_log.debug("_align_to_next(current=%s): next_time → %s", current, next_time)
        autoapi_log.debug("_align_to_next(self=%s,current=%s): next_time → %s", self, current, next_time)
        next_time = self._get_next(current)
        if self._get_prev(next_time) != current:
            return next_time
        autoapi_log.debug("<<< Exiting _align_to_next(current=%s)", current)
        return current

    def _align_to_prev(self, current: DateTime) -> DateTime:
        """
        Get the prev scheduled time.

        This is ``current - interval``, unless ``current`` falls right on the
        interval boundary, when ``current`` is returned.
        """
        autoapi_log.debug(">>> Entering _align_to_prev(current=%s)", current)
        autoapi_log.debug("_align_to_prev(current=%s): prev_time → %s", current, prev_time)
        autoapi_log.debug("_align_to_prev(self=%s,current=%s): prev_time → %s", self, current, prev_time)
        prev_time = self._get_prev(current)
        if self._get_next(prev_time) != current:
            return prev_time
        return current
