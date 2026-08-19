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

from airflow import settings
from airflow.timetables.base import DataInterval, Timetable
from airflow.timetables.interval import CronDataIntervalTimetable, DeltaDataIntervalTimetable
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def cron_timetable(expr: str) -> CronDataIntervalTimetable:
    autoapi_log.debug(">>> Entering cron_timetable(expr=%s)", expr)
    autoapi_log.debug("<<< Exiting cron_timetable(expr=%s)", expr)
    return CronDataIntervalTimetable(expr, settings.TIMEZONE)


def delta_timetable(delta) -> DeltaDataIntervalTimetable:
    autoapi_log.debug(">>> Entering delta_timetable(delta=%s)", delta)
    autoapi_log.debug("<<< Exiting delta_timetable(delta=%s)", delta)
    return DeltaDataIntervalTimetable(delta)


class CustomSerializationTimetable(Timetable):
    """Custom timetable for testing serialization."""

    def __init__(self, value: str):
        autoapi_log.debug(">>> Entering __init__(value=%s)", value)
        autoapi_log.debug("__init__(self=%s,value=%s): self.value → %s", self, value, self.value)
        self.value = value
        autoapi_log.debug("<<< Exiting __init__(value=%s)", value)

    @classmethod
    def deserialize(cls, data):
        autoapi_log.debug(">>> Entering deserialize(data=%s)", data)
        autoapi_log.debug("<<< Exiting deserialize(data=%s)", data)
        return cls(data["value"])

    def __eq__(self, other) -> bool:
        """Only for testing purposes."""
        autoapi_log.debug(">>> Entering __eq__(other=%s)", other)
        if not isinstance(other, CustomSerializationTimetable):
            return False
        autoapi_log.debug("<<< Exiting __eq__(other=%s)", other)
        return self.value == other.value

    def __hash__(self):
        autoapi_log.debug(">>> Entering __hash__()")
        autoapi_log.debug("<<< Exiting __hash__()")
        return hash(self.value)

    def serialize(self):
        autoapi_log.debug(">>> Entering serialize()")
        autoapi_log.debug("<<< Exiting serialize()")
        return {"value": self.value}

    @property
    def summary(self):
        autoapi_log.debug(">>> Entering summary()")
        autoapi_log.debug("<<< Exiting summary()")
        return f"{type(self).__name__}({self.value!r})"

    def infer_manual_data_interval(self, *, run_after):
        autoapi_log.debug(">>> Entering infer_manual_data_interval(run_after=%s)", run_after)
        autoapi_log.debug("<<< Exiting infer_manual_data_interval(run_after=%s)", run_after)
        raise DataInterval.exact(run_after)

    def next_dagrun_info(self, *, last_automated_data_interval, restriction):
        autoapi_log.debug(">>> Entering next_dagrun_info(last_automated_data_interval=%s,restriction=%s)", last_automated_data_interval, restriction)
        autoapi_log.debug("<<< Exiting next_dagrun_info(last_automated_data_interval=%s,restriction=%s)", last_automated_data_interval, restriction)
        return None
