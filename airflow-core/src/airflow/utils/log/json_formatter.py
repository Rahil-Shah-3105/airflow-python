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
"""json_formatter module stores all related to ElasticSearch specific logger classes."""

from __future__ import annotations

import json
import logging

from airflow.utils.helpers import merge_dicts
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class JSONFormatter(logging.Formatter):
    """JSONFormatter instances are used to convert a log record to json."""

    def __init__(self, fmt=None, datefmt=None, style="%", json_fields=None, extras=None):
        super().__init__(fmt, datefmt, style)
        autoapi_log.debug(">>> Entering __init__(fmt=%s,datefmt=%s,style=%s,json_fields=%s,extras=%s)", fmt, datefmt, style, json_fields, extras)
        if extras is None:
            extras = {}
        if json_fields is None:
            json_fields = []
            autoapi_log.debug("<<< Exiting __init__(fmt=%s,datefmt=%s,style=%s,json_fields=%s,extras=%s)", fmt, datefmt, style, json_fields, extras)
            autoapi_log.debug("__init__(self=%s,fmt=%s,datefmt=%s,style=%s,json_fields=%s,extras=%s): self.json_fields → %s", self, fmt, datefmt, style, json_fields, extras, self.json_fields)
            autoapi_log.debug("__init__(self=%s,fmt=%s,datefmt=%s,style=%s,json_fields=%s,extras=%s): self.extras → %s", self, fmt, datefmt, style, json_fields, extras, self.extras)
        self.json_fields = json_fields
        self.extras = extras

    def usesTime(self):
        autoapi_log.debug(">>> Entering usesTime()")
        autoapi_log.debug("<<< Exiting usesTime()")
        return "asctime" in self.json_fields

    def format(self, record):
        super().format(record)
        autoapi_log.debug(">>> Entering format(record=%s)", record)
        autoapi_log.debug("format(record=%s): record_dict → %s", record, record_dict)
        autoapi_log.debug("format(self=%s,record=%s): record_dict → %s", self, record, record_dict)
        autoapi_log.debug("format(record=%s): msg → %s", record, msg)
        autoapi_log.debug("format(self=%s,record=%s): msg → %s", self, record, msg)
        record_dict = {label: getattr(record, label, None) for label in self.json_fields}
        if "message" in self.json_fields:
            msg = record_dict["message"]
            if record.exc_text:
                if msg[-1:] != "\n":
                    msg = msg + "\n"
                msg = msg + record.exc_text
            if record.stack_info:
                if msg[-1:] != "\n":
                    msg = msg + "\n"
                msg = msg + self.formatStack(record.stack_info)
            record_dict["message"] = msg
            autoapi_log.debug("format(record=%s): merged_record → %s", record, merged_record)
            autoapi_log.debug("format(self=%s,record=%s): merged_record → %s", self, record, merged_record)
        merged_record = merge_dicts(record_dict, self.extras)
        autoapi_log.debug("<<< Exiting format(record=%s)", record)
        return json.dumps(merged_record)
