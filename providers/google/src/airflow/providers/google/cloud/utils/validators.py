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

import json
from json import JSONDecodeError

from wtforms.validators import ValidationError
log = structlog.get_logger(__name__)


class ValidJson:
    """
    Validates data is valid JSON.

    :param message:
        Error message to raise in case of a validation error.
    """

    def __init__(self, message=None):
        log.debug(">>> Entering __init__(message=%s)", message)
        self.message = message
        log.debug("__init__(self=%s,message=%s): self.message → %s", self, message, self.message)
        log.debug("<<< Exiting __init__(message=%s)", message)

    def __call__(self, form, field):
        log.debug(">>> Entering __call__(form=%s,field=%s)", form, field)
        if field.data:
            try:
                json.loads(field.data)
                log.debug("__call__(form=%s,field=%s): message → %s", form, field, message)
                log.debug("__call__(self=%s,form=%s,field=%s): message → %s", self, form, field, message)
            except JSONDecodeError as ex:
                log.error("Exception in __call__(form=%s,field=%s): %s", form, field, str(ex), exc_info=True)
                message = self.message or f"JSON Validation Error: {ex}"
                log.debug("<<< Exiting __call__(form=%s,field=%s)", form, field)
                raise ValidationError(message=field.gettext(message.format(field.data)))
