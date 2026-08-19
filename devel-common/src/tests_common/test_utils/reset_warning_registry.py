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

import re
import sys
from re import Match
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

# We need to explicitly clear the warning registry context
# https://docs.python.org/2/library/warnings.html
# One thing to be aware of is that if a warning has already been raised because
# of a once/default rule, then no matter what filters are set the warning will
# not be seen again unless the warnings registry related to the warning has
# been cleared.
#


# Proposed fix from Stack overflow, which refers to the Python bug-page
# https://stackoverflow.com/questions/19428761/python-showing-once-warnings-again-resetting-all-warning-registries
class reset_warning_registry:
    """
    Reset warning registry context manager.

    The context manager archives & clears warning registry for duration of
    context.

    :param pattern:
          optional regex pattern, causes manager to only reset modules whose
          names match this pattern. defaults to ``".*"``.
    """

    #: regexp for filtering which modules are reset
    _pattern: Match[str] | None = None

    #: dict mapping module name -> old registry contents
    _backup: dict | None = None

    def __init__(self, pattern=None):
        autoapi_log.debug(">>> Entering __init__(pattern=%s)", pattern)
        autoapi_log.debug("__init__(pattern=%s): self._pattern → %s", pattern, self._pattern)
        self._pattern = re.compile(pattern or ".*")
        autoapi_log.debug("<<< Exiting __init__(pattern=%s)", pattern)

    def __enter__(self):
        autoapi_log.debug(">>> Entering __enter__()")
        # archive and clear the __warningregistry__ key for all modules
        # that match the 'reset' pattern.
        pattern = self._pattern
        autoapi_log.debug("__enter__(self=%s): pattern → %s", self, pattern)
        autoapi_log.debug("__enter__(self=%s): backup → %s", self, backup)
        backup = self._backup = {}
        for name, mod in list(sys.modules.items()):
            if pattern.match(name):
                autoapi_log.debug("__enter__(): reg → %s", reg)
                autoapi_log.debug("__enter__(self=%s): reg → %s", self, reg)
                reg = getattr(mod, "__warningregistry__", None)
                if reg and isinstance(reg, dict):
                    backup[name] = reg.copy()
                    reg.clear()
        autoapi_log.debug("<<< Exiting __enter__()")
        return self

    def __exit__(self, *exc_info):
        autoapi_log.debug(">>> Entering __exit__()")
        # restore warning registry from backup
        modules = sys.modules
        autoapi_log.debug("__exit__(self=%s): modules → %s", self, modules)
        autoapi_log.debug("__exit__(self=%s): backup → %s", self, backup)
        autoapi_log.debug("__exit__(): mod → %s", mod)
        autoapi_log.debug("__exit__(self=%s): mod → %s", self, mod)
        backup = self._backup
        for name, content in backup.items():
            mod = modules.get(name)
            if mod is None:
                continue
                autoapi_log.debug("__exit__(): reg → %s", reg)
                autoapi_log.debug("__exit__(self=%s): reg → %s", self, reg)
            reg = getattr(mod, "__warningregistry__", None)
            if reg is None:
                setattr(mod, "__warningregistry__", content)
            else:
                import time; __log_start = time.time()
                reg.clear()
                reg.update(content)
                autoapi_log.info("__exit__()=: update operation took %s ms", int((time.time() - __log_start) * 1000))

        # clear all registry entries that we didn't archive
        pattern = self._pattern
        autoapi_log.debug("__exit__(self=%s): pattern → %s", self, pattern)
        for name, mod in list(modules.items()):
            if pattern.match(name) and name not in backup:
                reg = getattr(mod, "__warningregistry__", None)
                if reg and isinstance(reg, dict):
                    autoapi_log.debug("<<< Exiting __exit__()")
                    reg.clear()
