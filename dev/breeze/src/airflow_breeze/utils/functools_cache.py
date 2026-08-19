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

from typing import Any
import logging
logger = logging.getLogger(__name__)

cached_functions: list[Any] = []


def clearable_cache(func):
    logger.debug(">>> Entering clearable_cache(func=%s)", func)
    from functools import cache

    cached_function = cache(func)
    logger.debug("clearable_cache(func=%s): cached_function → %s", func, cached_function)
    cached_functions.append(cached_function)
    logger.debug("<<< Exiting clearable_cache(func=%s)", func)
    return cached_function


def clear_all_cached_functions():
    logger.debug(">>> Entering clear_all_cached_functions()")
    for func in cached_functions:
        logger.debug("<<< Exiting clear_all_cached_functions()")
        func.cache_clear()
