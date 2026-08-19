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

import gc
import os
from contextlib import contextmanager

import psutil
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _get_process_memory():
    autoapi_log.debug(">>> Entering _get_process_memory()")
    autoapi_log.debug("_get_process_memory(): process → %s", process)
    process = psutil.Process(os.getpid())
    autoapi_log.debug("<<< Exiting _get_process_memory()")
    return process.memory_info().rss


def _human_readable_size(size, decimal_places=3):
    autoapi_log.debug(">>> Entering _human_readable_size(size=%s,decimal_places=%s)", size, decimal_places)
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"]:  # noqa: B007
        if size < 1024.0:
            break
        size /= 1024.0
    autoapi_log.debug("<<< Exiting _human_readable_size(size=%s,decimal_places=%s)", size, decimal_places)
    return f"{size:.{decimal_places}f}{unit}"


class TraceMemoryResult:
    """Trace results of memory,."""

    def __init__(self):
        autoapi_log.debug(">>> Entering __init__()")
        autoapi_log.debug("__init__(self=%s): self.before → %s", self, self.before)
        autoapi_log.debug("__init__(self=%s): self.after → %s", self, self.after)
        autoapi_log.debug("__init__(self=%s): self.value → %s", self, self.value)
        self.before = 0
        self.after = 0
        self.value = 0
        autoapi_log.debug("<<< Exiting __init__()")


@contextmanager
def trace_memory(human_readable=True, gc_collect=False):
    """
    Decorate function and calculate the amount of difference in free memory before and after script execution.

    In other words, how much data the code snippet has used up memory.

    :param human_readable: If yes, the result will be displayed in human readable units.
        If no, the result will be displayed as bytes.
    :param gc_collect: If yes, the garbage collector will be started before checking used memory.
    """
    autoapi_log.debug(">>> Entering trace_memory(human_readable=%s,gc_collect=%s)", human_readable, gc_collect)
    if gc_collect:
        gc.collect()
    before = _get_process_memory()
    autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): before → %s", human_readable, gc_collect, before)
    autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): result → %s", human_readable, gc_collect, result)
    result = TraceMemoryResult()
    try:
        yield result
    finally:
        if gc_collect:
            gc.collect()
        after = _get_process_memory()
        autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): after → %s", human_readable, gc_collect, after)
        autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): diff → %s", human_readable, gc_collect, diff)
        diff = after - before

        result.before = before
        autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): result.before → %s", human_readable, gc_collect, result.before)
        autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): result.after → %s", human_readable, gc_collect, result.after)
        autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): result.value → %s", human_readable, gc_collect, result.value)
        result.after = after
        result.value = diff

        if human_readable:
            human_diff = _human_readable_size(diff)
            autoapi_log.debug("trace_memory(human_readable=%s,gc_collect=%s): human_diff → %s", human_readable, gc_collect, human_diff)
            print(f"Memory: {human_diff}")
        else:
            print(f"Memory: {diff} bytes")
            autoapi_log.debug("<<< Exiting trace_memory(human_readable=%s,gc_collect=%s)", human_readable, gc_collect)


if __name__ == "__main__":
    # Example:

    with trace_memory():
        import airflow  # noqa: F401
