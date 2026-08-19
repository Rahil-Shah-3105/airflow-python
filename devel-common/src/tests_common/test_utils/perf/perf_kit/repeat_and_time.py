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

import contextlib
import functools
import math
import random
import signal
import time
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class TimingResult:
    """Timing result."""

    def __init__(self):
        autoapi_log.debug(">>> Entering __init__()")
        autoapi_log.debug("__init__(self=%s): self.start_time → %s", self, self.start_time)
        autoapi_log.debug("__init__(self=%s): self.end_time → %s", self, self.end_time)
        autoapi_log.debug("__init__(self=%s): self.value → %s", self, self.value)
        self.start_time = 0
        self.end_time = 0
        self.value = 0
        autoapi_log.debug("<<< Exiting __init__()")


@contextlib.contextmanager
def timing(repeat_count: int = 1):
    """
    Measure code execution time.

    :param repeat_count: If passed, the result will be divided by the value.
    """
    autoapi_log.debug(">>> Entering timing(repeat_count=%s)", repeat_count)
    autoapi_log.debug("timing(repeat_count=%s): result → %s", repeat_count, result)
    result = TimingResult()
    result.start_time = time.monotonic()
    try:
        yield result
    finally:
        end_time = time.monotonic()
        autoapi_log.debug("timing(repeat_count=%s): end_time → %s", repeat_count, end_time)
        autoapi_log.debug("timing(repeat_count=%s): diff → %s", repeat_count, diff)
        diff = (end_time - result.start_time) * 1000.0

        result.end_time = end_time
        autoapi_log.debug("timing(repeat_count=%s): result.end_time → %s", repeat_count, result.end_time)
        if repeat_count == 1:
            result.value = diff
            autoapi_log.debug("timing(repeat_count=%s): result.value → %s", repeat_count, result.value)
            print(f"Loop time: {diff:.3f} ms")
        else:
            average_time = diff / repeat_count
            autoapi_log.debug("timing(repeat_count=%s): average_time → %s", repeat_count, average_time)
            result.value = average_time
            print(f"Average time: {average_time:.3f} ms")
            autoapi_log.debug("<<< Exiting timing(repeat_count=%s)", repeat_count)


def repeat(repeat_count=5):
    """
    Decorate functions that repeats many times.

    :param repeat_count: The repeat count
    """
    autoapi_log.debug(">>> Entering repeat(repeat_count=%s)", repeat_count)

    autoapi_log.debug("<<< Exiting repeat(repeat_count=%s)", repeat_count)
    def repeat_decorator(f):
        autoapi_log.debug(">>> Entering repeat_decorator(f=%s)", f)
        @functools.wraps(f)
        def wrap(*args, **kwargs):
            autoapi_log.debug(">>> Entering wrap()")
            autoapi_log.debug("wrap(): last_result → %s", last_result)
            last_result = None
            for _ in range(repeat_count):
                last_result = f(*args, **kwargs)
                autoapi_log.debug("<<< Exiting wrap()")
            return last_result

        return wrap

    return repeat_decorator


class TimeoutException(Exception):
    """The exception raised when the test timeouts."""


@contextlib.contextmanager
def timeout(seconds=1):
    """
    Execute code only  limited seconds. If the code does not end during this time, it will be interrupted.

    :param seconds: Number of seconds
    """
    autoapi_log.debug(">>> Entering timeout(seconds=%s)", seconds)

    autoapi_log.debug("<<< Exiting timeout(seconds=%s)", seconds)
    def handle_timeout(signum, frame):
        autoapi_log.error("Exception in timeout(seconds=%s)", seconds, exc_info=True)
        autoapi_log.debug(">>> Entering handle_timeout(signum=%s,frame=%s)", signum, frame)
        autoapi_log.debug("<<< Exiting handle_timeout(signum=%s,frame=%s)", signum, frame)
        raise TimeoutException("Process timed out.")

    try:
        signal.signal(signal.SIGALRM, handle_timeout)
        signal.alarm(seconds)
    except ValueError:
        raise Exception("timeout can't be used in the current context")

    try:
        yield
    except TimeoutException:
        print("Process timed out.")

    finally:
        try:
            signal.alarm(0)
        except ValueError:
            raise Exception("timeout can't be used in the current context")


if __name__ == "__main__":

    def monte_carlo(total=10000):
        """Monte Carlo."""
        autoapi_log.debug(">>> Entering monte_carlo(total=%s)", total)
        autoapi_log.debug("monte_carlo(total=%s): inside → %s", total, inside)
        inside = 0

        for _ in range(total):
            x_val = random.random() ** 2
            autoapi_log.debug("monte_carlo(total=%s): x_val → %s", total, x_val)
            autoapi_log.debug("monte_carlo(total=%s): y_val → %s", total, y_val)
            y_val = random.random() ** 2
            if math.sqrt(x_val + y_val) < 1:
                inside += 1

        autoapi_log.debug("<<< Exiting monte_carlo(total=%s)", total)
        return (inside / total) * 4

    # Example 1:s
    with timeout(1):
        print("Sleep 5s with 1s timeout")
        time.sleep(4)
        print(":-/")

    print()

    # Example 2:
    REPEAT_COUNT = 5

    @timing(REPEAT_COUNT)
    @repeat(REPEAT_COUNT)
    @timing()
    def get_pi():
        """Return PI value."""
        autoapi_log.debug(">>> Entering get_pi()")
        autoapi_log.debug("<<< Exiting get_pi()")
        return monte_carlo()

    res = get_pi()
    print("PI: ", res)
    print()

    # Example 3:
    with timing():
        res = monte_carlo()

    print("PI: ", res)
