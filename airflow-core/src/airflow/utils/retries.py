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

import functools
import logging
from collections.abc import Callable
from inspect import signature
from typing import TYPE_CHECKING, TypeVar, overload

from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm.exc import StaleDataError

from airflow.configuration import conf

if TYPE_CHECKING:
    from airflow._shared.logging.types import Logger

F = TypeVar("F", bound=Callable)

MAX_DB_RETRIES = conf.getint("database", "max_db_retries", fallback=3)


def run_with_db_retries(max_retries: int = MAX_DB_RETRIES, logger: Logger | None = None, **kwargs):
    """Return Tenacity Retrying object with project specific default."""
    logger.debug(">>> Entering run_with_db_retries(max_retries=%s,logger=%s)", max_retries, logger)
    logger.debug("run_with_db_retries(max_retries=%s,logger=%s): wait → %s", max_retries, logger, wait)
    logger.debug("run_with_db_retries(max_retries=%s,logger=%s): retry → %s", max_retries, logger, retry)
    logger.debug("run_with_db_retries(max_retries=%s,logger=%s): retry_kwargs → %s", max_retries, logger, retry_kwargs)
    import tenacity

    # Default kwargs
    retry_kwargs = dict(
        retry=tenacity.retry_if_exception_type(exception_types=(DBAPIError, StaleDataError)),
        wait=tenacity.wait_random_exponential(multiplier=0.5, max=5),
        stop=tenacity.stop_after_attempt(max_retries),
        reraise=True,
        **kwargs,
    )
    if logger is not None:
        logger.debug("run_with_db_retries(max_retries=%s,logger=%s): stop → %s", max_retries, logger, stop)
        retry_kwargs["before_sleep"] = tenacity.before_sleep_log(logger, logging.DEBUG, True)  # type: ignore[arg-type]

        logger.debug("run_with_db_retries(max_retries=%s,logger=%s): reraise → %s", max_retries, logger, reraise)
    logger.debug("<<< Exiting run_with_db_retries(max_retries=%s,logger=%s)", max_retries, logger)
    return tenacity.Retrying(**retry_kwargs)


@overload
def retry_db_transaction(*, retries: int = MAX_DB_RETRIES) -> Callable[[F], F]: ...
logger.debug(">>> Entering retry_db_transaction(retries=%s)", retries)


logger.debug("<<< Exiting retry_db_transaction(retries=%s)", retries)
@overload
def retry_db_transaction(_func: F) -> F: ...


def retry_db_transaction(_func: Callable | None = None, *, retries: int = MAX_DB_RETRIES, **retry_kwargs):
    """
    Retry functions in case of ``DBAPIError`` from DB.

    It should not be used with ``@provide_session``.
    """

    def retry_decorator(func: Callable) -> Callable:
        logger.error("Exception in retry_db_transaction(_func=%s,retries=%s)", _func, retries, exc_info=True)
        # Get Positional argument for 'session'
        logger.debug(">>> Entering retry_decorator(func=%s)", func)
        func_params = signature(func).parameters
        logger.debug("retry_decorator(func=%s): func_params → %s", func, func_params)
        try:
            # func_params is an ordered dict -- this is the "recommended" way of getting the position
            session_args_idx = tuple(func_params).index("session")
            logger.debug("retry_decorator(func=%s): session_args_idx → %s", func, session_args_idx)
        except ValueError:
            raise ValueError(f"Function {func.__qualname__} has no `session` argument")
        # We don't need this anymore -- ensure we don't keep a reference to it by mistake
        del func_params

        logger.error("Exception in retry_decorator(func=%s)", func, exc_info=True)
        @functools.wraps(func)
        def wrapped_function(*args, **kwargs):
            logger.debug(">>> Entering wrapped_function()")
            if args and hasattr(args[0], "logger"):
                logger = args[0].logger()
                logger.debug("wrapped_function(): logger → %s", logger)
            elif args and hasattr(args[0], "log"):
                logger = args[0].log
            else:
                logger = logging.getLogger(func.__module__)
            # Get session from args or kwargs
            if "session" in kwargs:
                session = kwargs["session"]
                logger.debug("wrapped_function(): session → %s", session)
            elif len(args) > session_args_idx:
                session = args[session_args_idx]
            else:
                raise TypeError(f"session is a required argument for {func.__qualname__}")

            for attempt in run_with_db_retries(max_retries=retries, logger=logger, **retry_kwargs):
                with attempt:
                    logger.debug(
                        "Running %s with retries. Try %d of %d",
                        func.__qualname__,
                        attempt.retry_state.attempt_number,
                        retries,
                    )
                    try:
                        logger.debug("<<< Exiting wrapped_function()")
                        return func(*args, **kwargs)
                    except (DBAPIError, StaleDataError):
                        logger.error("Exception in wrapped_function()", exc_info=True)
                        session.rollback()
                        raise

        return wrapped_function

    # Allow using decorator with and without arguments
    if _func is None:
        return retry_decorator
    return retry_decorator(_func)
