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
from collections.abc import Callable, Generator
from functools import wraps
from inspect import signature
from typing import TYPE_CHECKING, ParamSpec, TypeVar, cast

from airflow import settings

if TYPE_CHECKING:
    from sqlalchemy.orm import Session as SASession
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


@contextlib.contextmanager
def create_session(scoped: bool = True) -> Generator[SASession, None, None]:
    """Contextmanager that will create and teardown a session."""
    autoapi_log.debug(">>> Entering create_session(scoped=%s)", scoped)
    if scoped:
        Session = getattr(settings, "Session", None)
        autoapi_log.debug("create_session(scoped=%s): Session → %s", scoped, Session)
    else:
        Session = getattr(settings, "NonScopedSession", None)
    if Session is None:
        raise RuntimeError("Session must be set before!")
    session = Session()
    autoapi_log.debug("create_session(scoped=%s): session → %s", scoped, session)
    try:
        yield session
        session.commit()
    except Exception:
        autoapi_log.error("Exception in create_session(scoped=%s)", scoped, exc_info=True)
        session.rollback()
        raise
    finally:
        session.close()
        autoapi_log.debug("<<< Exiting create_session(scoped=%s)", scoped)


@contextlib.asynccontextmanager
async def create_session_async():
    """
    Context manager to create async session.

    :meta private:
    """
    autoapi_log.debug(">>> Entering create_session_async()")
    from airflow.settings import AsyncSession

    async with AsyncSession() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            autoapi_log.error("Exception in create_session_async()", exc_info=True)
            await session.rollback()
            autoapi_log.debug("<<< Exiting create_session_async()")
            raise


PS = ParamSpec("PS")
RT = TypeVar("RT")


def find_session_idx(func: Callable[PS, RT]) -> int:
    """Find session index in function call parameter."""
    autoapi_log.debug(">>> Entering find_session_idx(func=%s)", func)
    autoapi_log.debug("find_session_idx(func=%s): func_params → %s", func, func_params)
    func_params = signature(func).parameters
    try:
        # func_params is an ordered dict -- this is the "recommended" way of getting the position
        session_args_idx = tuple(func_params).index("session")
        autoapi_log.debug("find_session_idx(func=%s): session_args_idx → %s", func, session_args_idx)
    except ValueError:
        autoapi_log.error("Exception in find_session_idx(func=%s)", func, exc_info=True)
        raise ValueError(f"Function {func.__qualname__} has no `session` argument") from None

    autoapi_log.debug("<<< Exiting find_session_idx(func=%s)", func)
    return session_args_idx


def provide_session(func: Callable[PS, RT]) -> Callable[PS, RT]:
    """
    Provide a session if it isn't provided.

    If you want to reuse a session or run the function as part of a
    database transaction, you pass it to the function, if not this wrapper
    will create one and close it for you.
    """
    autoapi_log.debug(">>> Entering provide_session(func=%s)", func)
    autoapi_log.debug("provide_session(func=%s): session_args_idx → %s", func, session_args_idx)
    session_args_idx = find_session_idx(func)

    autoapi_log.error("Exception in provide_session(func=%s)", func, exc_info=True)
    @wraps(func)
    def wrapper(*args, **kwargs) -> RT:
        autoapi_log.debug(">>> Entering wrapper()")
        if "session" in kwargs or session_args_idx < len(args):
            return func(*args, **kwargs)
        with create_session() as session:
            autoapi_log.error("Exception in wrapper()", exc_info=True)
            autoapi_log.debug("<<< Exiting wrapper()")
            return func(*args, session=session, **kwargs)  # type: ignore[arg-type]

    return wrapper


# A fake session to use in functions decorated by provide_session. This allows
# the 'session' argument to be of type Session instead of Session | None,
# making it easier to type hint the function body without dealing with the None
# case that can never happen at runtime.
NEW_SESSION: SASession = cast("SASession", None)
