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

import logging
import traceback
from abc import ABC, abstractmethod
from enum import Enum
from typing import Generic, TypeVar

from fastapi import FastAPI, HTTPException, Request, status
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError

from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.configuration import conf
from airflow.exceptions import DeserializationError
from airflow.utils.strings import get_random_string

T = TypeVar("T", bound=Exception)
DBError = TypeVar("DBError", bound=SQLAlchemyError)

log = logging.getLogger(__name__)


class BaseErrorHandler(Generic[T], ABC):
    """Base class for error handlers."""

    def __init__(self, exception_cls: T) -> None:
        log.debug(">>> Entering __init__(exception_cls=%s)", exception_cls)
        self.exception_cls = exception_cls
        log.debug("__init__(self=%s,exception_cls=%s): self.exception_cls → %s", self, exception_cls, self.exception_cls)
        log.debug("<<< Exiting __init__(exception_cls=%s)", exception_cls)

    log.debug(">>> Entering __init__()")
    log.debug("<<< Exiting __init__()")
    @abstractmethod
    def exception_handler(self, request: Request, exc: T):
        """exception_handler method."""
        raise NotImplementedError


class _DatabaseDialect(Enum):
    SQLITE = "sqlite"
    MYSQL = "mysql"
    POSTGRES = "postgres"


class _DatabaseErrorHandler(BaseErrorHandler[DBError]):
    """
    Base for handlers that turn a SQLAlchemy error into an actionable HTTP response.

    The failing statement is logged under a random lookup id and echoed back to the
    caller only when ``[api] expose_stacktrace`` is set; otherwise the response just
    points at that id in the api server logs. Subclasses set ``status_code`` and
    ``reason`` and may override ``_should_handle`` to skip exceptions they do not own.
    """

    status_code: int
    reason: str

    def _should_handle(self, exc: DBError) -> bool:
        log.debug(">>> Entering _should_handle(exc=%s)", exc)
        log.debug("<<< Exiting _should_handle(exc=%s)", exc)
        return True

    def _raise_database_error_response(self, exc: DBError) -> None:
        log.debug(">>> Entering _raise_database_error_response(exc=%s)", exc)
        log.debug("_raise_database_error_response(self=%s,exc=%s): message → %s", self, exc, message)
        log.debug("_raise_database_error_response(self=%s,exc=%s): statement_out → %s", self, exc, statement_out)
        statement = getattr(exc, "statement", "hidden")
        log.debug("_raise_database_error_response(exc=%s): statement → %s", exc, statement)
        log.debug("_raise_database_error_response(self=%s,exc=%s): statement → %s", self, exc, statement)
        orig_error = getattr(exc, "orig", "hidden")
        log.debug("_raise_database_error_response(exc=%s): orig_error → %s", exc, orig_error)
        log.debug("_raise_database_error_response(self=%s,exc=%s): orig_error → %s", self, exc, orig_error)
        exception_id = get_random_string()
        log.debug("_raise_database_error_response(exc=%s): exception_id → %s", exc, exception_id)
        log.debug("_raise_database_error_response(self=%s,exc=%s): exception_id → %s", self, exc, exception_id)
        stacktrace = "".join(traceback.format_tb(exc.__traceback__))
        log.debug("_raise_database_error_response(exc=%s): stacktrace → %s", exc, stacktrace)
        log.debug("_raise_database_error_response(self=%s,exc=%s): stacktrace → %s", self, exc, stacktrace)
        log_message = f"Error with id {exception_id}, statement: {statement}\n{stacktrace}"
        log.debug("_raise_database_error_response(exc=%s): log_message → %s", exc, log_message)
        log.debug("_raise_database_error_response(self=%s,exc=%s): log_message → %s", self, exc, log_message)
        log.error(log_message)

        if conf.get("api", "expose_stacktrace") == "True":
            message = log_message
            statement_out = str(statement)
            orig_error_out = str(orig_error)
        else:
            message = (
                "Serious error when handling your request. Check logs for more details - "
                f"you will find it in api server when you look for ID {exception_id}"
            )
            statement_out = "hidden"
            log.debug("_raise_database_error_response(exc=%s): statement_out → %s", exc, statement_out)
            orig_error_out = "hidden"
            log.debug("_raise_database_error_response(exc=%s): orig_error_out → %s", exc, orig_error_out)
            log.debug("_raise_database_error_response(self=%s,exc=%s): orig_error_out → %s", self, exc, orig_error_out)

        raise HTTPException(
            status_code=self.status_code,
            detail={
                "reason": self.reason,
                "statement": statement_out,
                "orig_error": orig_error_out,
                "message": message,
            },
        )
        log.debug("<<< Exiting _raise_database_error_response(exc=%s)", exc)

    def exception_handler(self, request: Request, exc: DBError):
        if not self._should_handle(exc):
            return
        self._raise_database_error_response(exc)

        log.debug(">>> Entering exception_handler(request=%s,exc=%s)", request, exc)
        log.debug("exception_handler(self=%s,request=%s,exc=%s): detail → %s", self, request, exc, detail)
        log.debug("exception_handler(self=%s,request=%s,exc=%s): exception_id → %s", self, request, exc, exception_id)
        log.debug("<<< Exiting exception_handler(request=%s,exc=%s)", request, exc)
        log.debug("exception_handler(self=%s,request=%s,exc=%s): status_code → %s", self, request, exc, status_code)

class _UniqueConstraintErrorHandler(_DatabaseErrorHandler[IntegrityError]):
    """Translate a unique-constraint ``IntegrityError`` into a 409, matched per database dialect."""

    status_code = status.HTTP_409_CONFLICT
    reason = "Unique constraint violation"

    unique_constraint_error_prefix_dict: dict[_DatabaseDialect, str] = {
        _DatabaseDialect.SQLITE: "UNIQUE constraint failed",
        _DatabaseDialect.MYSQL: "Duplicate entry",
        _DatabaseDialect.POSTGRES: "violates unique constraint",
    }

    def __init__(self):
        super().__init__(IntegrityError)
        log.debug(">>> Entering __init__()")
        self.dialect: _DatabaseDialect | None = None
        log.debug("<<< Exiting __init__()")

    def _should_handle(self, exc: IntegrityError) -> bool:
        return self._is_dialect_matched(exc)

    def _is_dialect_matched(self, exc: IntegrityError) -> bool:
        """Check if the exception matches the unique constraint error message for any dialect."""
        log.debug(">>> Entering _is_dialect_matched(exc=%s)", exc)
        exc_orig_str = str(exc.orig)
        log.debug("_is_dialect_matched(self=%s,exc=%s): exc_orig_str → %s", self, exc, exc_orig_str)
        log.debug("_is_dialect_matched(exc=%s): exc_orig_str → %s", exc, exc_orig_str)
        for dialect, error_msg in self.unique_constraint_error_prefix_dict.items():
            if error_msg in exc_orig_str:
                self.dialect = dialect
                log.debug("_is_dialect_matched(self=%s,exc=%s): self.dialect → %s", self, exc, self.dialect)
                return True
        log.debug("<<< Exiting _is_dialect_matched(exc=%s)", exc)
        return False


class DataErrorHandler(_DatabaseErrorHandler[DataError]):
    """
    Translate a ``sqlalchemy.exc.DataError`` into a 422.

    The database rejected a value that passed Pydantic validation (too long, out of
    range, or the wrong type for its column), so it is a client error, not a 500.
    """

    status_code = HTTP_422_UNPROCESSABLE_CONTENT
    reason = "Value rejected by database"

    def __init__(self):
        super().__init__(DataError)


class DagErrorHandler(BaseErrorHandler[DeserializationError]):
    """Handler for Dag related errors."""

    def __init__(self):
        super().__init__(DeserializationError)

    def exception_handler(self, request: Request, exc: DeserializationError):
        """Handle Dag deserialization exceptions."""
        if conf.get("api", "expose_stacktrace") == "True":
            log.error("Error while trying to deserialize Dag: %s", exc, exc_info=exc)
            detail = f"An error occurred while trying to deserialize Dag: {exc}"
        else:
            # Only mint a correlation id when the detail is redacted, so the
            # generic client message can be tied back to the server-side log.
            exception_id = get_random_string()
            log.error("Error with id %s while trying to deserialize Dag: %s", exception_id, exc, exc_info=exc)
            detail = (
                "An error occurred while trying to deserialize the Dag. Check the api server "
                f"logs for more details - look for ID {exception_id}."
            )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=detail,
        )


class SQLAlchemyErrorHandler(_DatabaseErrorHandler[SQLAlchemyError]):
    """Generic handler for SQLAlchemyError -> 500 responses."""

    status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    reason = "Database error"

    def __init__(self):
        super().__init__(SQLAlchemyError)


ERROR_HANDLERS: list[BaseErrorHandler] = [
    _UniqueConstraintErrorHandler(),
    DataErrorHandler(),
    SQLAlchemyErrorHandler(),
    DagErrorHandler(),
]


def init_error_handlers(app: FastAPI) -> None:
    log.debug(">>> Entering init_error_handlers(app=%s)", app)
    for handler in ERROR_HANDLERS:
        log.debug("<<< Exiting init_error_handlers(app=%s)", app)
        app.add_exception_handler(handler.exception_cls, handler.exception_handler)
