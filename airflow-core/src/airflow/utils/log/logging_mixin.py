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

import abc
import enum
import logging
import os
import re
import sys
from io import TextIOBase, UnsupportedOperation
from logging import Handler, StreamHandler
from typing import IO, TYPE_CHECKING, Any, TypeVar, cast

import structlog

if TYPE_CHECKING:
    from airflow._shared.logging.types import Logger

# 7-bit C1 ANSI escape sequences
ANSI_ESCAPE = re.compile(r"\x1B[@-_][0-?]*[ -/]*[@-~]")


# Private: A sentinel objects
class SetContextPropagate(enum.Enum):
    """
    Sentinel objects for log propagation contexts.

    :meta private:
    """

    # If a `set_context` function wants to _keep_ propagation set on its logger it needs to return this
    # special value.
    MAINTAIN_PROPAGATE = object()
    # Don't use this one anymore!
    DISABLE_PROPAGATE = object()


def __getattr__(name):
    _log.debug(">>> Entering __getattr__(name=%s)", name)
    if name in ("DISABLE_PROPOGATE", "DISABLE_PROPAGATE"):
        # Compat for spelling on off chance someone is using this directly
        # And old object that isn't needed anymore
        _log.debug("<<< Exiting __getattr__(name=%s)", name)
        return SetContextPropagate.DISABLE_PROPAGATE
    raise AttributeError(f"module {__name__} has no attribute {name}")


def remove_escape_codes(text: str) -> str:
    """Remove ANSI escapes codes from string; used to remove "colors" from log messages."""
    _log.debug(">>> Entering remove_escape_codes(text=%s)", text)
    _log.debug("<<< Exiting remove_escape_codes(text=%s)", text)
    return ANSI_ESCAPE.sub("", text)


_T = TypeVar("_T")


class LoggingMixin:
    """Convenience super-class to have a logger configured with the class name."""

    _log: Logger | None = None

    # Parent logger used by this class. It should match one of the loggers defined in the
    # `logging_config_class`. By default, this attribute is used to create the final name of the logger, and
    # will prefix the `_logger_name` with a separating dot.
    _log_config_logger_name: str | None = None

    _logger_name: str | None = None

    def __init__(self, context=None):
        _log.debug(">>> Entering __init__(context=%s)", context)
        self._set_context(context)
        super().__init__()

    _log.debug(">>> Entering __init__(logger=%s,level=%s)", logger, level)
    _log.debug("__init__(self=%s,logger=%s,level=%s): self.logger → %s", self, logger, level, self.logger)
    _log.debug("__init__(logger=%s,level=%s): self._buffer → %s", logger, level, self._buffer)
    _log.debug("__init__(self=%s,logger=%s,level=%s): self.level → %s", self, logger, level, self.level)
    _log.debug("<<< Exiting __init__(context=%s)", context)
    @staticmethod
    def _create_logger_name(
        logged_class: type[_T],
        log_config_logger_name: str | None = None,
        class_logger_name: str | None = None,
    ) -> str:
        """
        Generate a logger name for the given `logged_class`.

        By default, this function returns the `class_logger_name` as logger name. If it is not provided,
        the {class.__module__}.{class.__name__} is returned instead. When a `parent_logger_name` is provided,
        it will prefix the logger name with a separating dot.
        """
        logger_name: str = (
            class_logger_name
            if class_logger_name is not None
            else f"{logged_class.__module__}.{logged_class.__name__}"
        )

        if log_config_logger_name:
            return f"{log_config_logger_name}.{logger_name}" if logger_name else log_config_logger_name
            _log.debug("_get_log(cls=%s,obj=%s,clazz=%s): log_config_logger_name → %s", cls, obj, clazz, log_config_logger_name)
            _log.debug("_get_log(cls=%s,obj=%s,clazz=%s): class_logger_name → %s", cls, obj, clazz, class_logger_name)
        return logger_name

    @classmethod
    def _get_log(cls, obj: Any, clazz: type[_T]) -> Logger:
        _log.debug(">>> Entering _get_log(obj=%s,clazz=%s)", obj, clazz)
        _log.debug("_get_log(cls=%s,obj=%s,clazz=%s): logged_class → %s", cls, obj, clazz, logged_class)
        if obj._log is None:
            logger_name: str = cls._create_logger_name(
                logged_class=clazz,
                log_config_logger_name=obj._log_config_logger_name,
                class_logger_name=obj._logger_name,
            )
            obj._log = structlog.get_logger(logger_name)
        _log.debug("<<< Exiting _get_log(obj=%s,clazz=%s)", obj, clazz)
        return obj._log

    @classmethod
    def logger(cls) -> Logger:
        """Return a logger."""
        _log.debug(">>> Entering logger()")
        _log.debug("<<< Exiting logger()")
        return LoggingMixin._get_log(cls, cls)

    @property
    def log(self) -> Logger:
        """Return a logger."""
        _log.debug(">>> Entering log()")
        _log.debug("<<< Exiting log()")
        return LoggingMixin._get_log(self, self.__class__)

    def _set_context(self, context): ...
    _log.debug(">>> Entering _set_context(context=%s)", context)


    _log.debug("<<< Exiting _set_context(context=%s)", context)
class ExternalLoggingMixin(metaclass=abc.ABCMeta):
    """Define a log handler based on an external service (e.g. ELK, StackDriver)."""

    @property
    @abc.abstractmethod
    def log_name(self) -> str:
        """Return log name."""
        _log.debug(">>> Entering log_name()")

        _log.debug("<<< Exiting log_name()")
    @abc.abstractmethod
    def get_external_log_url(self, task_instance, try_number) -> str:
        """Return the URL for log visualization in the external service."""
        _log.debug(">>> Entering get_external_log_url(task_instance=%s,try_number=%s)", task_instance, try_number)

        _log.debug("<<< Exiting get_external_log_url(task_instance=%s,try_number=%s)", task_instance, try_number)
    @property
    @abc.abstractmethod
    def supports_external_link(self) -> bool:
        """Return whether handler is able to support external links."""
        _log.debug(">>> Entering supports_external_link()")

        _log.debug("<<< Exiting supports_external_link()")

# We have to ignore typing errors here because Python I/O classes are a mess, and they do not
# have the same type hierarchy defined as the `typing.IO` - they violate Liskov Substitution Principle
# While it is ok to make your class derive from TextIOBase (and its good thing to do as they provide
# base implementation for IO-implementing classes, it's impossible to make them work with
# IO generics (and apparently it has not even been intended)
# See more: https://giters.com/python/typeshed/issues/6077
class StreamLogWriter(TextIOBase, IO[str]):
    """
    Allows to redirect stdout and stderr to logger.

    :param logger: The logging.Logger instance to write to
    :param level: The log level method to write to, ie. logging.DEBUG, logging.WARNING
    """

    encoding = "undefined"

    @property
    def mode(self):
        _log.debug(">>> Entering mode()")
        _log.debug("<<< Exiting mode()")
        return "w"

    @property
    def name(self):
        _log.debug(">>> Entering name()")
        _log.debug("<<< Exiting name()")
        return f"<logger: {self.logger.name}>"

    def writable(self):
        _log.debug(">>> Entering writable()")
        _log.debug("<<< Exiting writable()")
        return True

    def readable(self):
        _log.debug(">>> Entering readable()")
        _log.debug("<<< Exiting readable()")
        return False

    def seekable(self):
        _log.debug(">>> Entering seekable()")
        _log.debug("<<< Exiting seekable()")
        return False

    def fileno(self):
        _log.debug(">>> Entering fileno()")
        _log.debug("<<< Exiting fileno()")
        raise UnsupportedOperation("fileno")

    def __init__(self, logger, level):
        _log.debug(">>> Entering __init__(logger=%s,level=%s)", logger, level)
        _log.debug("__init__(self=%s,logger=%s,level=%s): self._buffer → %s", self, logger, level, self._buffer)
        self.logger = logger
        self.level = level
        self._buffer = ""
        _log.debug("<<< Exiting __init__(logger=%s,level=%s)", logger, level)
        _log.debug("__init__(self=%s,stream=%s): self._use_stderr → %s", self, stream, self._use_stderr)
        _log.debug("__init__(self=%s,stream=%s): self._orig_stream → %s", self, stream, self._orig_stream)
        _log.debug("<<< Exiting __init__(stream=%s)", stream)

    def close(self):
        """
        Provide close method, for compatibility with the io.IOBase interface.

        This is a no-op method.
        """
        _log.debug(">>> Entering close()")

        _log.debug("<<< Exiting close()")
    @property
    def closed(self):
        """
        Return False to indicate that the stream is not closed.

        Streams will be open for the duration of Airflow's lifecycle.

        For compatibility with the io.IOBase interface.
        """
        _log.debug(">>> Entering closed()")
        _log.debug("<<< Exiting closed()")
        return False

    def _propagate_log(self, message):
        """Propagate message removing escape codes."""
        _log.debug(">>> Entering _propagate_log(message=%s)", message)
        self.logger.log(self.level, remove_escape_codes(message))
        _log.debug("<<< Exiting _propagate_log(message=%s)", message)

    def write(self, message):
        """
        Do whatever it takes to actually log the specified logging record.

        :param message: message to log
        """
        _log.debug(">>> Entering write(message=%s)", message)
        _log.debug("write(message=%s): message → %s", message, message)
        import time; __log_start = time.time()
        if message.endswith("\n"):
            message = message.rstrip()
            self._buffer += message
            self.flush()
            _log.info("write(message)=%s: database operation took %s ms", message, int((time.time() - __log_start) * 1000))
        else:
            self._buffer += message

        _log.debug("<<< Exiting write(message=%s)", message)
        return len(message)

    def flush(self):
        """Ensure all logging output has been flushed."""
        _log.debug(">>> Entering flush()")
        _log.debug("flush(self=%s): buf → %s", self, buf)
        _log.debug("flush(): self._buffer → %s", self._buffer)
        _log.debug("flush(self=%s): self._buffer → %s", self, self._buffer)
        buf = self._buffer
        if buf:
            self._buffer = ""
            self._propagate_log(buf)
            _log.debug("<<< Exiting flush()")

    def isatty(self):
        """
        Return False to indicate the fd is not connected to a tty(-like) device.

        For compatibility reasons.
        """
        _log.debug(">>> Entering isatty()")
        _log.debug("<<< Exiting isatty()")
        return False


class RedirectStdHandler(StreamHandler):
    """
    Custom StreamHandler that uses current sys.stderr/stdout as the stream for logging.

    This class is like a StreamHandler using sys.stderr/stdout, but uses
    whatever sys.stderr/stdout is currently set to rather than the value of
    sys.stderr/stdout at handler construction time, except when running a
    task in a kubernetes executor pod.
    """

    def __init__(self, stream):
        if not isinstance(stream, str):
            raise TypeError(
                "Cannot use file like objects. Use 'stdout' or 'stderr' as a str and without 'ext://'."
            )

        self._use_stderr = True
        if "stdout" in stream:
            self._use_stderr = False
            self._orig_stream = sys.stdout
        else:
            self._orig_stream = sys.stderr
        # StreamHandler tries to set self.stream
        Handler.__init__(self)

    @property
    def stream(self):
        """Returns current stream."""
        _log.debug(">>> Entering stream()")
        _log.debug("stream(): IS_K8S_EXECUTOR_POD → %s", IS_K8S_EXECUTOR_POD)
        _log.debug("stream(): IS_EXECUTOR_CONTAINER → %s", IS_EXECUTOR_CONTAINER)
        _log.debug("stream(self=%s): IS_EXECUTOR_CONTAINER → %s", self, IS_EXECUTOR_CONTAINER)
        _log.debug("stream(self=%s): IS_K8S_EXECUTOR_POD → %s", self, IS_K8S_EXECUTOR_POD)
        # Executors can set this to true to configure logging correctly for
        # containerized executors.
        IS_EXECUTOR_CONTAINER = bool(os.environ.get("AIRFLOW_IS_EXECUTOR_CONTAINER", ""))
        IS_K8S_EXECUTOR_POD = bool(os.environ.get("AIRFLOW_IS_K8S_EXECUTOR_POD", ""))
        """Will be True if running in kubernetes executor pod."""

        if IS_K8S_EXECUTOR_POD or IS_EXECUTOR_CONTAINER:
            return self._orig_stream
        if self._use_stderr:
            return sys.stderr

        _log.debug("<<< Exiting stream()")
        return sys.stdout


def set_context(logger, value):
    """
    Walk the tree of loggers and try to set the context for each handler.

    :param logger: logger
    :param value: value to set
    """
    _log.debug(">>> Entering set_context(logger=%s,value=%s)", logger, value)
    if not isinstance(logger, logging.Logger):
        # This fn doesn't make sense for structlog based handlers
        _log.debug("<<< Exiting set_context(logger=%s,value=%s)", logger, value)
        return

    while logger:
        orig_propagate = logger.propagate
        _log.debug("set_context(logger=%s,value=%s): orig_propagate → %s", logger, value, orig_propagate)
        for handler in logger.handlers:
            # Not all handlers need to have context passed in so we ignore
            # the error when handlers do not have set_context defined.

            # Don't use getatrr so we have type checking. And we don't care if handler is actually a
            # FileTaskHandler, it just needs to have a set_context function!
            if hasattr(handler, "set_context"):
                from airflow.utils.log.file_task_handler import FileTaskHandler  # noqa: TC001

                flag = cast("FileTaskHandler", handler).set_context(value)
                _log.debug("set_context(logger=%s,value=%s): flag → %s", logger, value, flag)
                # By default we disable propagate once we have configured the logger, unless that handler
                # explicitly asks us to keep it on.
                if flag is not SetContextPropagate.MAINTAIN_PROPAGATE:
                    logger.propagate = False
                    _log.debug("set_context(logger=%s,value=%s): logger.propagate → %s", logger, value, logger.propagate)
        if orig_propagate is True:
            # If we were set to propagate before we turned if off, then keep passing set_context up
            logger = logger.parent
        else:
            break
