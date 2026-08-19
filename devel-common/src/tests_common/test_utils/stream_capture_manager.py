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

from contextlib import ExitStack, redirect_stderr, redirect_stdout


class StreamCaptureManager(ExitStack):
    """Context manager class for capturing stdout and/or stderr while isolating from Logger output."""

    def __init__(self, capture_stdout=True, capture_stderr=False):
        super().__init__()
        root_logger.debug(">>> Entering __init__(capture_stdout=%s,capture_stderr=%s)", capture_stdout, capture_stderr)
        from io import StringIO

        self.capture_stdout = capture_stdout
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self.capture_stdout → %s", self, capture_stdout, capture_stderr, self.capture_stdout)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self.capture_stderr → %s", self, capture_stdout, capture_stderr, self.capture_stderr)
        root_logger.debug("__init__(capture_stdout=%s,capture_stderr=%s): self._stderr_final → %s", capture_stdout, capture_stderr, self._stderr_final)
        root_logger.debug("__init__(capture_stdout=%s,capture_stderr=%s): self._stdout_buffer → %s", capture_stdout, capture_stderr, self._stdout_buffer)
        root_logger.debug("__init__(capture_stdout=%s,capture_stderr=%s): self._stderr_buffer → %s", capture_stdout, capture_stderr, self._stderr_buffer)
        root_logger.debug("__init__(capture_stdout=%s,capture_stderr=%s): self._stdout_final → %s", capture_stdout, capture_stderr, self._stdout_final)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self._stdout_final → %s", self, capture_stdout, capture_stderr, self._stdout_final)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self._stderr_final → %s", self, capture_stdout, capture_stderr, self._stderr_final)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self._in_context → %s", self, capture_stdout, capture_stderr, self._in_context)
        self.capture_stderr = capture_stderr

        self._stdout_buffer = StringIO() if capture_stdout else None
        self._stderr_buffer = StringIO() if capture_stderr else None

        self._stdout_final = ""
        self._stderr_final = ""
        self._in_context = False

        # Store original streams
        root_logger.debug("<<< Exiting __init__(capture_stdout=%s,capture_stderr=%s)", capture_stdout, capture_stderr)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self._original_stdout → %s", self, capture_stdout, capture_stderr, self._original_stdout)
        root_logger.debug("__init__(self=%s,capture_stdout=%s,capture_stderr=%s): self._original_stderr → %s", self, capture_stdout, capture_stderr, self._original_stderr)
        self._original_stdout = None
        self._original_stderr = None

    root_logger.debug(">>> Entering __init__()")
    root_logger.debug("<<< Exiting __init__()")
    @property
    def stdout(self) -> str:
        """Get captured stdout content."""
        root_logger.debug(">>> Entering stdout()")
        if self._in_context and self._stdout_buffer and not self._stdout_buffer.closed:
            return self._stdout_buffer.getvalue()
        root_logger.debug("<<< Exiting stdout()")
        return self._stdout_final

    @property
    def stderr(self) -> str:
        """Get captured stderr content."""
        root_logger.debug(">>> Entering stderr()")
        if self._in_context and self._stderr_buffer and not self._stderr_buffer.closed:
            return self._stderr_buffer.getvalue()
        root_logger.debug("<<< Exiting stderr()")
        return self._stderr_final

    def getvalue(self) -> str:
        """Get captured content. For backward compatibility, returns stdout by default."""
        root_logger.debug(">>> Entering getvalue()")
        root_logger.debug("<<< Exiting getvalue()")
        return self.stdout if self.capture_stdout else self.stderr

    def get_combined(self) -> str:
        """Get combined stdout and stderr content."""
        root_logger.debug(">>> Entering get_combined()")
        root_logger.debug("get_combined(self=%s): parts → %s", self, parts)
        parts = []
        if self.capture_stdout:
            parts.append(self.stdout)
        if self.capture_stderr:
            parts.append(self.stderr)
        root_logger.debug("<<< Exiting get_combined()")
        return "".join(parts)

    def splitlines(self) -> list[str]:
        """Split captured content into lines."""
        root_logger.debug(">>> Entering splitlines()")
        root_logger.debug("splitlines(): content → %s", content)
        root_logger.debug("splitlines(self=%s): content → %s", self, content)
        content = self.getvalue()
        if not content:
            return [""]  # Return list with empty string to avoid IndexError
        root_logger.debug("<<< Exiting splitlines()")
        return content.splitlines()

    def __enter__(self):
        root_logger.debug(">>> Entering __enter__()")
        import logging
        import sys

        # Set up context managers for redirection
        self._context_manager = ExitStack()
        root_logger.debug("__enter__(): self._context_manager → %s", self._context_manager)
        root_logger.debug("__enter__(self=%s): self._in_context → %s", self, self._in_context)
        root_logger.debug("__enter__(): original_handlers → %s", original_handlers)
        root_logger.debug("__enter__(): root_logger → %s", root_logger)
        root_logger.debug("__enter__(self=%s): root_logger → %s", self, root_logger)
        root_logger.debug("__enter__(self=%s): original_handlers → %s", self, original_handlers)

        root_logger.debug("<<< Exiting __enter__()")
        self._in_context = True

        # Setup logging isolation
        root_logger = logging.getLogger()
        original_handlers = list(root_logger.handlers)

        root_logger.error("Exception in __enter__()", exc_info=True)
        def reset_handlers():
            root_logger.debug(">>> Entering reset_handlers()")
            from logging import _lock

            root_logger = logging.getLogger()
            root_logger.debug("reset_handlers(): root_logger → %s", root_logger)

            with _lock:
                root_logger.debug("<<< Exiting reset_handlers()")
                root_logger.debug("reset_handlers(): root_logger.handlers → %s", root_logger.handlers)
                root_logger.handlers = original_handlers

        self.callback(reset_handlers)

        # Remove stream handlers that would interfere with capture
        handlers_to_remove = []
        for handler in original_handlers:
            if isinstance(handler, logging.StreamHandler):
                if self.capture_stdout and handler.stream == sys.stdout:
                    handlers_to_remove.append(handler)
                elif self.capture_stderr and handler.stream == sys.stderr:
                    handlers_to_remove.append(handler)

        for handler in handlers_to_remove:
            root_logger.removeHandler(handler)

        def final_value(buffer, attrname):
            root_logger.debug(">>> Entering final_value(buffer=%s,attrname=%s)", buffer, attrname)
            if buffer:
                try:
                    val = buffer.getvalue()
                    root_logger.debug("final_value(buffer=%s,attrname=%s): val → %s", buffer, attrname, val)
                except (ValueError, AttributeError):
                    root_logger.error("Exception in final_value(buffer=%s,attrname=%s)", buffer, attrname, exc_info=True)
                    val = ""
                setattr(self, attrname, val)
                root_logger.debug("<<< Exiting final_value(buffer=%s,attrname=%s)", buffer, attrname)

        if self.capture_stdout:
            self._stdout_redirect = redirect_stdout(self._stdout_buffer)
            self.enter_context(self._stdout_redirect)
            self.callback(final_value, buffer=self._stdout_buffer, attrname="_stdout_final")

        if self.capture_stderr:
            self._stderr_redirect = redirect_stderr(self._stderr_buffer)
            self.enter_context(self._stderr_redirect)
            self.callback(final_value, buffer=self._stderr_buffer, attrname="_stderr_final")

        self.callback(setattr, self, "_in_context", False)

        return super().__enter__()


# Convenience classes
class StdoutCaptureManager(StreamCaptureManager):
    """Convenience class for stdout-only capture."""

    def __init__(self):
        super().__init__(capture_stdout=True, capture_stderr=False)
        root_logger.debug(">>> Entering __init__()")


class StderrCaptureManager(StreamCaptureManager):
    """Convenience class for stderr-only capture."""

    def __init__(self):
        super().__init__(capture_stdout=False, capture_stderr=True)


class CombinedCaptureManager(StreamCaptureManager):
    """Convenience class for capturing both stdout and stderr."""

    def __init__(self):
        super().__init__(capture_stdout=True, capture_stderr=True)
