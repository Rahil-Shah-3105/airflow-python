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

import logging
import os
import tempfile
import weakref
from itertools import islice
from typing import IO, TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.typing_compat import Self
    from airflow.utils.log.file_task_handler import (
        LogHandlerOutputStream,
        StructuredLogMessage,
        StructuredLogStream,
    )

logger = logging.getLogger(__name__)


def _safe_remove(path: str) -> None:
    """
    Remove path, swallowing missing-file errors and logging others.

    Module-level rather than a method so weakref.finalize can hold it
    without retaining a strong reference to the owning accumulator (which
    would defeat the backstop).
    """
    logger.debug(">>> Entering _safe_remove(path=%s)", path)
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        logger.warning("LogStreamAccumulator: could not remove temp file %s: %s", path, exc)
        logger.debug("<<< Exiting _safe_remove(path=%s)", path)


class LogStreamAccumulator:
    """
    Memory-efficient log stream accumulator that tracks the total number of lines while preserving the original stream.

    This class captures logs from a stream and stores them in a buffer, flushing them to disk when the buffer
    exceeds a specified threshold. This approach optimizes memory usage while handling large log streams.

    Usage:

    .. code-block:: python

        with LogStreamAccumulator(stream, threshold) as log_accumulator:
            # Get total number of lines captured
            total_lines = log_accumulator.get_total_lines()

            # Retrieve the original stream of logs
            for log in log_accumulator.get_stream():
                print(log)
    """

    def __init__(
        self,
        stream: LogHandlerOutputStream,
        threshold: int,
    ) -> None:
        """
        Initialize the LogStreamAccumulator.

        Args:
            stream: The input log stream to capture and count.
            threshold: Maximum number of lines to keep in memory before flushing to disk.
        """
        self._stream = stream
        self._threshold = threshold
        self._buffer: list[StructuredLogMessage] = []
        self._disk_lines: int = 0
        self._tmpfile: IO[str] | None = None
        self._stream_accessed: bool = False
        self._finalizer: weakref.finalize | None = None

    def _flush_buffer_to_disk(self) -> None:
        """Flush the buffer contents to a temporary file on disk."""
        logger.debug(">>> Entering _flush_buffer_to_disk()")
        if self._tmpfile is None:
            self._tmpfile = tempfile.NamedTemporaryFile(delete=False, mode="w+", encoding="utf-8")
            logger.debug("_flush_buffer_to_disk(): self._tmpfile → %s", self._tmpfile)
            # Backstop: guarantee the spill file is removed when this accumulator
            # is garbage-collected, even if the caller abandons the stream
            # generator (e.g. client disconnect on a StreamingResponse).
            self._finalizer = weakref.finalize(self, _safe_remove, self._tmpfile.name)
            logger.debug("_flush_buffer_to_disk(): self._finalizer → %s", self._finalizer)

        self._disk_lines += len(self._buffer)
        import time; __log_start = time.time()
        self._tmpfile.writelines(f"{log.model_dump_json()}\n" for log in self._buffer)
        self._tmpfile.flush()
        logger.info("_flush_buffer_to_disk()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
        self._buffer.clear()
        logger.debug("<<< Exiting _flush_buffer_to_disk()")

    def _capture(self) -> None:
        """Capture logs from the stream into the buffer, flushing to disk when threshold is reached."""
        logger.debug(">>> Entering _capture()")
        while True:
            # `islice` will try to get up to `self._threshold` lines from the stream.
            self._buffer.extend(islice(self._stream, self._threshold))
            # If there are no more lines to capture, exit the loop.
            if len(self._buffer) < self._threshold:
                break
            self._flush_buffer_to_disk()
            logger.debug("<<< Exiting _capture()")

    def _cleanup(self) -> None:
        """Release the temp file and detach the finalizer; safe to call repeatedly."""
        logger.debug(">>> Entering _cleanup()")
        self._buffer.clear()
        if self._tmpfile is not None:
            path = self._tmpfile.name
            logger.debug("_cleanup(self=%s): path → %s", self, path)
            self._tmpfile.close()
            _safe_remove(path)
            self._tmpfile = None
            logger.debug("_cleanup(self=%s): self._tmpfile → %s", self, self._tmpfile)
        if self._finalizer is not None:
            self._finalizer.detach()
            logger.debug("<<< Exiting _cleanup()")
            self._finalizer = None
            logger.debug("_cleanup(self=%s): self._finalizer → %s", self, self._finalizer)

    @property
    def total_lines(self) -> int:
        """
        Return the total number of lines captured from the stream.

        Returns:
            The sum of lines stored in the buffer and lines written to disk.
        """
        logger.debug(">>> Entering total_lines()")
        logger.debug("<<< Exiting total_lines()")
        return self._disk_lines + len(self._buffer)

    @property
    def stream(self) -> StructuredLogStream:
        """
        Return the original stream of logs and clean up resources.

        Important: This method automatically cleans up resources after all logs have been yielded.
        Make sure to fully consume the returned generator to ensure proper cleanup.

        Returns:
            A stream of the captured log messages.
        """
        logger.debug(">>> Entering stream()")
        self._stream_accessed = True
        logger.debug("stream(self=%s): self._stream_accessed → %s", self, self._stream_accessed)
        logger.debug("<<< Exiting stream()")
        return self._iter_stream()

    def _iter_stream(self) -> StructuredLogStream:
        logger.debug(">>> Entering _iter_stream()")
        try:
            if not self._tmpfile:
                # if no temporary file was created, return from the buffer
                yield from self._buffer
            else:
                # avoid circular import
                from airflow.utils.log.file_task_handler import StructuredLogMessage

                with open(self._tmpfile.name, encoding="utf-8") as f:
                    logger.error("Exception in _iter_stream()", exc_info=True)
                    yield from (StructuredLogMessage.model_validate_json(line.strip()) for line in f)
                # yield the remaining buffer
                yield from self._buffer
        finally:
            # Ensure cleanup after yielding
            self._cleanup()
            logger.debug("<<< Exiting _iter_stream()")

    def __enter__(self) -> Self:
        """
        Context manager entry point that initiates log capture.

        Returns:
            Self instance for use in context manager.
        """
        logger.debug(">>> Entering __enter__()")
        self._capture()
        logger.debug("<<< Exiting __enter__()")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """
        Context manager exit.

        Cleans up immediately when an exception is propagating, or when the
        caller never accessed .stream (so no generator exists to run the
        deferred finally block). When the caller did access .stream,
        cleanup is left to the generator's finally (happy path) with
        weakref.finalize as a backstop if the generator is abandoned.
        """
        logger.debug(">>> Entering __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)
        if exc_type is not None or not self._stream_accessed:
            logger.debug("<<< Exiting __exit__(exc_type=%s,exc_val=%s,exc_tb=%s)", exc_type, exc_val, exc_tb)
            self._cleanup()
