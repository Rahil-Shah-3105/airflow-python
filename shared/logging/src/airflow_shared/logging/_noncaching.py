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

import os
from typing import BinaryIO, TextIO, TypeVar
import logging
log = logging.getLogger(__name__)

from airflow.logging.remote import RemoteLogIO
__all__ = [
    "make_file_io_non_caching",
]

_IO = TypeVar("_IO", TextIO, BinaryIO)


def make_file_io_non_caching(io: _IO) -> _IO:
    log.debug(">>> Entering make_file_io_non_caching(io=%s)", io)
    try:
        fd = io.fileno()
        log.debug("make_file_io_non_caching(io=%s): fd → %s", io, fd)
        # posix_fadvise / POSIX_FADV_DONTNEED are Linux-only; ignored on other platforms at runtime.
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)  # type: ignore[attr-defined,unused-ignore]
    except Exception:
        log.error("Exception in make_file_io_non_caching(io=%s)", io, exc_info=True)
        # in case either file descriptor cannot be retrieved or fadvise is not available
        # we should simply return the wrapper retrieved by FileHandler's open method
        # the advice to the kernel is just an advice and if we cannot give it, we won't
        pass
    log.debug("<<< Exiting make_file_io_non_caching(io=%s)", io)
    return io
