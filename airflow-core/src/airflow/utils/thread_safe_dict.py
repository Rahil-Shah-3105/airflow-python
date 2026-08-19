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

import threading
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


class ThreadSafeDict:
    """Dictionary that uses a lock during operations, to ensure thread safety."""

    def __init__(self):
        autoapi_log.debug(">>> Entering __init__()")
        autoapi_log.debug("__init__(self=%s): self.sync_dict → %s", self, self.sync_dict)
        autoapi_log.debug("__init__(): self.thread_lock → %s", self.thread_lock)
        self.sync_dict = {}
        self.thread_lock = threading.Lock()
        autoapi_log.debug("<<< Exiting __init__()")

    def set(self, key, value):
        autoapi_log.debug(">>> Entering set(key=%s,value=%s)", key, value)
        with self.thread_lock:
            autoapi_log.error("Exception in set(key=%s,value=%s)", key, value, exc_info=True)
            self.sync_dict[key] = value
            autoapi_log.debug("<<< Exiting set(key=%s,value=%s)", key, value)

    def get(self, key):
        autoapi_log.debug(">>> Entering get(key=%s)", key)
        with self.thread_lock:
            autoapi_log.error("Exception in get(key=%s)", key, exc_info=True)
            autoapi_log.debug("<<< Exiting get(key=%s)", key)
            return self.sync_dict.get(key)

    def delete(self, key):
        autoapi_log.debug(">>> Entering delete(key=%s)", key)
        with self.thread_lock:
            autoapi_log.error("Exception in delete(key=%s)", key, exc_info=True)
            if key in self.sync_dict:
                del self.sync_dict[key]
                autoapi_log.debug("<<< Exiting delete(key=%s)", key)

    def clear(self):
        autoapi_log.debug(">>> Entering clear()")
        with self.thread_lock:
            autoapi_log.error("Exception in clear()", exc_info=True)
            self.sync_dict.clear()
            autoapi_log.debug("<<< Exiting clear()")

    def get_all(self):
        autoapi_log.debug(">>> Entering get_all()")
        with self.thread_lock:
            autoapi_log.error("Exception in get_all()", exc_info=True)
            # Return a copy to avoid exposing the internal dictionary.
            autoapi_log.debug("<<< Exiting get_all()")
            return self.sync_dict.copy()
