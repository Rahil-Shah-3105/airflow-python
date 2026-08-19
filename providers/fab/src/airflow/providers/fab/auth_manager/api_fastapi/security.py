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

from fastapi import Depends, HTTPException, status

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.core_api.security import get_user
import logging
log = logging.getLogger(__name__)


def requires_fab_custom_view(method: str, resource_name: str):
    log.debug(">>> Entering requires_fab_custom_view(method=%s,resource_name=%s)", method, resource_name)
    def _check(user=Depends(get_user)):
        log.debug(">>> Entering _check(user=%s)", user)
        if not get_auth_manager().is_authorized_custom_view(
            method=method, resource_name=resource_name, user=user
        ):
            log.debug("_check(user=%s): method → %s", user, method)
            log.debug("<<< Exiting _check(user=%s)", user)
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Forbidden")

    return _check
