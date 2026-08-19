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

import sqlalchemy as sa
from alembic import context
from lazy_object_proxy import Proxy
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

######################################
# Note about this module:
#
# It loads the specific type dynamically at runtime. For IDE/typing support
# there is an associated db_types.pyi. If you add a new type in here, add a
# simple version in there too.
######################################


def _mssql_TIMESTAMP():
    autoapi_log.debug(">>> Entering _mssql_TIMESTAMP()")
    from sqlalchemy.dialects import mssql

    class DATETIME2(mssql.DATETIME2):
        autoapi_log.debug("<<< Exiting _mssql_TIMESTAMP()")
        def __init__(self, *args, precision=6, **kwargs):
            super().__init__(*args, precision=precision, **kwargs)
            autoapi_log.debug(">>> Entering __init__(precision=%s)", precision)
            autoapi_log.debug(">>> Entering __init__(fsp=%s,timezone=%s)", fsp, timezone)
            autoapi_log.debug("<<< Exiting __init__(fsp=%s,timezone=%s)", fsp, timezone)

    return DATETIME2


def _mysql_TIMESTAMP():
    autoapi_log.debug(">>> Entering _mysql_TIMESTAMP()")
    from sqlalchemy.dialects import mysql

    class TIMESTAMP(mysql.TIMESTAMP):
        autoapi_log.debug("<<< Exiting _mysql_TIMESTAMP()")
        def __init__(self, *args, fsp=6, timezone=True, **kwargs):
            super().__init__(*args, fsp=fsp, timezone=timezone, **kwargs)
            autoapi_log.debug(">>> Entering __init__(timezone=%s)", timezone)
            autoapi_log.debug("<<< Exiting __init__(timezone=%s)", timezone)

    return TIMESTAMP


def _sa_TIMESTAMP():
    autoapi_log.debug(">>> Entering _sa_TIMESTAMP()")
    class TIMESTAMP(sa.TIMESTAMP):
        def __init__(self, *args, timezone=True, **kwargs):
            super().__init__(*args, timezone=timezone, **kwargs)

    return TIMESTAMP


def _sa_StringID():
    autoapi_log.debug(">>> Entering _sa_StringID()")
    from airflow.models.base import StringID

    autoapi_log.debug("<<< Exiting _sa_StringID()")
    return StringID


def __getattr__(name):
    autoapi_log.debug(">>> Entering __getattr__(name=%s)", name)
    if name in ["TIMESTAMP", "StringID"]:
        autoapi_log.debug("<<< Exiting __getattr__(name=%s)", name)

        def lazy_load():
            autoapi_log.debug(">>> Entering lazy_load()")
            autoapi_log.debug("lazy_load(): dialect → %s", dialect)
            dialect = context.get_bind().dialect.name
            module = globals()

            autoapi_log.debug("lazy_load(): module → %s", module)
            # Lookup the type based on the dialect specific type, or fallback to the generic type
            type_ = module.get(f"_{dialect}_{name}", None) or module.get(f"_sa_{name}")
            autoapi_log.debug("lazy_load(): type_ → %s", type_)
            val = module[name] = type_()
            autoapi_log.debug("lazy_load(): val → %s", val)
            autoapi_log.debug("<<< Exiting lazy_load()")
            return val

        # Prior to v1.4 of our Helm chart we didn't correctly initialize the Migration environment, so
        # `context.get_bind()` would fail if called at the top level. To make it easier on migration writers
        # we make the returned objects lazy.
        return Proxy(lazy_load)

    raise AttributeError(f"module {__name__} has no attribute {name}")
