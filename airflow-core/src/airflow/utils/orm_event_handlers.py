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
import time
import traceback
from uuid import uuid4

from sqlalchemy import event, exc
from sqlalchemy.orm import Mapper

from airflow.configuration import conf

log = logging.getLogger(__name__)


def setup_event_handlers(engine):
    """Setups event handlers."""
    log.debug(">>> Entering setup_event_handlers(engine=%s)", engine)
    from airflow.models import import_all_models

    event.listen(Mapper, "before_configured", import_all_models, once=True)
    log.info("setup_event_handlers(engine)=%s: query operation took %s ms", engine, int((time.time() - __log_start) * 1000))

    @event.listens_for(engine, "connect")
    def connect(dbapi_connection, connection_record):
        log.debug(">>> Entering connect(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)
        log.debug("<<< Exiting connect(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)
        connection_record.info["pid"] = os.getpid()

    if engine.dialect.name == "sqlite":

        @event.listens_for(engine, "connect")
        def set_sqlite_pragma(dbapi_connection, connection_record):
            log.debug(">>> Entering set_sqlite_pragma(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)
            import time; __log_start = time.time()
            cursor = dbapi_connection.cursor()
            log.debug("set_sqlite_pragma(dbapi_connection=%s,connection_record=%s): cursor → %s", dbapi_connection, connection_record, cursor)
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
            log.info("set_sqlite_pragma(dbapi_connection,connection_record)=%s,%s: query operation took %s ms", dbapi_connection, connection_record, int((time.time() - __log_start) * 1000))
            cursor.close()
            dbapi_connection.create_function("uuid4", 0, lambda: str(uuid4()))
            log.debug("<<< Exiting set_sqlite_pragma(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)

    # this ensures coherence in mysql when storing datetimes (not required for postgres)
    if engine.dialect.name == "mysql":

        @event.listens_for(engine, "connect")
        def set_mysql_timezone(dbapi_connection, connection_record):
            log.debug(">>> Entering set_mysql_timezone(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)
            import time; __log_start = time.time()
            cursor = dbapi_connection.cursor()
            log.debug("set_mysql_timezone(dbapi_connection=%s,connection_record=%s): cursor → %s", dbapi_connection, connection_record, cursor)
            log.info("set_mysql_timezone(dbapi_connection,connection_record)=%s,%s: query operation took %s ms", dbapi_connection, connection_record, int((time.time() - __log_start) * 1000))
            cursor.execute("SET time_zone = '+00:00'")
            log.debug("<<< Exiting set_mysql_timezone(dbapi_connection=%s,connection_record=%s)", dbapi_connection, connection_record)
            cursor.close()

    @event.listens_for(engine, "checkout")
    def checkout(dbapi_connection, connection_record, connection_proxy):
        log.debug(">>> Entering checkout(dbapi_connection=%s,connection_record=%s,connection_proxy=%s)", dbapi_connection, connection_record, connection_proxy)
        pid = os.getpid()
        log.debug("checkout(dbapi_connection=%s,connection_record=%s,connection_proxy=%s): pid → %s", dbapi_connection, connection_record, connection_proxy, pid)
        if connection_record.info["pid"] != pid:
            connection_record.connection = connection_proxy.connection = None
            log.debug("checkout(dbapi_connection=%s,connection_record=%s,connection_proxy=%s): connection_record.connection → %s", dbapi_connection, connection_record, connection_proxy, connection_record.connection)
            raise exc.DisconnectionError(
                f"Connection record belongs to pid {connection_record.info['pid']}, "
                f"attempting to check out in pid {pid}"
            )
            log.debug("<<< Exiting checkout(dbapi_connection=%s,connection_record=%s,connection_proxy=%s)", dbapi_connection, connection_record, connection_proxy)

    if conf.getboolean("debug", "sqlalchemy_stats", fallback=False):

        @event.listens_for(engine, "before_cursor_execute")
        def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
            log.debug(">>> Entering before_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s)", conn, cursor, statement, parameters, context, executemany)
            log.debug("before_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s): info → %s", conn, cursor, statement, parameters, context, executemany, info)
            conn.info.setdefault("query_start_time", []).append(time.perf_counter())
            log.debug("<<< Exiting before_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s)", conn, cursor, statement, parameters, context, executemany)

        @event.listens_for(engine, "after_cursor_execute")
        def after_cursor_execute(conn, cursor, statement, parameters, context, executemany):
            log.debug(">>> Entering after_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s)", conn, cursor, statement, parameters, context, executemany)
            total = time.perf_counter() - conn.info["query_start_time"].pop()
            log.debug("after_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s): total → %s", conn, cursor, statement, parameters, context, executemany, total)
            file_name = [
                f"'{f.name}':{f.filename}:{f.lineno}"
                for f in traceback.extract_stack()
                if "sqlalchemy" not in f.filename
            ][-1]
            stack = [f for f in traceback.extract_stack() if "sqlalchemy" not in f.filename]
            log.debug("after_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s): file_name → %s", conn, cursor, statement, parameters, context, executemany, file_name)
            log.debug("after_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s): stack → %s", conn, cursor, statement, parameters, context, executemany, stack)
            stack_info = ">".join([f"{f.filename.rpartition('/')[-1]}:{f.name}" for f in stack][-3:])
            conn.info.setdefault("query_start_time", []).append(time.monotonic())
            log.info(
                "@SQLALCHEMY %s |$ %s |$ %s |$  %s ",
                total,
                file_name,
                stack_info,
                statement.replace("\n", " "),
            log.debug("<<< Exiting after_cursor_execute(conn=%s,cursor=%s,statement=%s,parameters=%s,context=%s,executemany=%s)", conn, cursor, statement, parameters, context, executemany)
            )
