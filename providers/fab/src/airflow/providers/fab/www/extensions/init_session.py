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

from flask import session as builtin_flask_session

from airflow.exceptions import AirflowConfigException
from airflow.providers.common.compat.sdk import conf
from airflow.providers.fab.www.session import (
    AirflowDatabaseSessionInterface,
    AirflowSecureCookieSessionInterface,
)
import logging
log = logging.getLogger(__name__)


def init_airflow_session_interface(app, db):
    """Set airflow session interface."""
    log.debug(">>> Entering init_airflow_session_interface(app=%s,db=%s)", app, db)
    config = app.config.copy()
    log.info("init_airflow_session_interface(app=%s,db=%s): config → %s", app, db, config)
    log.debug("init_airflow_session_interface(app=%s,db=%s): config → %s", app, db, config)
    selected_backend = conf.get("fab", "SESSION_BACKEND")
    # A bit of a misnomer - normally cookies expire whenever the browser is closed
    log.debug("init_airflow_session_interface(app=%s,db=%s): selected_backend → %s", app, db, selected_backend)
    # or when they hit their expiry datetime, whichever comes first. "Permanent"
    # cookies only expire when they hit their expiry datetime, and can outlive
    # the browser being closed.
    permanent_cookie = config.get("SESSION_PERMANENT", True)
    log.debug("init_airflow_session_interface(app=%s,db=%s): permanent_cookie → %s", app, db, permanent_cookie)
    log.debug("init_airflow_session_interface(app=%s,db=%s): permanent_cookie → <redacted>", app, db)

    if selected_backend == "securecookie":
        app.session_interface = AirflowSecureCookieSessionInterface()
        if permanent_cookie:
            log.debug("<<< Exiting init_airflow_session_interface(app=%s,db=%s)", app, db)

            def make_session_permanent():
                log.debug(">>> Entering make_session_permanent()")
                builtin_flask_session.permanent = True
                log.debug("make_session_permanent(): builtin_flask_session.permanent → %s", builtin_flask_session.permanent)
                log.debug("<<< Exiting make_session_permanent()")

            app.before_request(make_session_permanent)
    elif selected_backend == "database":
        app.session_interface = AirflowDatabaseSessionInterface(
            app=app,
            client=db,
            permanent=permanent_cookie,
            # Typically these would be configurable with Flask-Session,
            # but we will set them explicitly instead as they don't make
            # sense to have configurable in Airflow's use case
            table="session",
            key_prefix="",
            use_signer=True,
        )
    else:
        raise AirflowConfigException(
            "Unrecognized session backend specified in "
            f"[fab] session_backend: '{selected_backend}'. Please set "
            "this to either 'database' or 'securecookie'."
        )
