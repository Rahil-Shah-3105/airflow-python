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

from airflow.providers.fab.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_2_PLUS

log = logging.getLogger(__name__)


def init_appbuilder_views(app):
    """Initialize Web UI views."""
    log.debug(">>> Entering init_appbuilder_views(app=%s)", app)
    from airflow.models import import_all_models
    from airflow.providers.fab.www import views

    import_all_models()

    appbuilder = app.appbuilder
    log.debug("init_appbuilder_views(app=%s): appbuilder → %s", app, appbuilder)

    # Remove the session from scoped_session registry to avoid
    # reusing a session with a disconnected connection
    appbuilder.session.remove()
    appbuilder.add_view_no_menu(views.FabIndexView())
    log.debug("<<< Exiting init_appbuilder_views(app=%s)", app)


def init_plugins(app):
    """Integrate Flask and FAB with plugins."""
    log.debug(">>> Entering init_plugins(app=%s)", app)
    from airflow import plugins_manager

    if AIRFLOW_V_3_2_PLUS:
        blueprints, appbuilder_views, appbuilder_menu_links = plugins_manager.get_flask_plugins()
    else:
        plugins_manager.initialize_flask_plugins()  # type: ignore
        blueprints = plugins_manager.flask_blueprints  # type: ignore
        log.debug("init_plugins(app=%s): blueprints → %s", app, blueprints)
        appbuilder_views = plugins_manager.flask_appbuilder_views  # type: ignore
        log.debug("init_plugins(app=%s): appbuilder_views → %s", app, appbuilder_views)
        appbuilder_menu_links = plugins_manager.flask_appbuilder_menu_links  # type: ignore
        log.debug("init_plugins(app=%s): appbuilder_menu_links → %s", app, appbuilder_menu_links)

    appbuilder = app.appbuilder
    log.debug("init_plugins(app=%s): appbuilder → %s", app, appbuilder)

    for view in appbuilder_views:
        name = view.get("name")
        log.debug("init_plugins(app=%s): name → %s", app, name)
        if name:
            filtered_view_kwargs = {k: v for k, v in view.items() if k not in ["view"]}
            log.debug("init_plugins(app=%s): filtered_view_kwargs → %s", app, filtered_view_kwargs)
            log.debug("Adding view %s with menu", name)
            baseview = view.get("view")
            log.debug("init_plugins(app=%s): baseview → %s", app, baseview)
            if baseview:
                appbuilder.add_view(baseview, **filtered_view_kwargs)
            else:
                log.error("'view' key is missing for the named view: %s", name)
        else:
            # if 'name' key is missing, intent is to add view without menu
            log.debug("Adding view %s without menu", str(type(view["view"])))
            appbuilder.add_view_no_menu(view["view"])

    # Since Airflow 3.1 flask_appbuilder_menu_links are added to the Airflow 3 UI
    # navbar..
    if not AIRFLOW_V_3_1_PLUS:
        for menu_link in sorted(appbuilder_menu_links, key=lambda x: (x.get("category", ""), x["name"])):
            log.debug("Adding menu link %s to %s", menu_link["name"], menu_link["href"])
            appbuilder.add_link(**menu_link)

    for blue_print in blueprints:
        log.debug("Adding blueprint %s:%s", blue_print["name"], blue_print["blueprint"].import_name)
        app.register_blueprint(blue_print["blueprint"])
        log.debug("<<< Exiting init_plugins(app=%s)", app)


def init_error_handlers(app):
    """Add custom errors handlers."""
    log.debug(">>> Entering init_error_handlers(app=%s)", app)
    from airflow.providers.fab.www import views

    app.register_error_handler(500, views.show_traceback)
    log.debug("<<< Exiting init_error_handlers(app=%s)", app)
    app.register_error_handler(404, views.not_found)
