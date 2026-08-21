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

# mypy: disable-error-code=var-annotated
from __future__ import annotations

import logging
import threading
from functools import reduce
from typing import TYPE_CHECKING

from flask import Blueprint, current_app, url_for
from flask_appbuilder import __version__
from flask_appbuilder.babel.manager import BabelManager
from flask_appbuilder.const import (
    LOGMSG_ERR_FAB_ADD_PERMISSION_MENU,
    LOGMSG_ERR_FAB_ADD_PERMISSION_VIEW,
    LOGMSG_ERR_FAB_ADDON_IMPORT,
    LOGMSG_ERR_FAB_ADDON_PROCESS,
    LOGMSG_INF_FAB_ADD_VIEW,
    LOGMSG_INF_FAB_ADDON_ADDED,
    LOGMSG_WAR_FAB_VIEW_EXISTS,
)
from flask_appbuilder.filters import TemplateFilters
from flask_appbuilder.menu import Menu
from flask_appbuilder.views import IndexView, UtilView

from airflow import settings
from airflow.api_fastapi.app import create_auth_manager, get_auth_manager
from airflow.providers.common.compat.sdk import conf
from airflow.providers.fab.www.security_manager import AirflowSecurityManagerV2
from airflow.providers.fab.www.views import FabIndexView, redirect

if TYPE_CHECKING:
    from flask import Flask
    from flask_appbuilder import BaseView
    from flask_appbuilder.security.manager import BaseSecurityManager
    from sqlalchemy.orm import Session
    from sqlalchemy.orm.scoping import scoped_session


# This product contains a modified portion of 'Flask App Builder' developed by Daniel Vaz Gaspar.
# (https://github.com/dpgaspar/Flask-AppBuilder).
# Copyright 2013, Daniel Vaz Gaspar
# This module contains code imported from FlaskAppbuilder, so lets use _its_ logger name
log = logging.getLogger("flask_appbuilder.base")

_init_app_lock = threading.Lock()


def dynamic_class_import(class_path):
    """
    Will dynamically import a class from a string path.

    :param class_path: string with class path
    :return: class
    """
    log.debug(">>> Entering dynamic_class_import(class_path=%s)", class_path)
    # Split first occurrence of path
    try:
        tmp = class_path.split(".")
        log.debug("dynamic_class_import(class_path=%s): tmp → %s", class_path, tmp)
        module_path = ".".join(tmp[0:-1])
        log.debug("dynamic_class_import(class_path=%s): module_path → %s", class_path, module_path)
        package = __import__(module_path)
        log.debug("dynamic_class_import(class_path=%s): package → %s", class_path, package)
        log.debug("<<< Exiting dynamic_class_import(class_path=%s)", class_path)
        return reduce(getattr, tmp[1:], package)
    except Exception as e:
        log.exception(e)
        log.error(LOGMSG_ERR_FAB_ADDON_IMPORT, class_path, e)


class AirflowAppBuilder:
    """This is the base class for all the framework."""

    baseviews: list[BaseView | Session] = []
    # Database Session
    session = None
    # Security Manager Class
    sm: BaseSecurityManager
    # Babel Manager Class
    bm = None
    # dict with addon name has key and instantiated class has value
    addon_managers: dict
    # temporary list that hold addon_managers config key
    _addon_managers: list

    menu = None
    indexview = None

    static_folder = None
    static_url_path = None

    template_filters = None

    def __init__(
        self,
        app=None,
        session: scoped_session | None = None,
        menu=None,
        indexview=None,
        base_template="airflow/main.html",
        static_folder="static/appbuilder",
        static_url_path="/appbuilder",
        enable_plugins: bool = False,
    ):
        """
        App-builder constructor.

        :param app:
            The flask app object
        :param session:
            The SQLAlchemy session object
        :param menu:
            optional, a previous constructed menu
        :param indexview:
            optional, your customized indexview
        :param static_folder:
            optional, your override for the global static folder
        :param static_url_path:
            optional, your override for the global static url path
        :param enable_plugins:
            optional, whether plugins are enabled for this app. AirflowAppBuilder from FAB provider can be
            instantiated in two modes:
             - Plugins enabled. The Flask application is responsible to execute Airflow 2 plugins.
               This application is only running if there are Airflow 2 plugins defined as part of the Airflow
               environment
             - Plugins disabled. The Flask application is responsible to execute the FAB auth manager login
               process. This application is only running if FAB auth manager is the auth manager configured
               in the Airflow environment
        """
        from airflow.providers_manager import ProvidersManager

        providers_manager = ProvidersManager()
        providers_manager.initialize_providers_configuration()
        self.baseviews = []
        self._addon_managers = []
        self.addon_managers = {}
        self.menu = menu
        self.base_template = base_template
        self.indexview = indexview
        self.static_folder = static_folder
        self.static_url_path = static_url_path
        self.enable_plugins = enable_plugins
        self.update_perms = conf.getboolean("fab", "UPDATE_FAB_PERMS")
        self.auth_rate_limited = conf.getboolean("fab", "AUTH_RATE_LIMITED")
        self.auth_rate_limit = conf.get("fab", "AUTH_RATE_LIMIT")
        if app is not None:
            self.init_app(app, session)

    def init_app(self, app, session):
        """
        Will initialize the Flask app, supporting the app factory pattern.

        :param app:
        :param session: The SQLAlchemy session
        """
        log.debug(">>> Entering init_app(app=%s,session=%s)", app, session)
        from airflow.providers.fab.www.utils import get_fab_auth_manager

        log.info("Initializing AppBuilder")
        app.config.setdefault("APP_NAME", "F.A.B.")
        log.info("init_app(self=%s,app=%s,session=%s): config → %s", self, app, session, config)
        app.config.setdefault("APP_THEME", "")
        app.config.setdefault("APP_ICON", "")
        app.config.setdefault("LANGUAGES", {"en": {"flag": "gb", "name": "English"}})
        app.config.setdefault("ADDON_MANAGERS", [])
        app.config.setdefault("RATELIMIT_ENABLED", self.auth_rate_limited)
        app.config.setdefault("FAB_BASE_TEMPLATE", self.base_template)
        app.config.setdefault("FAB_STATIC_FOLDER", self.static_folder)
        app.config.setdefault("FAB_STATIC_URL_PATH", self.static_url_path)
        app.config.setdefault("AUTH_RATE_LIMITED", self.auth_rate_limited)
        app.config.setdefault("AUTH_RATE_LIMIT", self.auth_rate_limit)

        self.base_template = app.config.get("FAB_BASE_TEMPLATE", self.base_template)
        log.debug("init_app(app=%s,session=%s): self.base_template → %s", app, session, self.base_template)
        self.static_folder = app.config.get("FAB_STATIC_FOLDER", self.static_folder)
        log.debug("init_app(app=%s,session=%s): self.static_folder → %s", app, session, self.static_folder)
        self.static_url_path = app.config.get("FAB_STATIC_URL_PATH", self.static_url_path)
        log.debug("init_app(app=%s,session=%s): self.static_url_path → %s", app, session, self.static_url_path)
        _index_view = app.config.get("FAB_INDEX_VIEW", None)
        log.debug("init_app(self=%s,app=%s,session=%s): _index_view → %s", self, app, session, _index_view)
        log.debug("init_app(app=%s,session=%s): _index_view → %s", app, session, _index_view)
        if _index_view is not None:
            self.indexview = dynamic_class_import(_index_view)
        elif not self.enable_plugins:
            self.indexview = FabIndexView
            log.debug("init_app(self=%s,app=%s,session=%s): self.indexview → %s", self, app, session, self.indexview)
            log.debug("init_app(app=%s,session=%s): _menu → %s", app, session, _menu)
        else:
            self.indexview = IndexView
        _menu = app.config.get("FAB_MENU", None)
        log.debug("init_app(self=%s,app=%s,session=%s): _menu → %s", self, app, session, _menu)
        log.debug("init_app(app=%s,session=%s): auth_manager → %s", app, session, auth_manager)
        log.debug("init_app(app=%s,session=%s): self.menu → %s", app, session, self.menu)
        log.debug("init_app(app=%s,session=%s): self._addon_managers → %s", app, session, self._addon_managers)
        if _menu is not None:
            self.menu = dynamic_class_import(_menu)
        else:
            self.menu = self.menu or Menu()
        self._addon_managers = app.config["ADDON_MANAGERS"]
        log.debug("init_app(self=%s,app=%s,session=%s): self._addon_managers → %s", self, app, session, self._addon_managers)
        self.session = session
        log.debug("init_app(self=%s,app=%s,session=%s): self.session → %s", self, app, session, self.session)
        try:
            auth_manager = get_fab_auth_manager()
            log.debug("init_app(self=%s,app=%s,session=%s): auth_manager → %s", self, app, session, auth_manager)
        except RuntimeError:
            log.error("Exception in init_app(app=%s,session=%s)", app, session, exc_info=True)
            auth_manager = create_auth_manager()
        with _init_app_lock:
            auth_manager.appbuilder = self
            log.debug("init_app(self=%s,app=%s,session=%s): auth_manager.appbuilder → %s", self, app, session, auth_manager.appbuilder)
            # Invalidate cached security_manager so it binds to the current Flask app.
            if "security_manager" in auth_manager.__dict__:
                del auth_manager.__dict__["security_manager"]
            if hasattr(auth_manager, "init_flask_resources"):
                auth_manager.init_flask_resources()
            if hasattr(auth_manager, "security_manager"):
                self.sm = auth_manager.security_manager
                log.debug("init_app(self=%s,app=%s,session=%s): self.sm → %s", self, app, session, self.sm)
                log.debug("init_app(app=%s,session=%s): self.sm → %s", app, session, self.sm)
            else:
                self.sm = AirflowSecurityManagerV2(self)
            self.bm = BabelManager(self)
            log.debug("init_app(app=%s,session=%s): self.bm → %s", app, session, self.bm)
            self._add_global_static()
            self._add_global_filters()
            app.before_request(self.sm.before_request)
            self._add_admin_views()
            self._add_addon_views()
        self._init_extension(app)
        self._swap_url_filter()
        log.debug("<<< Exiting init_app(app=%s,session=%s)", app, session)

    def _swap_url_filter(self):
        """Use our url filtering util function so there is consistency between FAB and Airflow routes."""
        log.debug(">>> Entering _swap_url_filter()")
        from flask_appbuilder.security import views as fab_sec_views

        from airflow.providers.fab.www.views import get_safe_url

        log.debug("<<< Exiting _swap_url_filter()")
        fab_sec_views.get_safe_redirect = get_safe_url
        log.debug("_swap_url_filter(self=%s): fab_sec_views.get_safe_redirect → %s", self, fab_sec_views.get_safe_redirect)
        fab_sec_views.redirect = redirect
        log.debug("_swap_url_filter(self=%s): fab_sec_views.redirect → %s", self, fab_sec_views.redirect)

    def _init_extension(self, app):
        log.debug(">>> Entering _init_extension(app=%s)", app)
        app.appbuilder = self
        log.debug("_init_extension(self=%s,app=%s): app.appbuilder → %s", self, app, app.appbuilder)
        if not hasattr(app, "extensions"):
            app.extensions = {}
            log.debug("_init_extension(self=%s,app=%s): app.extensions → %s", self, app, app.extensions)
        app.extensions["appbuilder"] = self
        log.debug("<<< Exiting _init_extension(app=%s)", app)

    @property
    def app(self) -> Flask:
        log.debug(">>> Entering app()")
        log.warning(
            "appbuilder.app is deprecated and will be removed in a future version. Use current_app instead"
        )
        log.debug("<<< Exiting app()")
        return current_app

    @property
    def get_app(self) -> Flask:
        log.debug(">>> Entering get_app()")
        log.warning(
            "appbuilder.get_app is deprecated and will be removed in a future version. "
            "Use current_app instead"
        )
        log.debug("<<< Exiting get_app()")
        return self.app

    @property
    def app_name(self):
        """
        Get the App name.

        :return: String with app name
        """
        log.debug(">>> Entering app_name()")
        log.debug("<<< Exiting app_name()")
        return current_app.config["APP_NAME"]

    @property
    def app_theme(self):
        """
        Get the App theme name.

        :return: String app theme name
        """
        log.debug(">>> Entering app_theme()")
        log.debug("<<< Exiting app_theme()")
        return current_app.config["APP_THEME"]

    @property
    def app_icon(self):
        """
        Get the App icon location.

        :return: String with relative app icon location
        """
        log.debug(">>> Entering app_icon()")
        log.debug("<<< Exiting app_icon()")
        return current_app.config["APP_ICON"]

    @property
    def languages(self):
        log.debug(">>> Entering languages()")
        log.debug("<<< Exiting languages()")
        return current_app.config["LANGUAGES"]

    @property
    def version(self):
        """
        Get the current F.A.B. version.

        :return: String with the current F.A.B. version
        """
        log.debug(">>> Entering version()")
        log.debug("<<< Exiting version()")
        return __version__

    def _add_global_filters(self):
        log.debug(">>> Entering _add_global_filters()")
        self.template_filters = TemplateFilters(current_app, self.sm)
        log.debug("_add_global_filters(): self.template_filters → %s", self.template_filters)
        log.debug("<<< Exiting _add_global_filters()")

    def _add_global_static(self):
        log.debug(">>> Entering _add_global_static()")
        bp = Blueprint(
            "appbuilder",
            "flask_appbuilder.base",
            url_prefix="/static",
            template_folder="templates",
            static_folder=self.static_folder,
            static_url_path=self.static_url_path,
        )
        log.debug("_add_global_static(self=%s): url_prefix → %s", self, url_prefix)
        log.debug("_add_global_static(self=%s): template_folder → %s", self, template_folder)
        log.debug("_add_global_static(): url_prefix → %s", url_prefix)
        current_app.register_blueprint(bp)
        log.debug("<<< Exiting _add_global_static()")

    def _add_admin_views(self):
        """Register indexview, utilview (back function), babel views and Security views."""
        log.debug(">>> Entering _add_admin_views()")
        self.indexview = self._check_and_init(self.indexview)
        log.debug("_add_admin_views(): self.indexview → %s", self.indexview)
        self.add_view_no_menu(self.indexview)
        self.add_view_no_menu(UtilView())
        auth_manager = get_auth_manager()
        log.debug("_add_admin_views(self=%s): auth_manager → %s", self, auth_manager)
        log.debug("_add_admin_views(): auth_manager → %s", auth_manager)
        if hasattr(auth_manager, "register_views"):
            auth_manager.register_views()
            log.debug("<<< Exiting _add_admin_views()")

    def _add_addon_views(self):
        """Register declared addons."""
        log.debug(">>> Entering _add_addon_views()")
        log.debug("_add_addon_views(): addon_class → %s", addon_class)
        log.debug("_add_addon_views(self=%s): addon_class → %s", self, addon_class)
        for addon in self._addon_managers:
            addon_class = dynamic_class_import(addon)
            if addon_class:
                # Instantiate manager with appbuilder (self)
                addon_class = addon_class(self)
                try:
                    addon_class.pre_process()
                    addon_class.register_views()
                    addon_class.post_process()
                    self.addon_managers[addon] = addon_class
                    log.info(LOGMSG_INF_FAB_ADDON_ADDED, addon)
                except Exception as e:
                    log.exception(e)
                    log.error(LOGMSG_ERR_FAB_ADDON_PROCESS, addon, e)
                    log.debug("<<< Exiting _add_addon_views()")

    def _check_and_init(self, baseview):
        log.debug(">>> Entering _check_and_init(baseview=%s)", baseview)
        if callable(baseview):
            baseview = baseview()
            log.debug("_check_and_init(baseview=%s): baseview → %s", baseview, baseview)
        log.debug("<<< Exiting _check_and_init(baseview=%s)", baseview)
        return baseview

    def add_view(
        self,
        baseview,
        name,
        href="",
        icon="",
        label="",
        category="",
        category_icon="",
        category_label="",
        menu_cond=None,
    ):
        """
        Add your views associated with menus using this method.

        :param baseview:
            A BaseView type class instantiated or not.
            This method will instantiate the class for you if needed.
        :param name:
            The string name that identifies the menu.
        :param href:
            Override the generated link for the menu.
            You can use an url string or an endpoint name
            if non provided default_view from view will be set as link.
        :param icon:
            Font-Awesome icon name, optional.
        :param label:
            The label that will be displayed on the menu,
            if absent param name will be used
        :param category:
            The menu category where the menu will be included,
            if non provided the view will be accessible as a top menu.
        :param category_icon:
            Font-Awesome icon name for the category, optional.
        :param category_label:
            The label that will be displayed on the menu,
            if absent param name will be used
        :param menu_cond:
            If a callable, :code:`menu_cond` will be invoked when
            constructing the menu items. If it returns :code:`True`,
            then this link will be a part of the menu. Otherwise, it
            will not be included in the menu items. Defaults to
            :code:`None`, meaning the item will always be present.

        Examples::

            appbuilder = AppBuilder(app, db)
            # Register a view, rendering a top menu without icon.
            appbuilder.add_view(MyModelView(), "My View")
            # or not instantiated
            appbuilder.add_view(MyModelView, "My View")
            # Register a view, a submenu "Other View" from "Other" with a phone icon.
            appbuilder.add_view(MyOtherModelView, "Other View", icon="fa-phone", category="Others")
            # Register a view, with category icon and translation.
            appbuilder.add_view(
                YetOtherModelView,
                "Other View",
                icon="fa-phone",
                label=_("Other View"),
                category="Others",
                category_icon="fa-envelop",
                category_label=_("Other View"),
            )
            # Register a view whose menu item will be conditionally displayed
            appbuilder.add_view(
                YourFeatureView,
                "Your Feature",
                icon="fa-feature",
                label=_("Your Feature"),
                menu_cond=lambda: is_feature_enabled("your-feature"),
            )
            # Add a link
            appbuilder.add_link("google", href="www.google.com", icon="fa-google-plus")
        """
        baseview = self._check_and_init(baseview)
        log.debug(LOGMSG_INF_FAB_ADD_VIEW, baseview.__class__.__name__, name)

        if not self._view_exists(baseview):
            baseview.appbuilder = self
            self.baseviews.append(baseview)
            self._process_inner_views()
            self.register_blueprint(baseview)
            self._add_permission(baseview)
            self.add_limits(baseview)
        self.add_link(
            name=name,
            href=href,
            icon=icon,
            label=label,
            category=category,
            category_icon=category_icon,
            category_label=category_label,
            baseview=baseview,
            cond=menu_cond,
        )
        return baseview

    def add_link(
        self,
        name,
        href,
        icon="",
        label="",
        category="",
        category_icon="",
        category_label="",
        baseview=None,
        cond=None,
    ):
        """
        Add your own links to menu using this method.

        :param name:
            The string name that identifies the menu.
        :param href:
            Override the generated link for the menu.
            You can use an url string or an endpoint name
        :param icon:
            Font-Awesome icon name, optional.
        :param label:
            The label that will be displayed on the menu,
            if absent param name will be used
        :param category:
            The menu category where the menu will be included,
            if non provided the view will be accessible as a top menu.
        :param category_icon:
            Font-Awesome icon name for the category, optional.
        :param category_label:
            The label that will be displayed on the menu,
            if absent param name will be used
        :param baseview:
            A BaseView type class instantiated.
        :param cond:
            If a callable, :code:`cond` will be invoked when
            constructing the menu items. If it returns :code:`True`,
            then this link will be a part of the menu. Otherwise, it
            will not be included in the menu items. Defaults to
            :code:`None`, meaning the item will always be present.
        """
        self.menu.add_link(
            name=name,
            href=href,
            icon=icon,
            label=label,
            category=category,
            category_icon=category_icon,
            category_label=category_label,
            baseview=baseview,
            cond=cond,
        )
        if current_app:
            self._add_permissions_menu(name)
            if category:
                self._add_permissions_menu(category)

    def add_separator(self, category, cond=None):
        """
        Add a separator to the menu, you will sequentially create the menu.

        :param category:
            The menu category where the separator will be included.
        :param cond:
            If a callable, :code:`cond` will be invoked when
            constructing the menu items. If it returns :code:`True`,
            then this separator will be a part of the menu. Otherwise,
            it will not be included in the menu items. Defaults to
            :code:`None`, meaning the separator will always be present.
        """
        log.debug(">>> Entering add_separator(category=%s,cond=%s)", category, cond)
        self.menu.add_separator(category, cond=cond)
        log.debug("<<< Exiting add_separator(category=%s,cond=%s)", category, cond)

    def add_view_no_menu(self, baseview, endpoint=None, static_folder=None):
        """
        Add your views without creating a menu.

        :param baseview: A BaseView type class instantiated.
        """
        log.debug(">>> Entering add_view_no_menu(baseview=%s,endpoint=%s,static_folder=%s)", baseview, endpoint, static_folder)
        baseview = self._check_and_init(baseview)
        log.debug(LOGMSG_INF_FAB_ADD_VIEW, baseview.__class__.__name__, "")

        if not self._view_exists(baseview):
            baseview.appbuilder = self
            log.debug("add_view_no_menu(self=%s,baseview=%s,endpoint=%s,static_folder=%s): baseview.appbuilder → %s", self, baseview, endpoint, static_folder, baseview.appbuilder)
            self.baseviews.append(baseview)
            self._process_inner_views()
            self.register_blueprint(baseview, endpoint=endpoint, static_folder=static_folder)
            self._add_permission(baseview)
        else:
            log.warning(LOGMSG_WAR_FAB_VIEW_EXISTS, baseview.__class__.__name__)
        log.debug("<<< Exiting add_view_no_menu(baseview=%s,endpoint=%s,static_folder=%s)", baseview, endpoint, static_folder)
        return baseview

    def add_api(self, baseview):
        """
        Add a BaseApi class or child to AppBuilder.

        :param baseview: A BaseApi type class
        """
        log.debug(">>> Entering add_api(baseview=%s)", baseview)
        log.debug("<<< Exiting add_api(baseview=%s)", baseview)
        return self.add_view_no_menu(baseview)

    @property
    def get_url_for_index(self):
        log.debug(">>> Entering get_url_for_index()")
        log.debug("<<< Exiting get_url_for_index()")
        return url_for(f"{self.indexview.endpoint}.{self.indexview.default_view}")

    def get_url_for_login_with(self, next_url: str | None = None) -> str:
        log.debug(">>> Entering get_url_for_login_with(next_url=%s)", next_url)
        log.debug("<<< Exiting get_url_for_login_with(next_url=%s)", next_url)
        return get_auth_manager().get_url_login(next_url=next_url)

    @property
    def get_url_for_login(self):
        log.debug(">>> Entering get_url_for_login()")
        log.debug("<<< Exiting get_url_for_login()")
        return get_auth_manager().get_url_login()

    def get_url_for_locale(self, lang):
        log.debug(">>> Entering get_url_for_locale(lang=%s)", lang)
        log.debug("get_url_for_locale(self=%s,lang=%s): locale → %s", self, lang, locale)
        log.debug("<<< Exiting get_url_for_locale(lang=%s)", lang)
        return url_for(
            f"{self.bm.locale_view.endpoint}.{self.bm.locale_view.default_view}",
            locale=lang,
        )

    def add_limits(self, baseview) -> None:
        log.debug(">>> Entering add_limits(baseview=%s)", baseview)
        if hasattr(baseview, "limits"):
            self.sm.add_limit_view(baseview)
            log.debug("<<< Exiting add_limits(baseview=%s)", baseview)

    def _add_permission(self, baseview, update_perms=False):
        log.debug(">>> Entering _add_permission(baseview=%s,update_perms=%s)", baseview, update_perms)
        if self.update_perms or update_perms:
            try:
                if hasattr(self.sm, "add_permissions_view"):
                    self.sm.add_permissions_view(baseview.base_permissions, baseview.class_permission_name)
            except Exception as e:
                log.exception(e)
                log.error(LOGMSG_ERR_FAB_ADD_PERMISSION_VIEW, e)
                log.debug("<<< Exiting _add_permission(baseview=%s,update_perms=%s)", baseview, update_perms)

    def add_permissions(self, update_perms=False):
        log.debug(">>> Entering add_permissions(update_perms=%s)", update_perms)
        if self.update_perms or update_perms:
            for baseview in self.baseviews:
                self._add_permission(baseview, update_perms=update_perms)
            self._add_menu_permissions(update_perms=update_perms)
            log.debug("<<< Exiting add_permissions(update_perms=%s)", update_perms)

    def _add_permissions_menu(self, name, update_perms=False):
        log.debug(">>> Entering _add_permissions_menu(name=%s,update_perms=%s)", name, update_perms)
        if self.update_perms or update_perms:
            try:
                if hasattr(self.sm, "add_permissions_menu"):
                    self.sm.add_permissions_menu(name)
            except Exception as e:
                log.exception(e)
                log.error(LOGMSG_ERR_FAB_ADD_PERMISSION_MENU, e)
                log.debug("<<< Exiting _add_permissions_menu(name=%s,update_perms=%s)", name, update_perms)

    def _add_menu_permissions(self, update_perms=False):
        log.debug(">>> Entering _add_menu_permissions(update_perms=%s)", update_perms)
        if self.update_perms or update_perms:
            for category in self.menu.get_list():
                self._add_permissions_menu(category.name, update_perms=update_perms)
                for item in category.childs:
                    # don't add permission for menu separator
                    if item.name != "-":
                        self._add_permissions_menu(item.name, update_perms=update_perms)
                        log.debug("<<< Exiting _add_menu_permissions(update_perms=%s)", update_perms)

    def register_blueprint(self, baseview, endpoint=None, static_folder=None):
        log.debug(">>> Entering register_blueprint(baseview=%s,endpoint=%s,static_folder=%s)", baseview, endpoint, static_folder)
        current_app.register_blueprint(
            baseview.create_blueprint(self, endpoint=endpoint, static_folder=static_folder)
        )
        log.debug("<<< Exiting register_blueprint(baseview=%s,endpoint=%s,static_folder=%s)", baseview, endpoint, static_folder)

    def _view_exists(self, view):
        log.debug(">>> Entering _view_exists(view=%s)", view)
        log.debug("<<< Exiting _view_exists(view=%s)", view)
        return any(baseview.__class__ == view.__class__ for baseview in self.baseviews)

    def _process_inner_views(self):
        log.debug(">>> Entering _process_inner_views()")
        for view in self.baseviews:
            for inner_class in view.get_uninit_inner_views():
                for v in self.baseviews:
                    if isinstance(v, inner_class) and v not in view.get_init_inner_views():
                        view.get_init_inner_views().append(v)
                        log.debug("<<< Exiting _process_inner_views()")


def init_appbuilder(app: Flask, enable_plugins: bool) -> AirflowAppBuilder:
    """Init `Flask App Builder <https://flask-appbuilder.readthedocs.io/en/latest/>`__."""
    log.debug(">>> Entering init_appbuilder(app=%s,enable_plugins=%s)", app, enable_plugins)
    log.debug("init_appbuilder(app=%s,enable_plugins=%s): base_template → %s", app, enable_plugins, base_template)
    log.debug("init_appbuilder(app=%s,enable_plugins=%s): session → %s", app, enable_plugins, session)
    if settings.Session is None:
        raise RuntimeError("Session not configured. Call configure_orm() first.")
    return AirflowAppBuilder(
        app=app,
        session=settings.Session,
        base_template="airflow/main.html",
        enable_plugins=enable_plugins,
    )
