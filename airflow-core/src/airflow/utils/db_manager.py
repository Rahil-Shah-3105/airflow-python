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

import inspect as _inspect
import os
from typing import TYPE_CHECKING

from sqlalchemy import inspect

from airflow import settings
from airflow._shared.module_loading import import_string
from airflow.configuration import conf
from airflow.exceptions import AirflowException
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.sqlalchemy import get_dialect_name

if TYPE_CHECKING:
    from alembic.script import ScriptDirectory
    from sqlalchemy import MetaData
    import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _callable_accepts_use_migration_files(callable_) -> bool:
    """Return True if *callable_* accepts a ``use_migration_files`` keyword argument."""
    autoapi_log.debug(">>> Entering _callable_accepts_use_migration_files(callable_=%s)", callable_)
    try:
        signature = _inspect.signature(callable_)
        autoapi_log.debug("_callable_accepts_use_migration_files(callable_=%s): signature → %s", callable_, signature)
    except (TypeError, ValueError):
        autoapi_log.error("Exception in _callable_accepts_use_migration_files(callable_=%s)", callable_, exc_info=True)
        return False

    if "use_migration_files" in signature.parameters:
        autoapi_log.debug("<<< Exiting _callable_accepts_use_migration_files(callable_=%s)", callable_)
        return True

    return any(
        parameter.kind == _inspect.Parameter.VAR_KEYWORD for parameter in signature.parameters.values()
    )


def _get_alembic_command():
    autoapi_log.debug(">>> Entering _get_alembic_command()")
    from alembic import command

    autoapi_log.debug("<<< Exiting _get_alembic_command()")
    return command


class _AlembicCommandProxy:
    def __getattr__(self, name):
        autoapi_log.debug(">>> Entering __getattr__(name=%s)", name)
        autoapi_log.debug("<<< Exiting __getattr__(name=%s)", name)
        return getattr(_get_alembic_command(), name)


command = _AlembicCommandProxy()


class BaseDBManager(LoggingMixin):
    """Abstract Base DB manager for external DBs."""

    metadata: MetaData
    migration_dir: str
    alembic_file: str
    version_table_name: str
    # Whether the database supports dropping tables when airflow tables are dropped
    supports_table_dropping: bool = False
    revision_heads_map: dict[str, str] = {}

    def __init__(self, session):
        super().__init__()
        autoapi_log.debug(">>> Entering __init__(session=%s)", session)
        autoapi_log.debug("__init__(self=%s,session=%s): self.session → %s", self, session, self.session)
        self.session = session
        autoapi_log.debug(">>> Entering __init__()")
        autoapi_log.debug("__init__(self=%s): managers_config → %s", self, managers_config)
        autoapi_log.debug("__init__(self=%s): auth_manager_db_manager → %s", self, auth_manager_db_manager)
        autoapi_log.debug("__init__(self=%s): exc_info → %s", self, exc_info)
        autoapi_log.debug("__init__(self=%s): manager → %s", self, manager)
        autoapi_log.debug("<<< Exiting __init__()")

    def _release_metadata_locks_if_needed(self) -> None:
        """
        Release MySQL metadata locks by committing the session.

        MySQL requires metadata locks to be released before DDL operations.
        This is done by committing the current transaction.
        This method is a no-op for non-MySQL databases.
        """
        autoapi_log.debug(">>> Entering _release_metadata_locks_if_needed()")
        import time; __log_start = time.time()
        if get_dialect_name(self.session) != "mysql":
            autoapi_log.debug("<<< Exiting _release_metadata_locks_if_needed()")
            return

        self.log.debug("MySQL: Releasing metadata locks for DDL operations")
        self.session.commit()
        autoapi_log.info("_release_metadata_locks_if_needed()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
        self.log.debug("MySQL: Session committed, metadata locks released")

    def get_alembic_config(self):
        autoapi_log.debug(">>> Entering get_alembic_config()")
        from alembic.config import Config

        from airflow import settings

        autoapi_log.debug("get_alembic_config(): config → %s", config)
        autoapi_log.info("get_alembic_config(self=%s): config → %s", self, config)
        config = Config(self.alembic_file)
        config.set_main_option("script_location", self.migration_dir.replace("%", "%%"))
        config.set_main_option("sqlalchemy.url", settings.SQL_ALCHEMY_CONN.replace("%", "%%"))
        autoapi_log.debug("<<< Exiting get_alembic_config()")
        return config

    def get_script_object(self, config=None) -> ScriptDirectory:
        autoapi_log.debug(">>> Entering get_script_object(config=%s)", config)
        from alembic.script import ScriptDirectory

        if not config:
            config = self.get_alembic_config()
            autoapi_log.debug("get_script_object(config=%s): config → %s", config, config)
        autoapi_log.debug("<<< Exiting get_script_object(config=%s)", config)
        return ScriptDirectory.from_config(config)

    def _get_migration_ctx(self):
        autoapi_log.debug(">>> Entering _get_migration_ctx()")
        from alembic.migration import MigrationContext

        autoapi_log.debug("_get_migration_ctx(): conn → %s", conn)
        autoapi_log.debug("_get_migration_ctx(self=%s): conn → %s", self, conn)
        conn = self.session.connection()

        autoapi_log.debug("<<< Exiting _get_migration_ctx()")
        return MigrationContext.configure(conn, opts={"version_table": self.version_table_name})

    def get_current_revision(self):
        autoapi_log.debug(">>> Entering get_current_revision()")
        autoapi_log.debug("<<< Exiting get_current_revision()")
        return self._get_migration_ctx().get_current_revision()

    def check_migration(self):
        """Check migration done."""
        autoapi_log.debug(">>> Entering check_migration()")
        autoapi_log.debug("check_migration(): script_heads → %s", script_heads)
        autoapi_log.debug("check_migration(self=%s): script_heads → %s", self, script_heads)
        autoapi_log.debug("check_migration(self=%s): db_heads → %s", self, db_heads)
        script_heads = self.get_script_object().get_heads()
        db_heads = self.get_current_revision()
        if db_heads:
            db_heads = {db_heads}
        if not db_heads and not script_heads:
            return True
        if set(script_heads) == db_heads:
            return True
        autoapi_log.debug("<<< Exiting check_migration()")
        autoapi_log.debug(">>> Entering check_migration(session=%s)", session)
        autoapi_log.debug("check_migration(self=%s,session=%s): return_value → %s", self, session, return_value)
        autoapi_log.debug("check_migration(session=%s): m → %s", session, m)
        autoapi_log.debug("<<< Exiting check_migration(session=%s)", session)
        return False

    def create_db_from_orm(self):
        """Create database from ORM."""
        autoapi_log.debug(">>> Entering create_db_from_orm()")
        import time; __log_start = time.time()
        self.log.info("Creating %s tables from the ORM", self.__class__.__name__)
        autoapi_log.info("create_db_from_orm()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
        self._release_metadata_locks_if_needed()
        engine = self.session.get_bind().engine
        autoapi_log.debug("create_db_from_orm(self=%s): engine → %s", self, engine)
        self.metadata.create_all(engine)
        config = self.get_alembic_config()
        autoapi_log.info("create_db_from_orm(self=%s): config → %s", self, config)
        command.stamp(config, "head")
        self.log.info("%s tables have been created from the ORM", self.__class__.__name__)
        autoapi_log.debug("<<< Exiting create_db_from_orm()")

    def _has_existing_manager_tables(self) -> bool:
        """Return whether any table managed by this DB manager already exists."""
        autoapi_log.debug(">>> Entering _has_existing_manager_tables()")
        autoapi_log.debug("_has_existing_manager_tables(): inspector → %s", inspector)
        autoapi_log.debug("_has_existing_manager_tables(self=%s): inspector → %s", self, inspector)
        autoapi_log.debug("_has_existing_manager_tables(): table_names_by_schema → %s", table_names_by_schema)
        autoapi_log.debug("_has_existing_manager_tables(self=%s): table_names_by_schema → %s", self, table_names_by_schema)
        inspector = inspect(self.session.get_bind())
        table_names_by_schema: dict[str | None, set[str]] = {}
        for table in self.metadata.tables.values():
            table_names_by_schema.setdefault(table.schema, set()).add(table.name)

        for schema, table_names in table_names_by_schema.items():
            autoapi_log.debug("_has_existing_manager_tables(): existing_table_names → %s", existing_table_names)
            autoapi_log.debug("_has_existing_manager_tables(self=%s): existing_table_names → %s", self, existing_table_names)
            existing_table_names = set(inspector.get_table_names(schema=schema))
            if table_names.intersection(existing_table_names):
                return True
        autoapi_log.debug("<<< Exiting _has_existing_manager_tables()")
        return False

    def _get_base_revision(self, config=None) -> str:
        """Return the first/base Alembic revision for this DB manager."""
        autoapi_log.debug(">>> Entering _get_base_revision(config=%s)", config)
        autoapi_log.debug("_get_base_revision(config=%s): script → %s", config, script)
        autoapi_log.debug("_get_base_revision(self=%s,config=%s): script → %s", self, config, script)
        script = self.get_script_object(config)
        for revision in script.walk_revisions():
            if revision.down_revision is None:
                autoapi_log.debug("<<< Exiting _get_base_revision(config=%s)", config)
                return revision.revision
        raise RuntimeError(f"No base revision found for {self.__class__.__name__}")

    def _stamp_base_revision(self, config) -> None:
        """Stamp the database to this DB manager's base Alembic revision."""
        autoapi_log.debug(">>> Entering _stamp_base_revision(config=%s)", config)
        autoapi_log.debug("_stamp_base_revision(self=%s,config=%s): base_revision → %s", self, config, base_revision)
        base_revision = self._get_base_revision(config)
        self.log.info(
            "%s tables already exist without an Alembic version; stamping base revision %s before upgrade",
            self.__class__.__name__,
            base_revision,
        )
        command.stamp(config, base_revision)
        autoapi_log.debug("<<< Exiting _stamp_base_revision(config=%s)", config)

    def drop_tables(self, connection):
        autoapi_log.debug(">>> Entering drop_tables(connection=%s)", connection)
        if not self.supports_table_dropping:
            autoapi_log.debug("<<< Exiting drop_tables(connection=%s)", connection)
            return
        self.metadata.drop_all(connection)
        version = self._get_migration_ctx()._version
        autoapi_log.debug("drop_tables(self=%s,connection=%s): version → %s", self, connection, version)
        if inspect(connection).has_table(version.name):
            version.drop(connection)
            autoapi_log.debug(">>> Entering drop_tables(session=%s,connection=%s)", session, connection)
            autoapi_log.debug("drop_tables(session=%s,connection=%s): m → %s", session, connection, m)

    def resetdb(self, skip_init=False, use_migration_files=False):
        autoapi_log.debug(">>> Entering resetdb(skip_init=<redacted>,use_migration_files=%s)", use_migration_files)
        from airflow.utils.db import DBLocks, create_global_lock

        self._release_metadata_locks_if_needed()

        connection = settings.engine.connect()
        autoapi_log.debug("resetdb(self=%s,skip_init=<redacted>,use_migration_files=%s): connection → %s", self, use_migration_files, connection)

        with create_global_lock(self.session, lock=DBLocks.MIGRATIONS), connection.begin():
            self.log.info("Dropping %s tables", self.__class__.__name__)
            self.drop_tables(connection)
        if not skip_init:
            if _callable_accepts_use_migration_files(self.initdb):
                self.initdb(use_migration_files=use_migration_files)
            else:
                self.initdb()
                autoapi_log.debug("<<< Exiting resetdb(skip_init=<redacted>,use_migration_files=%s)", use_migration_files)

    def initdb(self, use_migration_files=False):
        """Initialize the database."""
        autoapi_log.debug(">>> Entering initdb(use_migration_files=%s)", use_migration_files)
        autoapi_log.debug("initdb(use_migration_files=%s): db_exists → %s", use_migration_files, db_exists)
        autoapi_log.debug("initdb(self=%s,use_migration_files=%s): db_exists → %s", self, use_migration_files, db_exists)
        self._release_metadata_locks_if_needed()
        db_exists = self.get_current_revision()
        if db_exists or use_migration_files:
            if _callable_accepts_use_migration_files(self.upgradedb):
                self.upgradedb(use_migration_files=use_migration_files)
            else:
                self.upgradedb()
        else:
            self.create_db_from_orm()
            autoapi_log.debug("<<< Exiting initdb(use_migration_files=%s)", use_migration_files)
            autoapi_log.debug(">>> Entering initdb(session=%s,use_migration_files=%s)", session, use_migration_files)
            autoapi_log.debug("initdb(session=%s,use_migration_files=%s): m → %s", session, use_migration_files, m)
            autoapi_log.debug("<<< Exiting initdb(session=%s,use_migration_files=%s)", session, use_migration_files)

    def upgradedb(self, to_revision=None, from_revision=None, show_sql_only=False, use_migration_files=False):
        """Upgrade the database."""
        autoapi_log.debug(">>> Entering upgradedb(to_revision=%s,from_revision=%s,show_sql_only=%s,use_migration_files=%s)", to_revision, from_revision, show_sql_only, use_migration_files)
        self.log.info("Upgrading the %s database", self.__class__.__name__)

        self._release_metadata_locks_if_needed()
        current_revision = self.get_current_revision()
        autoapi_log.debug("upgradedb(self=%s,to_revision=%s,from_revision=%s,show_sql_only=%s,use_migration_files=%s): current_revision → %s", self, to_revision, from_revision, show_sql_only, use_migration_files, current_revision)
        # MySQL can reacquire metadata locks during the revision lookup above.
        # Release them again before Alembic opens its migration connection.
        self._release_metadata_locks_if_needed()

        if not current_revision and not to_revision and not use_migration_files and not show_sql_only:
            if self._has_existing_manager_tables():
                config = self.get_alembic_config()
                autoapi_log.info("upgradedb(self=%s,to_revision=%s,from_revision=%s,show_sql_only=%s,use_migration_files=%s): config → %s", self, to_revision, from_revision, show_sql_only, use_migration_files, config)
                self._stamp_base_revision(config)
            else:
                self.create_db_from_orm()
                autoapi_log.debug("<<< Exiting upgradedb(to_revision=%s,from_revision=%s,show_sql_only=%s,use_migration_files=%s)", to_revision, from_revision, show_sql_only, use_migration_files)
                return
        else:
            config = self.get_alembic_config()

        command.upgrade(config, revision=to_revision or "heads", sql=show_sql_only)
        self.log.info("Migrated the %s database", self.__class__.__name__)
        autoapi_log.debug(">>> Entering upgradedb(session=%s,use_migration_files=%s)", session, use_migration_files)
        autoapi_log.debug("upgradedb(session=%s,use_migration_files=%s): m → %s", session, use_migration_files, m)
        autoapi_log.debug("<<< Exiting upgradedb(session=%s,use_migration_files=%s)", session, use_migration_files)

    def downgrade(self, to_revision, from_revision=None, show_sql_only=False):
        """Downgrade the database."""
        autoapi_log.debug(">>> Entering downgrade(to_revision=%s,from_revision=%s,show_sql_only=%s)", to_revision, from_revision, show_sql_only)
        autoapi_log.debug("<<< Exiting downgrade(to_revision=%s,from_revision=%s,show_sql_only=%s)", to_revision, from_revision, show_sql_only)
        raise NotImplementedError


class RunDBManager(LoggingMixin):
    """
    Run External DB Managers.

    Validates and runs the external database managers.
    """

    def __init__(self):
        from airflow.providers_manager import ProvidersManager

        super().__init__()
        self._managers: list[BaseDBManager] = []

        # Start with auto-discovered DB managers from installed providers.
        # ProvidersManager reads the ``db-managers`` key from each provider's
        # get_provider_info() and is the primary source of truth.
        managers: list[str] = list(ProvidersManager().db_managers)

        # Add any explicitly configured managers not already discovered.
        managers_config = conf.get("database", "external_db_managers", fallback=None)
        if managers_config:
            for m in managers_config.split(","):
                if stripped := m.strip():
                    if stripped not in managers:
                        managers.append(stripped)

        # Add the DB manager declared by the configured auth manager as a
        # final fallback for backward compatibility.
        # This is wrapped in a try/except because in migration-only contexts
        # (e.g. the Helm migrateDatabaseJob) the auth manager may not be fully
        # initializable — a Flask app context or other runtime state may be
        # absent.  A failure here must not silently drop the auth manager's DB
        # manager from the migration list; ProvidersManager discovery above is
        # the reliable path in those contexts.
        try:
            from airflow.api_fastapi.app import create_auth_manager

            auth_manager_db_manager = create_auth_manager().get_db_manager()
            if auth_manager_db_manager and auth_manager_db_manager not in managers:
                managers.append(auth_manager_db_manager)
        except Exception:
            self.log.debug(
                "Could not retrieve DB manager from auth manager during RunDBManager "
                "initialisation. This is expected in migration-only contexts where the "
                "auth manager cannot be fully initialised. DB managers discovered via "
                "ProvidersManager will still be used.",
                exc_info=True,
            )

        for module in managers:
            manager = import_string(module.strip())
            self._managers.append(manager)
            autoapi_log.debug("<<< Exiting __init__()")

    def validate(self):
        """Validate the external database managers."""
        autoapi_log.debug(">>> Entering validate()")
        for manager in self._managers:
            RunDBManager._validate(manager)
            autoapi_log.debug("<<< Exiting validate()")

    @staticmethod
    def _validate(manager: BaseDBManager):
        """Validate the external database migration."""
        autoapi_log.debug(">>> Entering _validate(manager=%s)", manager)
        import ast

        from airflow.models.base import metadata as airflow_metadata

        external_metadata = manager.metadata
        autoapi_log.debug("_validate(manager=%s): external_metadata → %s", manager, external_metadata)
        autoapi_log.debug("_validate(manager=%s): airflow_m → %s", manager, airflow_m)
        airflow_m = airflow_metadata
        # validate tables are not airflow tables in metadata
        for table_ in external_metadata.tables:
            if table_ in airflow_m.tables:
                raise AirflowException(f"Table '{table_}' already exists in the Airflow metadata")
        # validate the version table schema is set appropriately in env.py
        migration_dir = manager.migration_dir
        autoapi_log.debug("_validate(manager=%s): migration_dir → %s", manager, migration_dir)
        autoapi_log.debug("_validate(manager=%s): env_file → %s", manager, env_file)
        autoapi_log.debug("_validate(manager=%s): tree → %s", manager, tree)
        env_file = os.path.join(migration_dir, "env.py")
        with open(env_file) as f:
            autoapi_log.error("Exception in _validate(manager=%s)", manager, exc_info=True)
            tree = ast.parse(f.read(), filename=env_file)

        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "context.configure"
            ):
                if "version_table" not in node.keywords:
                    raise AirflowException(f"version_table not set in {env_file}")
        # validate the version table is not airflow version table
        if manager.version_table_name == "alembic_version":
            raise AirflowException(f"{manager}.version_table_name cannot be 'alembic_version'")
            autoapi_log.debug("<<< Exiting _validate(manager=%s)", manager)

    def check_migration(self, session):
        """Check the external database migration."""
        return_value = []
        for manager in self._managers:
            m = manager(session)
            return_value.append(m.check_migration)
        return all([x() for x in return_value])

    def _call_with_optional_use_migration_files(
        self, manager_instance: BaseDBManager, method_name: str, use_migration_files: bool
    ) -> None:
        method = getattr(manager_instance, method_name)
        if _callable_accepts_use_migration_files(method):
            method(use_migration_files=use_migration_files)
            return

        if use_migration_files:
            self.log.warning(
                "External DB manager %s.%s does not support 'use_migration_files'; proceeding without it.",
                type(manager_instance).__name__,
                method_name,
            )
        method()

    def initdb(self, session, use_migration_files=False):
        """Initialize the external database managers."""
        for manager in self._managers:
            m = manager(session)
            self._call_with_optional_use_migration_files(m, "initdb", use_migration_files)

    def upgradedb(self, session, use_migration_files=False):
        """Upgrade the external database managers."""
        for manager in self._managers:
            m = manager(session)
            self._call_with_optional_use_migration_files(m, "upgradedb", use_migration_files)

    def drop_tables(self, session, connection):
        """Drop the external database managers."""
        for manager in self._managers:
            m = manager(session)
            m.drop_tables(connection)
            autoapi_log.debug("<<< Exiting drop_tables(session=%s,connection=%s)", session, connection)
