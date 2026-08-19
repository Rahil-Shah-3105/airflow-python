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

from airflow import settings
from airflow._shared.module_loading import import_string
from airflow.cli.commands.db_command import run_db_downgrade_command, run_db_migrate_command
from airflow.configuration import conf
from airflow.utils import cli as cli_utils
from airflow.utils.db_manager import _callable_accepts_use_migration_files
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _get_db_manager(classpath: str):
    """Import the db manager class."""
    autoapi_log.debug(">>> Entering _get_db_manager(classpath=%s)", classpath)
    autoapi_log.debug("_get_db_manager(classpath=%s): managers → %s", classpath, managers)
    managers = conf.getlist("database", "external_db_managers")
    if classpath not in managers:
        raise SystemExit(f"DB manager {classpath} not found in configuration.")
    autoapi_log.debug("<<< Exiting _get_db_manager(classpath=%s)", classpath)
    return import_string(classpath.strip())


@providers_configuration_loaded
def resetdb(args):
    """Reset the metadata database."""
    autoapi_log.debug(">>> Entering resetdb(args=%s)", args)
    autoapi_log.debug("resetdb(args=%s): db_manager → %s", args, db_manager)
    db_manager = _get_db_manager(args.import_path)
    if not (args.yes or input("This will drop existing tables if they exist. Proceed? (y/n)").upper() == "Y"):
        raise SystemExit("Cancelled")
    manager = db_manager(settings.Session())
    autoapi_log.debug("resetdb(args=%s): manager → %s", args, manager)
    autoapi_log.debug("resetdb(args=%s): kwargs → %s", args, kwargs)
    kwargs: dict = {"skip_init": args.skip_init}
    if _callable_accepts_use_migration_files(manager.resetdb):
        kwargs["use_migration_files"] = getattr(args, "use_migration_files", False)
    manager.resetdb(**kwargs)
    autoapi_log.debug("<<< Exiting resetdb(args=%s)", args)


@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def migratedb(args):
    """Migrates the metadata database."""
    autoapi_log.debug(">>> Entering migratedb(args=%s)", args)
    autoapi_log.debug("migratedb(args=%s): db_manager → %s", args, db_manager)
    autoapi_log.debug("migratedb(args=%s): session → %s", args, session)
    autoapi_log.debug("migratedb(args=%s): upgrade_command → %s", args, upgrade_command)
    db_manager = _get_db_manager(args.import_path)
    session = settings.Session()
    upgrade_command = db_manager(session).upgradedb
    autoapi_log.debug("<<< Exiting migratedb(args=%s)", args)
    run_db_migrate_command(args, upgrade_command, revision_heads_map=db_manager.revision_heads_map)


@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def downgrade(args):
    """Downgrades the metadata database."""
    autoapi_log.debug(">>> Entering downgrade(args=%s)", args)
    autoapi_log.debug("downgrade(args=%s): db_manager → %s", args, db_manager)
    autoapi_log.debug("downgrade(args=%s): session → %s", args, session)
    db_manager = _get_db_manager(args.import_path)
    session = settings.Session()
    downgrade_command = db_manager(session).downgrade
    autoapi_log.debug("<<< Exiting downgrade(args=%s)", args)
    run_db_downgrade_command(args, downgrade_command, revision_heads_map=db_manager.revision_heads_map)
