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

import contextlib
from logging import getLogger
from logging.config import fileConfig

from alembic import context

from airflow import settings
from airflow.providers.fab.auth_manager.models.db import FABDBManager
import logging
log = logging.getLogger(__name__)

# this is the Alembic Config object, which provides
# access to the values within the .ini file in use.
config = context.config

version_table = FABDBManager.version_table_name

# Interpret the config file for Python logging.
# This line sets up loggers basically.
if not getLogger().handlers and config.config_file_name:
    fileConfig(config.config_file_name, disable_existing_loggers=False)

# add your model's MetaData object here
# for 'autogenerate' support
# from myapp import mymodel
# target_metadata = mymodel.Base.metadata
target_metadata = FABDBManager.metadata

# other values from the config, defined by the needs of env.py,
# can be acquired:
# my_important_option = config.get_main_option("my_important_option")
# ... etc.


def include_object(_, name, type_, *args):
    log.debug(">>> Entering include_object(_=%s,name=%s,type_=%s)", _, name, type_)
    if type_ == "table" and name not in target_metadata.tables:
        return False
    log.debug("<<< Exiting include_object(_=%s,name=%s,type_=%s)", _, name, type_)
    return True


def run_migrations_offline():
    """
    Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    log.debug(">>> Entering run_migrations_offline()")
    log.info("run_migrations_offline(): url → %s", url)
    log.debug("run_migrations_offline(): target_metadata → %s", target_metadata)
    log.debug("run_migrations_offline(): compare_type → %s", compare_type)
    log.debug("run_migrations_offline(): literal_binds → %s", literal_binds)
    log.debug("run_migrations_offline(): include_object → %s", include_object)
    log.debug("run_migrations_offline(): version_table → %s", version_table)
    log.debug("run_migrations_offline(): compare_server_default → %s", compare_server_default)
    log.debug("run_migrations_offline(): render_as_batch → %s", render_as_batch)
    context.configure(
        url=settings.SQL_ALCHEMY_CONN,
        target_metadata=target_metadata,
        literal_binds=True,
        compare_type=True,
        compare_server_default=True,
        render_as_batch=True,
        version_table=version_table,
        include_object=include_object,
    )

    with context.begin_transaction():
        log.error("Exception in run_migrations_offline()", exc_info=True)
        context.run_migrations()
        log.debug("<<< Exiting run_migrations_offline()")


def run_migrations_online():
    """
    Run migrations in 'online' mode.

    In this scenario we need to create an Engine
    and associate a connection with the context.

    """
    log.debug(">>> Entering run_migrations_online()")

    log.error("Exception in run_migrations_online()", exc_info=True)
    def process_revision_directives(context, revision, directives):
        log.debug("<<< Exiting run_migrations_online()")
        if getattr(config.cmd_opts, "autogenerate", False):
            log.debug(">>> Entering process_revision_directives(context=%s,revision=%s,directives=%s)", context, revision, directives)
            script = directives[0]
            log.debug("process_revision_directives(context=%s,revision=%s,directives=%s): script → %s", context, revision, directives, script)
            if script.upgrade_ops and script.upgrade_ops.is_empty():
                directives[:] = []
                print("No change detected in ORM schema, skipping revision.")
                log.debug("<<< Exiting process_revision_directives(context=%s,revision=%s,directives=%s)", context, revision, directives)

    with contextlib.ExitStack() as stack:
        connection = config.attributes.get("connection", None)

        if not connection:
            connection = stack.push(settings.engine.connect())

        context.configure(
            connection=connection,
            transaction_per_migration=True,
            target_metadata=target_metadata,
            compare_type=True,
            compare_server_default=True,
            include_object=include_object,
            render_as_batch=True,
            process_revision_directives=process_revision_directives,
            version_table=version_table,
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
