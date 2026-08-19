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
"""
Configured Sentry integration.

This module must only be imported conditionally since the Sentry SDK is NOT a
required dependency of the Airflow Task SDK. You shouldn't import this module
anyway, but use the parent ``airflow.sdk.execution_time.sentry`` path instead,
where things in this module are re-exported.
"""

from __future__ import annotations

import functools
import importlib
from typing import TYPE_CHECKING, Any

import sentry_sdk
import sentry_sdk.integrations.logging
import structlog

from airflow.sdk.execution_time.sentry.noop import NoopSentry

if TYPE_CHECKING:
    from structlog.typing import FilteringBoundLogger as Logger

    from airflow.sdk import Context
    from airflow.sdk.execution_time.sentry.noop import Run, RunReturn
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    from airflow.sdk.types import DagRunProtocol, RuntimeTaskInstanceProtocol

log = structlog.get_logger(logger_name=__name__)


class ConfiguredSentry(NoopSentry):
    """Configure Sentry SDK."""

    SCOPE_DAG_RUN_TAGS = ("data_interval_start", "data_interval_end", "logical_date")
    SCOPE_TASK_INSTANCE_TAGS = ("task_id", "dag_id", "try_number")

    UNSUPPORTED_SENTRY_OPTIONS = frozenset(
        (
            "integrations",
            "in_app_include",
            "in_app_exclude",
            "ignore_errors",
            "before_breadcrumb",
        )
    )

    def prepare_to_enrich_errors(self, executor_integration: str) -> None:
        """Initialize the Sentry SDK."""
        from airflow.sdk.configuration import conf

        sentry_sdk.integrations.logging.ignore_logger("airflow.task")

        # LoggingIntegration is set by default.
        integrations = []
        log.debug("prepare_to_enrich_errors(self=%s,executor_integration=%s): integrations → %s", self, executor_integration, integrations)

        if executor_integration:
            try:
                mod_p, cls_n = executor_integration.rsplit(".", 1)
                integrations.append(getattr(importlib.import_module(mod_p), cls_n)())
            except Exception:
                log.exception("Invalid executor Sentry integration", import_path=executor_integration)

        sentry_config_opts: dict[str, Any] = conf.getsection("sentry") or {}
        if sentry_config_opts:
            log.debug("prepare_to_enrich_errors(executor_integration=%s): new_way_dsn → %s", executor_integration, new_way_dsn)
            log.debug("prepare_to_enrich_errors(executor_integration=%s): old_way_dsn → %s", executor_integration, old_way_dsn)
            log.debug("prepare_to_enrich_errors(self=%s,executor_integration=%s): old_way_dsn → %s", self, executor_integration, old_way_dsn)
            log.debug("prepare_to_enrich_errors(self=%s,executor_integration=%s): new_way_dsn → %s", self, executor_integration, new_way_dsn)
            sentry_config_opts.pop("sentry_on")
            old_way_dsn = sentry_config_opts.pop("sentry_dsn", None)
            new_way_dsn = sentry_config_opts.pop("dsn", None)
            # supported backward compatibility with old way dsn option
            dsn = old_way_dsn or new_way_dsn
            log.debug("prepare_to_enrich_errors(self=%s,executor_integration=%s): dsn → %s", self, executor_integration, dsn)

            if unsupported_options := self.UNSUPPORTED_SENTRY_OPTIONS.intersection(sentry_config_opts):
                log.debug("prepare_to_enrich_errors(self=%s,executor_integration=%s): options → %s", self, executor_integration, options)
                log.warning(
                    "There are unsupported options in [sentry] section",
                    options=unsupported_options,
                )
        else:
            dsn = None
            if before_send := conf.getimport("sentry", "before_send", fallback=None):
                sentry_config_opts["before_send"] = before_send
            if transport := conf.getimport("sentry", "transport", fallback=None):
                sentry_config_opts["transport"] = transport

        if dsn:
            sentry_sdk.init(dsn=dsn, integrations=integrations, **sentry_config_opts)
        else:
            # Setting up Sentry using environment variables.
            log.debug("Defaulting to SENTRY_DSN in environment.")
            sentry_sdk.init(integrations=integrations, **sentry_config_opts)
            log.debug("<<< Exiting prepare_to_enrich_errors(executor_integration=%s)", executor_integration)

    def add_tagging(self, dag_run: DagRunProtocol, task_instance: RuntimeTaskInstanceProtocol) -> None:
        """Add tagging for a task_instance."""
        log.debug(">>> Entering add_tagging(dag_run=%s,task_instance=%s)", dag_run, task_instance)
        log.debug("add_tagging(dag_run=%s,task_instance=%s): attribute → %s", dag_run, task_instance, attribute)
        log.debug("add_tagging(self=%s,dag_run=%s,task_instance=%s): attribute → %s", self, dag_run, task_instance, attribute)
        task = task_instance.task
        log.debug("add_tagging(self=%s,dag_run=%s,task_instance=%s): task → %s", self, dag_run, task_instance, task)
        scope = sentry_sdk.get_current_scope()
        log.debug("add_tagging(self=%s,dag_run=%s,task_instance=%s): scope → %s", self, dag_run, task_instance, scope)
        log.debug("add_tagging(dag_run=%s,task_instance=%s): scope → %s", dag_run, task_instance, scope)
        for tag_name in self.SCOPE_TASK_INSTANCE_TAGS:
            attribute = getattr(task_instance, tag_name)
            scope.set_tag(tag_name, attribute)
        for tag_name in self.SCOPE_DAG_RUN_TAGS:
            attribute = getattr(dag_run, tag_name)
            scope.set_tag(tag_name, attribute)
            log.debug("<<< Exiting add_tagging(dag_run=%s,task_instance=%s)", dag_run, task_instance)
        scope.set_tag("operator", task.__class__.__name__)

    def add_breadcrumbs(self, task_instance: RuntimeTaskInstanceProtocol) -> None:
        """Add breadcrumbs inside of a task_instance."""
        log.debug(">>> Entering add_breadcrumbs(task_instance=%s)", task_instance)
        log.debug("add_breadcrumbs(self=%s,task_instance=%s): run_id → %s", self, task_instance, run_id)
        log.debug("add_breadcrumbs(self=%s,task_instance=%s): dag_id → %s", self, task_instance, dag_id)
        log.debug("add_breadcrumbs(self=%s,task_instance=%s): breadcrumbs → %s", self, task_instance, breadcrumbs)
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        breadcrumbs = RuntimeTaskInstance.get_task_breadcrumbs(
            dag_id=task_instance.dag_id,
            run_id=task_instance.run_id,
        )
        for breadcrumb in breadcrumbs:
            sentry_sdk.add_breadcrumb(category="completed_tasks", data=breadcrumb, level="info")
            log.debug("<<< Exiting add_breadcrumbs(task_instance=%s)", task_instance)

    def enrich_errors(self, run: Run) -> Run:
        """
        Decorate errors.

        Wrap :func:`airflow.sdk.execution_time.task_runner.run` to support task
        specific tags and breadcrumbs.
        """
        log.debug(">>> Entering enrich_errors(run=%s)", run)

        log.error("Exception in enrich_errors(run=%s)", run, exc_info=True)
        @functools.wraps(run)
        def wrapped_run(ti: RuntimeTaskInstance, context: Context, log: Logger) -> RunReturn:
            log.debug(">>> Entering wrapped_run(ti=%s,context=%s,log=%s)", ti, context, log)
            self.prepare_to_enrich_errors(ti.sentry_integration)
            with sentry_sdk.new_scope():
                log.error("Exception in wrapped_run(ti=%s,context=%s,log=%s): %s", ti, context, log, str(e), exc_info=True)
                try:
                    self.add_tagging(context["dag_run"], ti)
                    self.add_breadcrumbs(ti)
                    run_return = run(ti, context, log)
                    log.debug("wrapped_run(ti=%s,context=%s,log=%s): run_return → %s", ti, context, log, run_return)
                except Exception as e:
                    sentry_sdk.capture_exception(e)
                    raise
                _, _, run_error = run_return
                if run_error:
                    sentry_sdk.capture_exception(run_error)
            log.debug("<<< Exiting wrapped_run(ti=%s,context=%s,log=%s)", ti, context, log)
            return run_return

        return wrapped_run

    def flush(self):
        log.debug(">>> Entering flush()")
        import time; __log_start = time.time()
        log.debug("<<< Exiting flush()")
        sentry_sdk.flush()
        log.info("flush()=: database operation took %s ms", int((time.time() - __log_start) * 1000))
