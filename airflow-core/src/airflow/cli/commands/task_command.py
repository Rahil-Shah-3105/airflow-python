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
"""Task sub-commands."""

from __future__ import annotations

import importlib
import json
import logging
import os
import textwrap
from contextlib import redirect_stdout
from typing import TYPE_CHECKING, Protocol, cast

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import deprecated_for_airflowctl, fetch_dag_run_from_run_id_or_logical_date_string
from airflow.exceptions import AirflowConfigException, DagRunNotFound, NotMapped, TaskInstanceNotFound
from airflow.models import TaskInstance
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun, get_or_create_dagrun
from airflow.models.expandinput import NotFullyPopulated
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk.definitions.dag import DAG, _run_task
from airflow.sdk.definitions.param import ParamsDict
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.dependencies_deps import SCHEDULER_QUEUED_DEPS
from airflow.utils import cli as cli_utils
from airflow.utils.cli import (
    get_bagged_dag,
    get_dags,
    get_db_dag,
    suppress_logs_and_warning,
)
from airflow.utils.helpers import ask_yesno
from airflow.utils.platform import getuser
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from typing import Literal

    from sqlalchemy.orm.session import Session

    from airflow.sdk import Context
    from airflow.sdk.types import Operator as SdkOperator
    from airflow.serialization.definitions.mappedoperator import Operator

    CreateIfNecessary = Literal[False, "db", "memory"]

log = logging.getLogger(__name__)


def _generate_temporary_run_id() -> str:
    """
    Generate a ``run_id`` for a DAG run that will be created temporarily.

    This is used mostly by ``airflow task test`` to create a DAG run that will
    be deleted after the task is run.
    """
    log.debug(">>> Entering _generate_temporary_run_id()")
    log.debug("<<< Exiting _generate_temporary_run_id()")
    return f"__airflow_temporary_run_{timezone.utcnow().isoformat()}__"


def _get_dag_run(
    *,
    dag: SerializedDAG,
    create_if_necessary: CreateIfNecessary,
    logical_date_or_run_id: str | None = None,
    session: Session | None = None,
) -> tuple[DagRun, bool]:
    """
    Try to retrieve a DAG run from a string representing either a run ID or logical date.

    This checks DAG runs like this:

    1. If the input ``logical_date_or_run_id`` matches a DAG run ID, return the run.
    2. Try to parse the input as a date. If that works, and the resulting
       date matches a DAG run's logical date, return the run.
    3. If ``create_if_necessary`` is *False* and the input works for neither of
       the above, raise ``DagRunNotFound``.
    4. Try to create a new DAG run. If the input looks like a date, use it as
       the logical date; otherwise use it as a run ID and set the logical date
       to the current time.
    """
    if not logical_date_or_run_id and not create_if_necessary:
        raise ValueError("Must provide `logical_date_or_run_id` if not `create_if_necessary`.")

    logical_date = None
    if logical_date_or_run_id:
        dag_run, logical_date = fetch_dag_run_from_run_id_or_logical_date_string(
            dag_id=dag.dag_id,
            value=logical_date_or_run_id,
            session=cast("Session", session),
        )
        if dag_run is not None:
            return dag_run, False
        if not create_if_necessary:
            raise DagRunNotFound(
                f"DagRun for {dag.dag_id} with run_id or logical_date of {logical_date_or_run_id!r} not found"
            )

    dag_run_logical_date = timezone.coerce_datetime(logical_date)
    data_interval = (
        dag.timetable.infer_manual_data_interval(run_after=dag_run_logical_date)
        if dag_run_logical_date
        else None
    )
    run_after = data_interval.end if data_interval else timezone.utcnow()
    try:
        user = getuser()
    except AirflowConfigException as e:
        log.warning("Failed to get user name from os: %s, not setting the triggering user", e)
        user = None
    if create_if_necessary == "memory":
        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_id=logical_date_or_run_id,
            run_type=DagRunType.MANUAL,
            logical_date=dag_run_logical_date,
            data_interval=data_interval,
            run_after=run_after,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=user,
            state=DagRunState.RUNNING,
        )
        return dag_run, True
    if create_if_necessary == "db":
        dag_run = get_or_create_dagrun(
            dag=dag,
            run_id=_generate_temporary_run_id(),
            logical_date=dag_run_logical_date,
            data_interval=data_interval,
            run_after=run_after,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=user,
            session=cast("Session", session),
            start_date=logical_date or run_after,
            conf=None,
        )
        return dag_run, True
    raise ValueError(f"unknown create_if_necessary value: {create_if_necessary!r}")


@provide_session
def _get_ti(
    task: Operator,
    map_index: int,
    *,
    logical_date_or_run_id: str | None = None,
    pool: str | None = None,
    create_if_necessary: CreateIfNecessary = False,
    session: Session = NEW_SESSION,
):
    dag = task.dag
    if dag is None:
        raise ValueError("Cannot get task instance for a task not assigned to a DAG")

    # this check is imperfect because diff dags could have tasks with same name
    # but in a task, dag_id is a property that accesses its dag, and we don't
    # currently include the dag when serializing an operator
    if task.task_id not in dag.task_dict:
        raise ValueError(f"Provided task {task.task_id} is not in dag '{dag.dag_id}.")

    if not logical_date_or_run_id and not create_if_necessary:
        raise ValueError("Must provide `logical_date_or_run_id` if not `create_if_necessary`.")
    if task.get_needs_expansion():
        if map_index < 0:
            raise RuntimeError("No map_index passed to mapped task")
    elif map_index >= 0:
        raise RuntimeError("map_index passed to non-mapped task")
    dag_run, dr_created = _get_dag_run(
        dag=dag,
        logical_date_or_run_id=logical_date_or_run_id,
        create_if_necessary=create_if_necessary,
        session=session,
    )

    ti_or_none = dag_run.get_task_instance(task.task_id, map_index=map_index, session=session)
    ti: TaskInstance
    if ti_or_none is None:
        if not create_if_necessary:
            raise TaskInstanceNotFound(
                f"TaskInstance for {dag.dag_id}, {task.task_id}, map={map_index} with "
                f"run_id or logical_date of {logical_date_or_run_id!r} not found"
            )
        if map_index >= 0:
            try:
                total = task.get_parse_time_mapped_ti_count()
                if map_index >= total:
                    raise RuntimeError(
                        f"map_index {map_index} is out of range. "
                        f"Task '{task.task_id}' has {total} mapped instance(s) [0..{total - 1}]."
                    )
            except NotFullyPopulated:
                pass  # Dynamic mapping — cannot validate at parse time
            except NotMapped:
                raise RuntimeError(f"Task '{task.task_id}' is not mapped; map_index must be -1.")
        dag_version = DagVersion.get_latest_version(dag.dag_id, session=session)
        if not dag_version:
            # TODO: Remove this once DagVersion.get_latest_version is guaranteed to return a DagVersion/raise
            raise ValueError(
                f"Cannot create TaskInstance for {dag.dag_id} because the Dag is not serialized."
            )
        ti = TaskInstance(task, run_id=dag_run.run_id, map_index=map_index, dag_version_id=dag_version.id)
        if dag_run in session:
            session.add(ti)
        ti.dag_run = dag_run
    else:
        ti = ti_or_none

    # we do refresh_from_task so that if TI has come back via RPC, we ensure that ti.task
    # is the original task object and not the result of the round trip
    ti.refresh_from_task(task, pool_override=pool)

    ti.dag_model  # we must ensure dag model is loaded eagerly for bundle info
    # eagerly load consumed_asset_events for template rendering (needed for triggering_asset_events context)
    if ti.dag_run is not None:
        _ = ti.dag_run.consumed_asset_events

    return ti, dr_created


def _get_template_context(ti: TaskInstance, task: SdkOperator) -> Context:
    log.debug(">>> Entering _get_template_context(ti=%s,task=%s)", ti, task)
    log.debug("_get_template_context(ti=%s,task=%s): dag_run → %s", ti, task, dag_run)
    log.debug("_get_template_context(ti=%s,task=%s): _ti_context_from_server → %s", ti, task, _ti_context_from_server)
    log.debug("_get_template_context(ti=%s,task=%s): runtime_ti → %s", ti, task, runtime_ti)
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun, TaskInstance, TIRunContext
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    runtime_ti = RuntimeTaskInstance.model_construct(
        **TaskInstance.model_validate(ti, from_attributes=True).model_dump(exclude_unset=True),
        task=task,
        _ti_context_from_server=TIRunContext(
            dag_run=DagRun.model_validate(ti.dag_run, from_attributes=True),
            max_tries=ti.max_tries,
            variables=[],
            connections=[],
            xcom_keys_to_clear=[],
        ),
    )
    log.debug("_get_template_context(ti=%s,task=%s): variables → %s", ti, task, variables)
    log.debug("_get_template_context(ti=%s,task=%s): connections → %s", ti, task, connections)
    log.debug("_get_template_context(ti=%s,task=%s): max_tries → %s", ti, task, max_tries)
    log.debug("<<< Exiting _get_template_context(ti=%s,task=%s)", ti, task)
    return runtime_ti.get_template_context()


class TaskCommandMarker:
    """Marker for listener hooks, to properly detect from which component they are called."""


@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def task_failed_deps(args) -> None:
    """
    Get task instance dependencies that were not met.

    Returns the unmet dependencies for a task instance from the perspective of the
    scheduler (i.e. why a task instance doesn't get scheduled and then queued by the
    scheduler, and then run by an executor).
    >>> airflow tasks failed-deps tutorial sleep 2015-01-01
    Task instance dependencies not met:
    Dagrun Running: Task instance's dagrun did not exist: Unknown reason
    Trigger Rule: Task's trigger rule 'all_success' requires all upstream tasks
    to have succeeded, but found 1 non-success(es).
    """
    log.debug(">>> Entering task_failed_deps(args=%s)", args)
    task = get_db_dag(args.bundle_name, args.dag_id).get_task(task_id=args.task_id)
    log.debug("task_failed_deps(args=%s): task → %s", args, task)
    ti, _ = _get_ti(task, args.map_index, logical_date_or_run_id=args.logical_date_or_run_id)
    dep_context = DepContext(deps=SCHEDULER_QUEUED_DEPS)
    log.debug("task_failed_deps(args=%s): dep_context → %s", args, dep_context)
    failed_deps = list(ti.get_failed_dep_statuses(dep_context=dep_context))
    log.debug("task_failed_deps(args=%s): failed_deps → %s", args, failed_deps)
    # TODO, Do we want to print or log this
    if failed_deps:
        print("Task instance dependencies not met:")
        for dep in failed_deps:
            print(f"{dep.dep_name}: {dep.reason}")
    else:
        print("Task instance dependencies are all met.")
        log.debug("<<< Exiting task_failed_deps(args=%s)", args)


@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_state(args) -> None:
    """
    Return the state of a TaskInstance at the command line.

    >>> airflow tasks state tutorial sleep 2015-01-01
    success
    """
    log.debug(">>> Entering task_state(args=%s)", args)
    if not (dag := SerializedDagModel.get_dag(args.dag_id)):
        raise SystemExit(f"Can not find dag {args.dag_id!r}")
    task = dag.get_task(task_id=args.task_id)
    log.debug("task_state(args=%s): task → %s", args, task)
    ti, _ = _get_ti(task, args.map_index, logical_date_or_run_id=args.logical_date_or_run_id)
    print(ti.state)
    log.debug("<<< Exiting task_state(args=%s)", args)


@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_list(args, dag: DAG | None = None) -> None:
    """List the tasks within a DAG at the command line."""
    log.debug(">>> Entering task_list(args=%s,dag=%s)", args, dag)
    dag = dag or get_bagged_dag(args.bundle_name, args.dag_id)
    log.debug("task_list(args=%s,dag=%s): dag → %s", args, dag, dag)
    tasks = sorted(t.task_id for t in dag.tasks)
    log.debug("task_list(args=%s,dag=%s): tasks → %s", args, dag, tasks)
    print("\n".join(tasks))
    log.debug("<<< Exiting task_list(args=%s,dag=%s)", args, dag)


class _SupportedDebugger(Protocol):
    def post_mortem(self) -> None: ...
    def set_trace(self) -> None: ...
    log.debug(">>> Entering set_trace()")


    log.debug("<<< Exiting set_trace()")
SUPPORTED_DEBUGGER_MODULES = [
    "pudb",
    "web_pdb",
    "pdbr",
    "ipdb",
    "pdb",
]


def _guess_debugger() -> _SupportedDebugger:
    """
    Try to guess the debugger used by the user.

    When it doesn't find any user-installed debugger, returns ``pdb``.

    List of supported debuggers:

    * `pudb <https://github.com/inducer/pudb>`__
    * `web_pdb <https://github.com/romanvm/python-web-pdb>`__
    * `pdbr <https://github.com/cansarigol/pdbr>`__
    * `ipdb <https://github.com/gotcha/ipdb>`__
    * `pdb <https://docs.python.org/3/library/pdb.html>`__
    """
    log.debug(">>> Entering _guess_debugger()")
    exc: Exception
    for mod_name in SUPPORTED_DEBUGGER_MODULES:
        try:
            log.debug("<<< Exiting _guess_debugger()")
            log.debug("_guess_debugger(): exc → %s", exc)
            return cast("_SupportedDebugger", importlib.import_module(mod_name))
        except ImportError as e:
            log.error("Exception in _guess_debugger(): %s", str(e), exc_info=True)
            exc = e
    raise exc


@deprecated_for_airflowctl("airflowctl tasks states-for-dag-run")
@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def task_states_for_dag_run(args, *, session: Session = NEW_SESSION) -> None:
    """Get the status of all task instances in a DagRun."""
    log.debug(">>> Entering task_states_for_dag_run(args=%s,session=%s)", args, session)
    log.debug("task_states_for_dag_run(args=%s,session=%s): dag_id → %s", args, session, dag_id)
    dag_run, _ = fetch_dag_run_from_run_id_or_logical_date_string(
        dag_id=args.dag_id,
        value=args.logical_date_or_run_id,
        session=session,
    )
    log.debug("task_states_for_dag_run(args=%s,session=%s): value → %s", args, session, value)

    if dag_run is None:
        raise DagRunNotFound(
            f"DagRun for {args.dag_id} with run_id or logical_date of {args.logical_date_or_run_id!r} "
            "not found"
        )

        log.debug("<<< Exiting task_states_for_dag_run(args=%s,session=%s)", args, session)
    has_mapped_instances = any(ti.map_index >= 0 for ti in dag_run.task_instances)
    log.debug("task_states_for_dag_run(args=%s,session=%s): has_mapped_instances → %s", args, session, has_mapped_instances)

    def format_task_instance(ti: TaskInstance) -> dict[str, str]:
        log.debug(">>> Entering format_task_instance(ti=%s)", ti)
        data = {
            "dag_id": ti.dag_id,
            "logical_date": dag_run.logical_date.isoformat() if dag_run.logical_date else "",
            "task_id": ti.task_id,
            "state": ti.state or "",
            "start_date": ti.start_date.isoformat() if ti.start_date else "",
            "end_date": ti.end_date.isoformat() if ti.end_date else "",
        }
        log.debug("format_task_instance(ti=%s): data → %s", ti, data)
        if has_mapped_instances:
            data["map_index"] = str(ti.map_index) if ti.map_index is not None and ti.map_index >= 0 else ""
        log.debug("<<< Exiting format_task_instance(ti=%s)", ti)
        return data

    AirflowConsole().print_as(data=dag_run.task_instances, output=args.output, mapper=format_task_instance)


@cli_utils.action_cli(check_db=False)
def task_test(args, dag: DAG | None = None) -> None:
    """Test task for a given dag_id."""
    log.debug(">>> Entering task_test(args=%s,dag=%s)", args, dag)
    # We want to log output from operators etc to show up here. Normally
    # airflow.task would redirect to a file, but here we want it to propagate
    # up to the normal airflow handler.

    from airflow.sdk._shared.secrets_masker import SecretsMasker

    SecretsMasker.enable_log_masking()

    handlers = logging.getLogger("airflow.task").handlers
    log.debug("task_test(args=%s,dag=%s): handlers → %s", args, dag, handlers)
    already_has_stream_handler = False
    log.debug("task_test(args=%s,dag=%s): already_has_stream_handler → %s", args, dag, already_has_stream_handler)
    for handler in handlers:
        already_has_stream_handler = isinstance(handler, logging.StreamHandler)
        if already_has_stream_handler:
            break
    if not already_has_stream_handler:
        logging.getLogger("airflow.task").propagate = True

    env_vars = {"AIRFLOW_TEST_MODE": "True"}
    log.debug("task_test(args=%s,dag=%s): env_vars → %s", args, dag, env_vars)
    if args.env_vars:
        env_vars.update(args.env_vars)
        os.environ.update(env_vars)
        log.info("task_test(args,dag)=%s,%s: update operation took %s ms", args, dag, int((time.time() - __log_start) * 1000))

    if dag:
        sdk_dag = dag
        log.debug("task_test(args=%s,dag=%s): sdk_dag → %s", args, dag, sdk_dag)
        scheduler_dag = DagSerialization.from_dict(DagSerialization.to_dict(dag))
        log.debug("task_test(args=%s,dag=%s): scheduler_dag → %s", args, dag, scheduler_dag)
    else:
        sdk_dag = get_bagged_dag(args.bundle_name, args.dag_id)
        scheduler_dag = get_db_dag(args.bundle_name, args.dag_id)

    sdk_task = sdk_dag.get_task(args.task_id)
    log.debug("task_test(args=%s,dag=%s): sdk_task → %s", args, dag, sdk_task)

    # Add CLI provided task_params to task.params
    if args.task_params:
        passed_in_params = json.loads(args.task_params)
        log.debug("task_test(args=%s,dag=%s): passed_in_params → %s", args, dag, passed_in_params)
        sdk_task.params.update(passed_in_params)

    if sdk_task.params and isinstance(sdk_task.params, ParamsDict):
        sdk_task.params.validate()
        log.debug("task_test(args=%s,dag=%s): logical_date_or_run_id → %s", args, dag, logical_date_or_run_id)

    ti, dr_created = _get_ti(
        scheduler_dag.get_task(args.task_id),
        args.map_index,
        logical_date_or_run_id=args.logical_date_or_run_id,
        create_if_necessary="db",
    )
    try:
        # TODO: move bulk of this logic into the SDK: http://github.com/apache/airflow/issues/54658
        from airflow.sdk._shared.secrets_masker import RedactedIO

        with redirect_stdout(RedactedIO()):
            _run_task(ti=ti, task=sdk_task, run_triggerer=True)
        if ti.state == State.FAILED and args.post_mortem:
            debugger = _guess_debugger()
            log.debug("task_test(args=%s,dag=%s): debugger → %s", args, dag, debugger)
            debugger.set_trace()
    finally:
        if not already_has_stream_handler:
            # Make sure to reset back to normal. When run for CLI this doesn't
            # matter, but it does for test suite
            logging.getLogger("airflow.task").propagate = False
            log.debug("<<< Exiting task_test(args=%s,dag=%s)", args, dag)
            import time; __log_start = time.time()
        if dr_created:
            with create_session() as session:
                log.error("Exception in task_test(args=%s,dag=%s)", args, dag, exc_info=True)
                log.info("task_test(args,dag)=%s,%s: delete operation took %s ms", args, dag, int((time.time() - __log_start) * 1000))
                session.delete(ti.dag_run)


@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_render(args, dag: DAG | None = None) -> None:
    """Render and displays templated fields for a given task."""
    log.debug(">>> Entering task_render(args=%s,dag=%s)", args, dag)
    if dag:
        sdk_dag = dag
        log.debug("task_render(args=%s,dag=%s): sdk_dag → %s", args, dag, sdk_dag)
        scheduler_dag = DagSerialization.from_dict(DagSerialization.to_dict(dag))
        log.debug("task_render(args=%s,dag=%s): scheduler_dag → %s", args, dag, scheduler_dag)
    else:
        sdk_dag = get_bagged_dag(args.bundle_name, args.dag_id)
        scheduler_dag = get_db_dag(args.bundle_name, args.dag_id)
    ti, _ = _get_ti(
        scheduler_dag.get_task(task_id=args.task_id),
        args.map_index,
        logical_date_or_run_id=args.logical_date_or_run_id,
        create_if_necessary="memory",
    )

    log.debug("task_render(args=%s,dag=%s): logical_date_or_run_id → %s", args, dag, logical_date_or_run_id)
    log.debug("task_render(args=%s,dag=%s): create_if_necessary → %s", args, dag, create_if_necessary)
    task = sdk_dag.get_task(args.task_id)
    context = _get_template_context(ti, task)
    task.render_template_fields(context)
    log.debug("task_render(args=%s,dag=%s): task → %s", args, dag, task)
    log.debug("task_render(args=%s,dag=%s): sep → %s", args, dag, sep)
    for attr in task.template_fields:
        print(
            textwrap.dedent(
                f"""\
                # ----------------------------------------------------------
                # property: {attr}
                # ----------------------------------------------------------
                """
            ),
            getattr(context["task"], attr),  # This shouldn't be dedented.
            sep="",
        )
        log.debug("task_render(args=%s,dag=%s): context → %s", args, dag, context)

        log.debug("<<< Exiting task_render(args=%s,dag=%s)", args, dag)

@deprecated_for_airflowctl("airflowctl tasks clear")
@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def task_clear(args) -> None:
    """Clear all task instances or only those matched by regex for a DAG(s)."""
    log.debug(">>> Entering task_clear(args=%s)", args)
    log.debug("task_clear(args=%s): dry_run → %s", args, dry_run)
    logging.basicConfig(level=logging.INFO, format=settings.SIMPLE_LOG_FORMAT)
    if args.dag_id and not args.bundle_name and not args.dag_regex and not args.task_regex:
        dags = [get_db_dag(bundle_names=args.bundle_name, dag_id=args.dag_id)]
        log.debug("task_clear(args=%s): dags → %s", args, dags)
        log.debug("task_clear(args=%s): only_running → %s", args, only_running)
        log.debug("task_clear(args=%s): only_failed → %s", args, only_failed)
    else:
        # todo clear command only accepts a single dag_id. no reason for get_dags with 's' except regex?
        # Reading from_db because clear method still not implemented in Task SDK DAG
        dags = get_dags(args.bundle_name, args.dag_id, use_regex=args.dag_regex, from_db=True)

        log.debug("task_clear(args=%s): include_upstream → %s", args, include_upstream)
        log.debug("task_clear(args=%s): include_downstream → %s", args, include_downstream)
        log.debug("task_clear(args=%s): task_ids → %s", args, task_ids)
        if args.task_regex:
            for idx, dag in enumerate(dags):
                dags[idx] = dag.partial_subset(
                    task_ids=args.task_regex,
                    include_downstream=args.downstream,
                    include_upstream=args.upstream,
                )
                log.debug("task_clear(args=%s): end_date → %s", args, end_date)
                log.debug("task_clear(args=%s): start_date → %s", args, start_date)
                log.debug("task_clear(args=%s): tis → %s", args, tis)

    if not args.yes:
        tis = SerializedDAG.clear_dags(
            dags,
            start_date=args.start_date,
            end_date=args.end_date,
            only_failed=args.only_failed,
            only_running=args.only_running,
            dry_run=True,
        )
        if not tis:
            return
        if not ask_yesno(f"You are about to delete these {len(tis)} tasks:\n{tis}\n\nAre you sure? [y/n]"):
            print("Cancelled, nothing was cleared.")
            log.debug("<<< Exiting task_clear(args=%s)", args)
            return

    SerializedDAG.clear_dags(
        dags,
        start_date=args.start_date,
        end_date=args.end_date,
        only_failed=args.only_failed,
        only_running=args.only_running,
    )
