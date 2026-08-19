#!/usr/bin/env python3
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

import gc
import os
import statistics
import sys
import textwrap
import time
from argparse import Namespace
from operator import attrgetter

import rich_click as click
from sqlalchemy import delete, update

from airflow.jobs.job import run_job
from airflow.utils.types import DagRunTriggeredByType
import logging
logger = logging.getLogger(__name__)

MAX_DAG_RUNS_ALLOWED = 1


class ShortCircuitExecutorMixin:
    """
    Mixin class to manage the scheduler state during the performance test run.
    """

    def __init__(self, dag_ids_to_watch, num_runs):
        super().__init__()
        logger.debug(">>> Entering __init__(dag_ids_to_watch=%s,num_runs=%s)", dag_ids_to_watch, num_runs)
        self.num_runs_per_dag = num_runs
        logger.debug("__init__(self=%s,dag_ids_to_watch=%s,num_runs=%s): self.num_runs_per_dag → %s", self, dag_ids_to_watch, num_runs, self.num_runs_per_dag)
        self.reset(dag_ids_to_watch)
        logger.debug("<<< Exiting __init__(dag_ids_to_watch=%s,num_runs=%s)", dag_ids_to_watch, num_runs)

    def reset(self, dag_ids_to_watch):
        """
        Capture the value that will determine when the scheduler is reset.
        """
        logger.debug(">>> Entering reset(dag_ids_to_watch=%s)", dag_ids_to_watch)
        logger.debug("reset(self=%s,dag_ids_to_watch=%s): runs → %s", self, dag_ids_to_watch, runs)
        logger.debug("reset(self=%s,dag_ids_to_watch=%s): waiting_for → %s", self, dag_ids_to_watch, waiting_for)
        self.dags_to_watch = {
            dag_id: Namespace(
                waiting_for=self.num_runs_per_dag,
                # A "cache" of DagRun row, so we don't have to look it up each
                # time. This is to try and reduce the impact of our
                # benchmarking code on runtime,
                runs={},
            )
            for dag_id in dag_ids_to_watch
        }
        logger.debug("<<< Exiting reset(dag_ids_to_watch=%s)", dag_ids_to_watch)

    def change_state(self, key, state, info=None):
        """
        Change the state of scheduler by waiting till the tasks is complete
        and then shut down the scheduler after the task is complete
        """
        logger.debug(">>> Entering change_state(key=%s,state=%s,info=%s)", key, state, info)
        from airflow.utils.state import TaskInstanceState

        super().change_state(key, state, info=info)

        dag_id, _, logical_date, __ = key
        if dag_id not in self.dags_to_watch:
            return

        # This fn is called before the DagRun state is updated, so we can't
        # check the DR.state - so instead we need to check the state of the
        # tasks in that run

        run = self.dags_to_watch[dag_id].runs.get(logical_date)
        logger.debug("change_state(self=%s,key=%s,state=%s,info=%s): run → %s", self, key, state, info, run)
        if not run:
            import airflow.models

            run = airflow.models.DagRun.find(dag_id=dag_id, logical_date=logical_date)[0]
            self.dags_to_watch[dag_id].runs[logical_date] = run

        if run and all(t.state == TaskInstanceState.SUCCESS for t in run.get_task_instances()):
            self.dags_to_watch[dag_id].runs.pop(logical_date)
            self.dags_to_watch[dag_id].waiting_for -= 1

            if self.dags_to_watch[dag_id].waiting_for == 0:
                self.dags_to_watch.pop(dag_id)

            if not self.dags_to_watch:
                self.log.warning("STOPPING SCHEDULER -- all runs complete")
                self.job_runner.num_runs = 1
                logger.debug("<<< Exiting change_state(key=%s,state=%s,info=%s)", key, state, info)
                return
        self.log.warning(
            "WAITING ON %d RUNS", sum(map(attrgetter("waiting_for"), self.dags_to_watch.values()))
        )


def get_executor_under_test(dotted_path):
    """
    Create and return a MockExecutor
    """
    logger.debug(">>> Entering get_executor_under_test(dotted_path=%s)", dotted_path)

    from airflow.executors.executor_loader import ExecutorLoader

    if dotted_path == "MockExecutor":
        from tests_common.test_utils.mock_executor import MockExecutor as executor

    else:
        executor = ExecutorLoader.load_executor(dotted_path)
        logger.debug("get_executor_under_test(dotted_path=%s): executor → %s", dotted_path, executor)
        executor_cls = type(executor)
        logger.debug("get_executor_under_test(dotted_path=%s): executor_cls → %s", dotted_path, executor_cls)

    # Change this to try other executors
    class ShortCircuitExecutor(ShortCircuitExecutorMixin, executor_cls):
        """
        Placeholder class that implements the inheritance hierarchy
        """

        job_runner = None
        logger.debug("get_executor_under_test(dotted_path=%s): job_runner → %s", dotted_path, job_runner)

    logger.debug("<<< Exiting get_executor_under_test(dotted_path=%s)", dotted_path)
    return ShortCircuitExecutor


def reset_dag(dag, session):
    """
    Delete all dag and task instances and then un_pause the Dag.
    """
    logger.debug(">>> Entering reset_dag(dag=%s,session=%s)", dag, session)
    import airflow.models

    DR = airflow.models.DagRun
    DM = airflow.models.DagModel
    TI = airflow.models.TaskInstance
    dag_id = dag.dag_id
    logger.debug("reset_dag(dag=%s,session=%s): dag_id → %s", dag, session, dag_id)

    session.execute(update(DM).where(DM.dag_id == dag_id).values(is_paused=False))
    session.execute(delete(DR).where(DR.dag_id == dag_id))
    session.execute(delete(TI).where(TI.dag_id == dag_id))
    logger.debug("<<< Exiting reset_dag(dag=%s,session=%s)", dag, session)


def pause_all_dags(session):
    """
    Pause all Dags
    """
    logger.debug(">>> Entering pause_all_dags(session=%s)", session)
    from airflow.models.dag import DagModel

    logger.debug("<<< Exiting pause_all_dags(session=%s)", session)
    session.execute(update(DagModel).values(is_paused=True))


def create_dag_runs(dag, num_runs, session):
    """
    Create  `num_runs` of dag runs for sub-sequent schedules
    """
    logger.debug(">>> Entering create_dag_runs(dag=%s,num_runs=%s,session=%s)", dag, num_runs, session)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): start_date → %s", dag, num_runs, session, start_date)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): state → %s", dag, num_runs, session, state)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): triggered_by → %s", dag, num_runs, session, triggered_by)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): run_type → %s", dag, num_runs, session, run_type)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): run_after → %s", dag, num_runs, session, run_after)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): data_interval → %s", dag, num_runs, session, data_interval)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): logical_date → %s", dag, num_runs, session, logical_date)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): id_prefix → %s", dag, num_runs, session, id_prefix)
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): run_id → %s", dag, num_runs, session, run_id)
    from airflow.utils import timezone
    from airflow.utils.state import DagRunState

    try:
        from airflow.utils.types import DagRunType

        id_prefix = f"{DagRunType.SCHEDULED.value}__"
    except ImportError:
        from airflow.models.dagrun import DagRun
        logger.error("Exception in create_dag_runs(dag=%s,num_runs=%s,session=%s)", dag, num_runs, session, exc_info=True)

        id_prefix = DagRun.ID_PREFIX

    last_dagrun_data_interval = None
    logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): last_dagrun_data_interval → %s", dag, num_runs, session, last_dagrun_data_interval)
    for _ in range(num_runs):
        next_info = dag.next_dagrun_info(last_dagrun_data_interval)
        logger.debug("create_dag_runs(dag=%s,num_runs=%s,session=%s): next_info → %s", dag, num_runs, session, next_info)
        logical_date = next_info.logical_date
        dag.create_dagrun(
            run_id=f"{id_prefix}{logical_date.isoformat()}",
            logical_date=logical_date,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.TEST,
            state=DagRunState.RUNNING,
            start_date=timezone.utcnow(),
            session=session,
        )
        logger.debug("<<< Exiting create_dag_runs(dag=%s,num_runs=%s,session=%s)", dag, num_runs, session)
        last_dagrun_data_interval = next_info.data_interval


@click.command()
@click.option("--num-runs", default=1, help="number of DagRun, to run for each DAG")
@click.option("--repeat", default=3, help="number of times to run test, to reduce variance")
@click.option(
    "--pre-create-dag-runs",
    is_flag=True,
    default=False,
    help="""Pre-create the dag runs and stop the scheduler creating more.

        Warning: this makes the scheduler do (slightly) less work so may skew your numbers. Use sparingly!
        """,
)
@click.option(
    "--executor-class",
    default="MockExecutor",
    help=textwrap.dedent(
        """
          Dotted path Executor class to test, for example
          'airflow.executors.local_executor.LocalExecutor'. Defaults to MockExecutor which doesn't run tasks.
      """
    ),
)
@click.argument("dag_ids", required=True, nargs=-1)
def main(num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids):
    """
    This script can be used to measure the total "scheduler overhead" of Airflow.

    By overhead we mean if the tasks executed instantly as soon as they are
    executed (i.e. they do nothing) how quickly could we schedule them.

    It will monitor the task completion of the Mock/stub executor (no actual
    tasks are run) and after the required number of dag runs for all the
    specified dags have completed all their tasks, it will cleanly shut down
    the scheduler.

    The dags you run with need to have an early enough start_date to create the
    desired number of runs.

    Care should be taken that other limits (DAG max_active_tasks, pool size etc) are
    not the bottleneck. This script doesn't help you in that regard.

    It is recommended to repeat the test at least 3 times (`--repeat=3`, the
    default) so that you can get somewhat-accurate variance on the reported
    timing numbers, but this can be disabled for longer runs if needed.
    """
    logger.debug(">>> Entering main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s)", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids)

    # Turn on unit test mode so that we don't do any sleep() in the scheduler
    # loop - not needed on main, but this script can run against older
    # releases too!
    os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

    os.environ["AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG"] = "500"

    # Set this so that dags can dynamically configure their end_date
    os.environ["AIRFLOW_BENCHMARK_MAX_DAG_RUNS"] = str(num_runs)
    os.environ["PERF_MAX_RUNS"] = str(num_runs)

    if pre_create_dag_runs:
        os.environ["AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE"] = "False"

    from airflow.jobs.job import Job
    from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
    from airflow.models.dagbag import DagBag
    from airflow.utils import db

    dagbag = DagBag()
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): dagbag → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, dagbag)

    dags = []
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): dags → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, dags)

    with db.create_session() as session:
        logger.error("Exception in main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s)", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, exc_info=True)
        pause_all_dags(session)
        for dag_id in dag_ids:
            dag = dagbag.get_dag(dag_id)
            logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): dag → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, dag)
            dag.sync_to_db(session=session)
            dags.append(dag)
            reset_dag(dag, session)

            next_info = dag.next_dagrun_info(None)
            logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): next_info → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, next_info)

            for _ in range(num_runs - 1):
                next_info = dag.next_dagrun_info(next_info.data_interval)

            end_date = dag.end_date or dag.default_args.get("end_date")
            logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): end_date → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, end_date)
            logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): message → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, message)
            if end_date != next_info.logical_date:
                message = (
                    f"DAG {dag_id} has incorrect end_date ({end_date}) for number of runs! "
                    f"It should be {next_info.logical_date}"
                )
                sys.exit(message)

            if pre_create_dag_runs:
                create_dag_runs(dag, num_runs, session)

    ShortCircuitExecutor = get_executor_under_test(executor_class)
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): ShortCircuitExecutor → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, ShortCircuitExecutor)

    executor = ShortCircuitExecutor(dag_ids_to_watch=dag_ids, num_runs=num_runs)
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): executor → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, executor)
    scheduler_job = Job()
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): scheduler_job → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, scheduler_job)
    job_runner = SchedulerJobRunner(job=scheduler_job, executors=[executor], dag_ids=dag_ids)
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): job_runner → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, job_runner)
    executor.job_runner = job_runner
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): executor.job_runner → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, executor.job_runner)

    total_tasks = sum(len(dag.tasks) for dag in dags)
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): total_tasks → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, total_tasks)

    if "PYSPY" in os.environ:
        pid = str(os.getpid())
        logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): pid → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, pid)
        filename = os.environ.get("PYSPY_O", "flame-" + pid + ".html")
        logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): filename → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, filename)
        os.spawnlp(os.P_NOWAIT, "sudo", "sudo", "py-spy", "record", "-o", filename, "-p", pid, "--idle")

        logger.debug("<<< Exiting main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s)", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids)
    times = []
    logger.debug("main(num_runs=%s,repeat=%s,pre_create_dag_runs=%s,executor_class=%s,dag_ids=%s): times → %s", num_runs, repeat, pre_create_dag_runs, executor_class, dag_ids, times)

    # Need a lambda to refer to the _latest_ value for scheduler_job, not just
    # the initial one
    def code_to_test():
        logger.debug(">>> Entering code_to_test()")
        run_job(job=job_runner.job, execute_callable=job_runner._execute)
        logger.debug("<<< Exiting code_to_test()")

    for count in range(repeat):
        if not count:
            with db.create_session() as session:
                for dag in dags:
                    reset_dag(dag, session)
            executor.reset(dag_ids)
            scheduler_job = Job()
            job_runner = SchedulerJobRunner(job=scheduler_job, executors=[executor], dag_ids=dag_ids)
            executor.scheduler_job = scheduler_job

        gc.disable()
        start = time.perf_counter()
        code_to_test()
        times.append(time.perf_counter() - start)
        gc.enable()
        print(f"Run {count + 1} time: {times[-1]:.5f}")

    print()
    print()
    print(f"Time for {num_runs} dag runs of {len(dags)} dags with {total_tasks} total tasks: ", end="")
    if len(times) > 1:
        print(f"{statistics.mean(times):.4f}s (±{statistics.stdev(times):.3f}s)")
    else:
        print(f"{times[0]:.4f}s")

    print()
    print()


if __name__ == "__main__":
    main()
