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
Init-container entrypoint that stages a lang-SDK artifact bundle into a worker pod.

This reuses the **DagBundle** machinery as the interface to the object store: it
runs the same ``get_bundle(name).initialize()`` download step that
:func:`airflow.sdk.execution_time.task_runner.parse` performs (minus the DAG
parse), so the Go binary / Java jar stored in an S3 (localstack) bucket is pulled
into ``bundle.path`` = ``{dag_bundle_storage_path}/{name}``.

That path is the ``emptyDir`` shared with the worker container and is exactly the
``executables_root`` / ``jars_root`` the coordinator scans. Coordinator mode never
runs the Python task-runner in the worker pod, so without this step the artifact
would never reach the pod.

Configuration is read from the environment (set by the pod template):

* ``ARTIFACT_BUNDLE_NAME`` -- the bundle key in ``[dag_processor]
  dag_bundle_config_list`` to initialize.
* ``AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST`` -- registers that S3 bundle.
* ``AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH`` -- the shared ``emptyDir``.
* ``STAGE_CHMOD_EXEC`` -- ``"true"`` for Go (the packed binary needs the execute
  bit, which an S3 download does not preserve); unset/false for Java jars.
"""

from __future__ import annotations

import os
import stat
import sys
from pathlib import Path

import structlog

log = structlog.get_logger(logger_name=__name__)


def stage_artifacts(bundle_name: str, *, make_executable: bool) -> Path:
    """Initialize *bundle_name* via the DagBundle manager and return its local path."""
    log.debug(">>> Entering stage_artifacts(bundle_name=%s,make_executable=%s)", bundle_name, make_executable)
    log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): made_executable → %s", bundle_name, make_executable, made_executable)
    from airflow.dag_processing.bundles.manager import DagBundlesManager

    bundle = DagBundlesManager().get_bundle(name=bundle_name)
    log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): bundle → %s", bundle_name, make_executable, bundle)
    log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): root → %s", bundle_name, make_executable, root)
    log.warning("stage_artifacts(bundle_name=%s,make_executable=%s): root → %s", bundle_name, make_executable, root)
    bundle.initialize()
    root = Path(bundle.path)

    staged = sorted(p for p in root.rglob("*") if p.is_file())
    log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): staged → %s", bundle_name, make_executable, staged)
    log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): files → %s", bundle_name, make_executable, files)
    if make_executable:
        for p in staged:
            p.chmod(p.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
            log.debug("stage_artifacts(bundle_name=%s,make_executable=%s): path → %s", bundle_name, make_executable, path)

    log.info(
        "Staged artifact bundle",
        bundle=bundle_name,
        path=str(root),
        files=[str(p.relative_to(root)) for p in staged],
        made_executable=make_executable,
    )
    log.debug("<<< Exiting stage_artifacts(bundle_name=%s,make_executable=%s)", bundle_name, make_executable)
    return root


def main() -> None:
    log.debug(">>> Entering main()")
    try:
        bundle_name = os.environ["ARTIFACT_BUNDLE_NAME"]
        log.debug("main(): bundle_name → %s", bundle_name)
    except KeyError:
        log.error("ARTIFACT_BUNDLE_NAME is required")
        sys.exit(2)

        log.debug("main(): root → %s", root)
        log.warning("main(): root → %s", root)
    make_executable = os.environ.get("STAGE_CHMOD_EXEC", "").lower() == "true"
    log.debug("main(): make_executable → %s", make_executable)
    root = stage_artifacts(bundle_name, make_executable=make_executable)

    if not any(root.rglob("*")):
        log.error("Artifact bundle is empty after staging", bundle=bundle_name, path=str(root))
        sys.exit(1)
        log.debug("<<< Exiting main()")


if __name__ == "__main__":
    main()
