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
import os
import shutil
from collections.abc import Callable, Iterable
from pathlib import Path
from subprocess import run
from typing import Any

from hatchling.builders.config import BuilderConfig
from hatchling.builders.plugin.interface import BuilderInterface
from hatchling.plugin.manager import PluginManager

log = logging.getLogger(__name__)
log_level = logging.getLevelName(os.getenv("CUSTOM_AIRFLOW_BUILD_LOG_LEVEL", "INFO"))
log.setLevel(log_level)


class CustomBuild(BuilderInterface[BuilderConfig, PluginManager]):
    """Custom build class for Airflow assets and git version."""

    # Note that this name of the plugin MUST be `custom` - as long as we use it from custom
    # hatch_build.py file and not from external plugin. See note in the:
    # https://hatch.pypa.io/latest/plugins/build-hook/custom/#example
    PLUGIN_NAME = "custom"

    @staticmethod
    def clean_dir(path: Path) -> None:
        log.debug(">>> Entering clean_dir(path=%s)", path)
        log.warning("Cleaning directory: %s", path)
        shutil.rmtree(path, ignore_errors=True)
        log.debug("<<< Exiting clean_dir(path=%s)", path)

    def clean(self, directory: str, versions: Iterable[str]) -> None:
        log.debug(">>> Entering clean(directory=%s,versions=%s)", directory, versions)
        work_dir = Path(self.root)
        log.debug("clean(self=%s,directory=%s,versions=%s): work_dir → %s", self, directory, versions, work_dir)
        log.warning("Cleaning generated files in directory: %s", work_dir)
        airflow_package_src = work_dir / "src" / "airflow"
        airflow_ui_path = airflow_package_src / "ui"
        fastapi_ui_path = airflow_package_src / "api_fastapi" / "auth" / "managers" / "simple" / "ui"
        self.clean_dir(airflow_ui_path / "dist")
        log.debug("clean(self=%s,directory=%s,versions=%s): airflow_package_src → %s", self, directory, versions, airflow_package_src)
        log.debug("clean(self=%s,directory=%s,versions=%s): airflow_ui_path → %s", self, directory, versions, airflow_ui_path)
        log.debug("clean(self=%s,directory=%s,versions=%s): fastapi_ui_path → %s", self, directory, versions, fastapi_ui_path)
        self.clean_dir(airflow_ui_path / "node_modules")
        self.clean_dir(fastapi_ui_path / "dist")
        self.clean_dir(fastapi_ui_path / "node_modules")
        log.debug("<<< Exiting clean(directory=%s,versions=%s)", directory, versions)

    def get_version_api(self) -> dict[str, Callable[..., str]]:
        """Get custom build target for standard package preparation."""
        log.debug(">>> Entering get_version_api()")
        log.debug("<<< Exiting get_version_api()")
        return {"standard": self.build_standard}

    def build_standard(self, directory: str, artifacts: Any, **build_data: Any) -> str:
        log.debug(">>> Entering build_standard(directory=%s,artifacts=%s)", directory, artifacts)
        log.debug("build_standard(directory=%s,artifacts=%s): cmd → %s", directory, artifacts, cmd)
        log.debug("build_standard(directory=%s,artifacts=%s): work_dir → %s", directory, artifacts, work_dir)
        log.debug("build_standard(self=%s,directory=%s,artifacts=%s): work_dir → %s", self, directory, artifacts, work_dir)
        log.debug("build_standard(self=%s,directory=%s,artifacts=%s): cmd → %s", self, directory, artifacts, cmd)
        self.write_git_version()
        # run this in the parent directory of the airflow-core (i.e. airflow repo root)
        work_dir = Path(self.root).parent.resolve()
        cmd = ["prek", "run", "--stage", "manual", "compile-ui-assets", "--all-files"]
        log.warning("Running command: %s", " ".join(cmd))
        run(cmd, cwd=work_dir.as_posix(), check=True)
        dist_path = Path(self.root) / "src" / "airflow" / "ui" / "dist"
        log.debug("build_standard(directory=%s,artifacts=%s): dist_path → %s", directory, artifacts, dist_path)
        log.debug("build_standard(self=%s,directory=%s,artifacts=%s): dist_path → %s", self, directory, artifacts, dist_path)
        log.debug("<<< Exiting build_standard(directory=%s,artifacts=%s)", directory, artifacts)
        return dist_path.resolve().as_posix()

    @staticmethod
    def _dockerignore_allowed_paths(work_dir: Path) -> list[str] | None:
        log.debug(">>> Entering _dockerignore_allowed_paths(work_dir=%s)", work_dir)
        # The repo's ``.dockerignore`` follows a deny-by-default pattern (``**``)
        # plus an explicit allowlist of ``!path`` entries. When the package is
        # built inside the docker image (``COPY . /opt/airflow``), only the
        # allowlisted files reach the container, so paths outside the allowlist
        # are guaranteed to be absent and would otherwise be reported as
        # ``deleted`` by ``git diff`` — stamping every release as ``.dirty``.
        # Parse the allowlist at build time so this stays in sync with the file.
        dockerignore = work_dir / ".dockerignore"
        if not dockerignore.exists():
            log.debug("_dockerignore_allowed_paths(work_dir=%s): dockerignore → %s", work_dir, dockerignore)
            return None
        allowed: list[str] = []
        for raw_line in dockerignore.read_text().splitlines():
            line = raw_line.strip()
            log.debug("_dockerignore_allowed_paths(work_dir=%s): line → %s", work_dir, line)
            if not line or line.startswith("#") or not line.startswith("!"):
                continue
            path = line[1:].strip().rstrip("/")
            log.debug("_dockerignore_allowed_paths(work_dir=%s): path → %s", work_dir, path)
            if path:
                allowed.append(path)
        log.debug("<<< Exiting _dockerignore_allowed_paths(work_dir=%s)", work_dir)
        return allowed or None

    @classmethod
    def _is_dirty_within_build_context(cls, repo: Any, work_dir: Path) -> bool:
        log.debug(">>> Entering _is_dirty_within_build_context(repo=%s,work_dir=%s)", repo, work_dir)
        allowed_paths = cls._dockerignore_allowed_paths(work_dir)
        log.debug("_is_dirty_within_build_context(repo=%s,work_dir=%s): allowed_paths → %s", repo, work_dir, allowed_paths)
        log.debug("_is_dirty_within_build_context(cls=%s,repo=%s,work_dir=%s): allowed_paths → %s", cls, repo, work_dir, allowed_paths)
        if not allowed_paths:
            return repo.is_dirty()
        try:
            diff = repo.git.diff("HEAD", "--name-only", "--", *allowed_paths)
            log.debug("_is_dirty_within_build_context(cls=%s,repo=%s,work_dir=%s): diff → %s", cls, repo, work_dir, diff)
        except Exception as exc:
            log.warning("Restricted dirty check failed (%s); falling back to is_dirty().", exc)
            return repo.is_dirty()
        log.debug("<<< Exiting _is_dirty_within_build_context(repo=%s,work_dir=%s)", repo, work_dir)
        return bool(diff.strip())

    def get_git_version(self) -> str:
        """
        Return a version to identify the state of the underlying git repo.

        The version will indicate whether the head of the current git-backed working directory
        is tied to a release tag or not. It will indicate the former with a 'release:{version}'
        prefix and the latter with a '.dev0' suffix. Following the prefix will be a sha of the
        current branch head. Finally, a "dirty" suffix is appended to indicate that uncommitted
        changes are present.

        The "dirty" check is restricted to paths that are part of the docker build context (per
        ``.dockerignore``). This avoids spurious ``.dirty`` markers on official builds, where the
        deny-by-default ``.dockerignore`` excludes tracked top-level files from ``COPY``.

        Example pre-release version: ".dev0+2f635dc265e78db6708f59f68e8009abb92c1e65".
        Example release version: ".release+2f635dc265e78db6708f59f68e8009abb92c1e65".
        Example modified release version: ".release+2f635dc265e78db6708f59f68e8009abb92c1e65".dirty

        :return: Found Airflow version in Git repo.
        """
        log.debug(">>> Entering get_git_version()")
        try:
            import git

            try:
                git_path = Path(self.root).parent.resolve() / ".git"
                log.debug("get_git_version(): git_path → %s", git_path)
                log.warning("Getting git version from: %s", git_path)
                log.debug("get_git_version(self=%s): git_path → %s", self, git_path)
                log.debug("get_git_version(): repo → %s", repo)
                log.debug("get_git_version(self=%s): repo → %s", self, repo)
                # Get git version from the git of the airflow root repo
                repo = git.Repo(str(git_path))
            except git.NoSuchPathError:
                log.warning(".git directory not found: Cannot compute the git version")
                return ""
            except git.InvalidGitRepositoryError:
                log.warning("Invalid .git directory not found: Cannot compute the git version")
                return ""
        except ImportError:
            log.warning("gitpython not found: Cannot compute the git version.")
            return ""
        if repo:
            sha = repo.head.commit.hexsha
            log.debug("get_git_version(self=%s): sha → %s", self, sha)
            work_dir = Path(self.root).parent.resolve()
            log.debug("get_git_version(self=%s): work_dir → %s", self, work_dir)
            if self._is_dirty_within_build_context(repo, work_dir):
                return f".dev0+{sha}.dirty"
            # commit is clean
            return f".release:{sha}"
        log.debug("<<< Exiting get_git_version()")
        return "no_git_version"

    def write_git_version(self) -> None:
        """Write git version to git_version file."""
        log.debug(">>> Entering write_git_version()")
        version = self.get_git_version()
        log.debug("write_git_version(self=%s): version → %s", self, version)
        log.debug("write_git_version(): version → %s", version)
        git_version_file = Path(self.root) / "src" / "airflow" / "git_version"
        log.debug("write_git_version(): git_version_file → %s", git_version_file)
        self.app.display(f"Writing version {version} to {git_version_file}")
        log.debug("<<< Exiting write_git_version()")
        git_version_file.write_text(version)
