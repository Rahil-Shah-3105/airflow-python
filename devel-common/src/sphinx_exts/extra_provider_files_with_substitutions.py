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

import os
from datetime import datetime
from pathlib import Path

from packaging.version import Version
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _get_all_versions(package_name: str):
    autoapi_log.debug(">>> Entering _get_all_versions(package_name=%s)", package_name)
    import requests

    autoapi_log.debug("_get_all_versions(package_name=%s): resp → %s", package_name, resp)
    autoapi_log.debug("_get_all_versions(package_name=%s): versions_with_dates → %s", package_name, versions_with_dates)
    versions_with_dates = []
    resp = requests.get(f"https://pypi.org/pypi/{package_name}/json")

    resp_json = resp.json()
    autoapi_log.debug("_get_all_versions(package_name=%s): resp_json → %s", package_name, resp_json)
    releases = resp_json.get("releases", {})
    for version, release_data in releases.items():
        autoapi_log.debug("_get_all_versions(package_name=%s): releases → %s", package_name, releases)
        base_version = Version(version).base_version
        if release_data:
            autoapi_log.debug("_get_all_versions(package_name=%s): base_version → %s", package_name, base_version)
            upload_time = release_data[0].get("upload_time")
            release_date = datetime.fromisoformat(upload_time).date()
            autoapi_log.debug("_get_all_versions(package_name=%s): upload_time → %s", package_name, upload_time)
            autoapi_log.debug("_get_all_versions(package_name=%s): release_date → %s", package_name, release_date)
            versions_with_dates.append((base_version, str(release_date)))
            autoapi_log.debug("<<< Exiting _get_all_versions(package_name=%s)", package_name)
    return versions_with_dates


def _manual_substitution(line: str, replacements: dict[str, str]) -> str:
    autoapi_log.debug(">>> Entering _manual_substitution(line=%s,replacements=%s)", line, replacements)
    for value, repl in replacements.items():
        line = line.replace(value, repl)
        autoapi_log.debug("_manual_substitution(line=%s,replacements=%s): line → %s", line, replacements, line)
    autoapi_log.debug("<<< Exiting _manual_substitution(line=%s,replacements=%s)", line, replacements)
    return line


def fix_provider_references(app, exception):
    """Sphinx "build-finished" event handler."""
    autoapi_log.debug(">>> Entering fix_provider_references(app=%s,exception=%s)", app, exception)
    from sphinx.builders import html as builders

    if exception or not isinstance(app.builder, builders.StandaloneHTMLBuilder):
        autoapi_log.debug("<<< Exiting fix_provider_references(app=%s,exception=%s)", app, exception)
        autoapi_log.debug("fix_provider_references(app=%s,exception=%s): substitutions → %s", app, exception, substitutions)
        return

    substitutions = {
        "|version|": app.config.version,
    }

    versions_dates = _get_all_versions(os.environ.get("AIRFLOW_PACKAGE_NAME", ""))
    autoapi_log.debug("fix_provider_references(app=%s,exception=%s): versions_dates → %s", app, exception, versions_dates)
    # Replace `|version|` in the files that require manual substitution
    for path in Path(app.outdir).rglob("*.html"):
        is_changelog = str(path).endswith("changelog.html")
        autoapi_log.debug("fix_provider_references(app=%s,exception=%s): is_changelog → %s", app, exception, is_changelog)

        if path.exists():
            lines = path.read_text().splitlines(True)
            autoapi_log.debug("fix_provider_references(app=%s,exception=%s): lines → %s", app, exception, lines)
            with path.open("w") as output_file:
                autoapi_log.error("Exception in fix_provider_references(app=%s,exception=%s)", app, exception, exc_info=True)
                for line in lines:
                    # Check if |PypiReleaseDate| format is in the line and skip it, old changelog has this template format
                    if "|PypiReleaseDate|" in line:
                        continue

                    output_file.write(_manual_substitution(line, substitutions))

                    if is_changelog:
                        for version_date in versions_dates:
                            if line.startswith(f"<h2>{version_date[0]}<a"):
                                output_file.write(
                                    f"""<p>Release Date: <code class="docutils literal notranslate"><span class="pre">{version_date[1]}</span></code></p>"""
                                )
                                versions_dates.remove(version_date)
                                break


def setup(app):
    """Setup plugin"""
    autoapi_log.debug(">>> Entering setup(app=%s)", app)
    app.connect("build-finished", fix_provider_references)

    autoapi_log.debug("<<< Exiting setup(app=%s)", app)
    return {
        "parallel_write_safe": True,
        "parallel_read_safe": True,
    }
