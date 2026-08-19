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
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")


def _manual_substitution(line: str, replacements: dict[str, str]) -> str:
    autoapi_log.debug(">>> Entering _manual_substitution(line=%s,replacements=%s)", line, replacements)
    for value, repl in replacements.items():
        line = line.replace(f"|{value}|", repl)
        autoapi_log.debug("_manual_substitution(line=%s,replacements=%s): line → %s", line, replacements, line)
    autoapi_log.debug("<<< Exiting _manual_substitution(line=%s,replacements=%s)", line, replacements)
    return line


def build_postprocess(app, exception):
    """Sphinx "build-finished" event handler."""
    autoapi_log.debug(">>> Entering build_postprocess(app=%s,exception=%s)", app, exception)
    from sphinx.builders import html as builders

    if exception or not isinstance(app.builder, builders.StandaloneHTMLBuilder):
        autoapi_log.debug("<<< Exiting build_postprocess(app=%s,exception=%s)", app, exception)
        return

    global_substitutions = app.config.global_substitutions
    autoapi_log.debug("build_postprocess(app=%s,exception=%s): global_substitutions → %s", app, exception, global_substitutions)

    # Replace `|version|` in the docker-compose.yaml that requires manual substitutions
    for path in app.config.html_extra_with_substitutions:
        with open(path) as file:
            autoapi_log.error("Exception in build_postprocess(app=%s,exception=%s)", app, exception, exc_info=True)
            with open(os.path.join(app.outdir, os.path.basename(path)), "w") as output_file:
                for line in file:
                    output_file.write(_manual_substitution(line, global_substitutions))

    # Replace `|version|` in the installation files that requires manual substitutions (in links)
    for path in app.config.manual_substitutions_in_generated_html:
        with open(os.path.join(app.outdir, os.path.dirname(path), os.path.basename(path))) as input_file:
            content = input_file.readlines()
            autoapi_log.debug("build_postprocess(app=%s,exception=%s): content → %s", app, exception, content)
        with open(
            os.path.join(app.outdir, os.path.dirname(path), os.path.basename(path)), "w"
        ) as output_file:
            for line in content:
                output_file.write(_manual_substitution(line, global_substitutions))


def setup(app):
    """Setup plugin"""
    autoapi_log.debug(">>> Entering setup(app=%s)", app)
    app.connect("build-finished", build_postprocess)

    app.add_config_value("html_extra_with_substitutions", [], "html", [str])
    app.add_config_value("manual_substitutions_in_generated_html", [], "html", [str])
    app.add_config_value("global_substitutions", {}, "html", [dict])

    autoapi_log.debug("<<< Exiting setup(app=%s)", app)
    return {
        "parallel_write_safe": True,
        "parallel_read_safe": True,
    }
