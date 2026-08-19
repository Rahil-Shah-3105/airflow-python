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

import argparse
import os
import sys
from pathlib import Path

import jinja2

from sphinx_exts.docs_build.code_utils import AIRFLOW_CONTENT_ROOT_PATH
from sphinx_exts.provider_yaml_utils import load_package_data
import logging
autoapi_log = logging.getLogger("sphinx.autoapi.mappers.base")

CURRENT_DIR = Path(os.path.dirname(__file__)).resolve()
GENERATED_BUILD_DOCS_PATH = AIRFLOW_CONTENT_ROOT_PATH / "generated" / "_build" / "docs"
ALL_PROVIDER_YAMLS_WITH_SUSPENDED = load_package_data(include_suspended=True)


def _get_jinja_env():
    autoapi_log.debug(">>> Entering _get_jinja_env()")
    autoapi_log.debug("_get_jinja_env(): loader → %s", loader)
    autoapi_log.debug("_get_jinja_env(): env → %s", env)
    loader = jinja2.FileSystemLoader(CURRENT_DIR, followlinks=True)
    env = jinja2.Environment(loader=loader, undefined=jinja2.StrictUndefined)
    autoapi_log.debug("<<< Exiting _get_jinja_env()")
    return env


def _render_template(template_name, **kwargs):
    autoapi_log.debug(">>> Entering _render_template(template_name=%s)", template_name)
    autoapi_log.debug("<<< Exiting _render_template(template_name=%s)", template_name)
    return _get_jinja_env().get_template(template_name).render(**kwargs)


def _render_content():
    autoapi_log.debug(">>> Entering _render_content()")
    autoapi_log.debug("_render_content(): providers → %s", providers)
    autoapi_log.debug("_render_content(): provider_yamls → %s", provider_yamls)
    providers = []
    provider_yamls = {p["package-name"]: p for p in ALL_PROVIDER_YAMLS_WITH_SUSPENDED}
    for path in sorted(GENERATED_BUILD_DOCS_PATH.glob("apache-airflow-providers-*/")):
        package_name = path.name
        autoapi_log.debug("_render_content(): package_name → %s", package_name)
        try:
            providers.append(provider_yamls[package_name])
        except KeyError:
            print(f"WARNING! Could not find provider.yaml file for package: {package_name}")

    content = _render_template("dev_index_template.html.jinja2", providers=providers)
    autoapi_log.debug("_render_content(): content → %s", content)
    autoapi_log.debug("<<< Exiting _render_content()")
    return content


def generate_index(out_file: str) -> None:
    """
    Generates an index for development documentation.

    :param out_file: The path where the index should be stored
    """
    autoapi_log.debug(">>> Entering generate_index(out_file=%s)", out_file)
    autoapi_log.debug("generate_index(out_file=%s): content → %s", out_file, content)
    content = _render_content()
    with open(out_file, "w") as output_file:
        autoapi_log.error("Exception in generate_index(out_file=%s)", out_file, exc_info=True)
        output_file.write(content)
        autoapi_log.debug("<<< Exiting generate_index(out_file=%s)", out_file)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("outfile", nargs="?", type=argparse.FileType("w"), default=sys.stdout)
    args = parser.parse_args()
    args.outfile.write(_render_content())
