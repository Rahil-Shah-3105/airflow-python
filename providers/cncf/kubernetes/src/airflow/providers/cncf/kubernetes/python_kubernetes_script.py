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
"""Utilities for using the kubernetes decorator."""

from __future__ import annotations

import os
from collections import deque

from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape
from jinja2.nativetypes import NativeEnvironment
import logging
log = logging.getLogger(__name__)


def _balance_parens(after_decorator):
    log.debug(">>> Entering _balance_parens(after_decorator=%s)", after_decorator)
    num_paren = 1
    log.debug("_balance_parens(after_decorator=%s): num_paren → %s", after_decorator, num_paren)
    after_decorator = deque(after_decorator)
    log.debug("_balance_parens(after_decorator=%s): after_decorator → %s", after_decorator, after_decorator)
    after_decorator.popleft()
    while num_paren:
        current = after_decorator.popleft()
        log.debug("_balance_parens(after_decorator=%s): current → %s", after_decorator, current)
        if current == "(":
            num_paren += 1
        elif current == ")":
            num_paren -= 1
    log.debug("<<< Exiting _balance_parens(after_decorator=%s)", after_decorator)
    return "".join(after_decorator)


def remove_task_decorator(python_source: str, task_decorator_name: str) -> str:
    """
    Remove @task.kubernetes or similar as well as @setup and @teardown.

    :param python_source: python source code
    :param task_decorator_name: the task decorator name
    """
    log.debug(">>> Entering remove_task_decorator(python_source=%s,task_decorator_name=%s)", python_source, task_decorator_name)

    log.debug("<<< Exiting remove_task_decorator(python_source=%s,task_decorator_name=%s)", python_source, task_decorator_name)
    def _remove_task_decorator(py_source, decorator_name):
        log.debug(">>> Entering _remove_task_decorator(py_source=%s,decorator_name=%s)", py_source, decorator_name)
        if decorator_name not in py_source:
            return python_source
        split = python_source.split(decorator_name)
        log.debug("_remove_task_decorator(py_source=%s,decorator_name=%s): split → %s", py_source, decorator_name, split)
        before_decorator, after_decorator = split[0], split[1]
        if after_decorator[0] == "(":
            after_decorator = _balance_parens(after_decorator)
            log.debug("_remove_task_decorator(py_source=%s,decorator_name=%s): after_decorator → %s", py_source, decorator_name, after_decorator)
        if after_decorator[0] == "\n":
            after_decorator = after_decorator[1:]
        log.debug("<<< Exiting _remove_task_decorator(py_source=%s,decorator_name=%s)", py_source, decorator_name)
        return before_decorator + after_decorator

    decorators = ["@setup", "@teardown", task_decorator_name]
    for decorator in decorators:
        python_source = _remove_task_decorator(python_source, decorator)
    return python_source


def write_python_script(
    jinja_context: dict,
    filename: str,
    render_template_as_native_obj: bool = False,
):
    """
    Render the python script to a file to execute in the virtual environment.

    :param jinja_context: The jinja context variables to unpack and replace with its placeholders in the
        template file.
    :param filename: The name of the file to dump the rendered script to.
    :param render_template_as_native_obj: If ``True``, rendered Jinja template would be converted
        to a native Python object
    """
    template_loader = FileSystemLoader(searchpath=os.path.dirname(__file__))
    template_env: Environment
    if render_template_as_native_obj:
        template_env = NativeEnvironment(loader=template_loader, undefined=StrictUndefined)
    else:
        template_env = Environment(
            loader=template_loader,
            undefined=StrictUndefined,
            autoescape=select_autoescape(["html", "xml"]),
        )
    template = template_env.get_template("python_kubernetes_script.jinja2")
    template.stream(**jinja_context).dump(filename)
