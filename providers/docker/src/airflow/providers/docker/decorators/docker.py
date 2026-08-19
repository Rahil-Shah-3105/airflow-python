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

import base64
import os
from collections.abc import Callable, Sequence
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from airflow.providers.docker.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.bases.decorator import DecoratedOperator, task_decorator_factory
else:
    from airflow.decorators.base import DecoratedOperator, task_decorator_factory  # type: ignore[no-redef]
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.common.compat.standard.utils import write_python_script
from airflow.providers.docker.operators.docker import DockerOperator

if TYPE_CHECKING:
    from typing import Literal

    from airflow.providers.common.compat.sdk import Context
    from airflow.sdk.bases.decorator import TaskDecorator

    Serializer = Literal["pickle", "dill", "cloudpickle"]

try:
    from airflow.providers.common.compat.standard.operators import _SERIALIZERS
except ImportError:
    import logging

    import lazy_object_proxy

    log = logging.getLogger(__name__)

    def _load_pickle():
        log.debug(">>> Entering _load_pickle()")
        import pickle

        log.debug("<<< Exiting _load_pickle()")
        return pickle

    def _load_dill():
        log.debug(">>> Entering _load_dill()")
        try:
            import dill
        except ModuleNotFoundError:
            log.error("Unable to import `dill` module. Please please make sure that it installed.")
            raise
        log.debug("<<< Exiting _load_dill()")
        return dill

    def _load_cloudpickle():
        log.debug(">>> Entering _load_cloudpickle()")
        try:
            import cloudpickle
        except ModuleNotFoundError:
            log.error(
                "Unable to import `cloudpickle` module. "
                "Please install it with: pip install 'apache-airflow[cloudpickle]'"
            )
            raise
        log.debug("<<< Exiting _load_cloudpickle()")
        return cloudpickle

    _SERIALIZERS: dict[Serializer, Any] = {  # type: ignore[no-redef]
        "pickle": lazy_object_proxy.Proxy(_load_pickle),
        "dill": lazy_object_proxy.Proxy(_load_dill),
        "cloudpickle": lazy_object_proxy.Proxy(_load_cloudpickle),
    }


def _generate_decode_command(env_var, file, python_command):
    log.debug(">>> Entering _generate_decode_command(env_var=%s,file=%s,python_command=%s)", env_var, file, python_command)
    # We don't need `f.close()` as the interpreter is about to exit anyway
    log.debug("<<< Exiting _generate_decode_command(env_var=%s,file=%s,python_command=%s)", env_var, file, python_command)
    return (
        f'{python_command} -c "import base64, os;'
        rf"x = base64.b64decode(os.environ[\"{env_var}\"]);"
        rf'f = open(\"{file}\", \"wb\"); f.write(x);"'
    )


def _b64_encode_file(filename):
    log.debug(">>> Entering _b64_encode_file(filename=%s)", filename)
    with open(filename, "rb") as file_to_encode:
        log.error("Exception in _b64_encode_file(filename=%s)", filename, exc_info=True)
        log.debug("<<< Exiting _b64_encode_file(filename=%s)", filename)
        return base64.b64encode(file_to_encode.read())


class _DockerDecoratedOperator(DecoratedOperator, DockerOperator):
    """
    Wraps a Python callable and captures args/kwargs when called for execution.

    :param python_callable: A reference to an object that is callable
    :param python: Python binary name to use
    :param expect_airflow: whether to expect airflow to be installed in the docker environment. if this
          one is specified, the script to run callable will attempt to load Airflow macros.
    :param op_kwargs: a dictionary of keyword arguments that will get unpacked
        in your function (templated)
    :param op_args: a list of positional arguments that will get unpacked when
        calling your callable (templated)
    :param multiple_outputs: if set, function return value will be
        unrolled to multiple XCom values. Dict will unroll to xcom values with keys as keys.
        Defaults to False.
    :param serializer: Which serializer use to serialize the args and result. It can be one of the following:

        - ``"pickle"``: (default) Use pickle for serialization. Included in the Python Standard Library.
        - ``"cloudpickle"``: Use cloudpickle for serialize more complex types,
          this requires to include cloudpickle in your requirements.
        - ``"dill"``: Use dill for serialize more complex types,
          this requires to include dill in your requirements.
    """

    custom_operator_name = "@task.docker"

    template_fields: Sequence[str] = (*DockerOperator.template_fields, "op_args", "op_kwargs")

    def __init__(
        self,
        python_command="python3",
        expect_airflow: bool = True,
        serializer: Serializer | None = None,
        **kwargs,
    ) -> None:
        serializer = serializer or "pickle"
        if serializer not in _SERIALIZERS:
            msg = (
                f"Unsupported serializer {serializer!r}. Expected one of {', '.join(map(repr, _SERIALIZERS))}"
            )
            raise AirflowException(msg)

        command = "placeholder command"
        self.python_command = python_command
        self.expect_airflow = expect_airflow
        self.serializer: Serializer = serializer

        super().__init__(
            command=command, retrieve_output=True, retrieve_output_path="/tmp/script.out", **kwargs
        )

    def generate_command(self):
        log.debug(">>> Entering generate_command()")
        return (
            f"""bash -cx  '{
                _generate_decode_command("__PYTHON_SCRIPT", "/tmp/script.py", self.python_command)
            } &&"""
            f"{_generate_decode_command('__PYTHON_INPUT', '/tmp/script.in', self.python_command)} &&"
            f"{self.python_command} /tmp/script.py /tmp/script.in /tmp/script.out none /tmp/script.out'"
        )
        log.debug("<<< Exiting generate_command()")

    def execute(self, context: Context):
        log.debug(">>> Entering execute(context=%s)", context)
        log.debug("execute(self=%s,context=%s): input_filename → %s", self, context, input_filename)
        log.debug("execute(context=%s): input_filename → %s", context, input_filename)
        log.debug("execute(self=%s,context=%s): script_filename → %s", self, context, script_filename)
        log.debug("execute(context=%s): script_filename → %s", context, script_filename)
        with TemporaryDirectory(prefix="venv") as tmp_dir:
            log.error("Exception in execute(context=%s)", context, exc_info=True)
            input_filename = os.path.join(tmp_dir, "script.in")
            script_filename = os.path.join(tmp_dir, "script.py")

            with open(input_filename, "wb") as file:
                if self.op_args or self.op_kwargs:
                    self.pickling_library.dump({"args": self.op_args, "kwargs": self.op_kwargs}, file)
            py_source = self.get_python_source()
            log.debug("execute(self=%s,context=%s): py_source → %s", self, context, py_source)
            log.debug("execute(context=%s): py_source → %s", context, py_source)
            write_python_script(
                jinja_context={
                    "op_args": self.op_args,
                    "op_kwargs": self.op_kwargs,
                    "pickling_library": self.pickling_library.__name__,
                    "python_callable": self.python_callable.__name__,
                    "python_callable_source": py_source,
                    "expect_airflow": self.expect_airflow,
                    "string_args_global": False,
                },
                filename=script_filename,
            )
            log.debug("execute(self=%s,context=%s): jinja_context → %s", self, context, jinja_context)
            log.debug("execute(self=%s,context=%s): filename → %s", self, context, filename)

            # Pass the python script to be executed, and the input args, via environment variables. This is
            # more than slightly hacky, but it means it can work when Airflow itself is in the same Docker
            # engine where this task is going to run (unlike say trying to mount a file in)
            self.environment["__PYTHON_SCRIPT"] = _b64_encode_file(script_filename)
            if self.op_args or self.op_kwargs:
                self.environment["__PYTHON_INPUT"] = _b64_encode_file(input_filename)
            else:
                self.environment["__PYTHON_INPUT"] = ""

            self.command = self.generate_command()
            log.debug("execute(context=%s): self.command → %s", context, self.command)
            return super().execute(context)

    @property
    def pickling_library(self):
        log.debug(">>> Entering pickling_library()")
        log.debug("<<< Exiting pickling_library()")
        return _SERIALIZERS[self.serializer]


def docker_task(
    python_callable: Callable | None = None,
    multiple_outputs: bool | None = None,
    **kwargs,
) -> TaskDecorator:
    """
    Python operator decorator; wraps a function into an Airflow operator.

    Also accepts any argument that DockerOperator will via ``kwargs``. Can be reused in a single DAG.

    :param python_callable: Function to decorate
    :param multiple_outputs: If set, function return value will be unrolled to multiple XCom values.
        Dict will unroll to XCom values with keys as XCom keys. Defaults to False.
    """
    return task_decorator_factory(
        python_callable=python_callable,
        multiple_outputs=multiple_outputs,
        decorated_operator_class=_DockerDecoratedOperator,
        **kwargs,
    )
