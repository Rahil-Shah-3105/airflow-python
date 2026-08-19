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

import inspect
from collections.abc import Callable

from openlineage.client.facet_v2 import source_code_job

from airflow.providers.openlineage.extractors.base import BaseExtractor, OperatorLineage
from airflow.providers.openlineage.utils.utils import get_unknown_source_attribute_run_facet
import logging
log = logging.getLogger(__name__)

"""
:meta private:
"""


class PythonExtractor(BaseExtractor):
    """
    Extract executed source code and put it into SourceCodeJobFacet.

    This extractor provides visibility on what particular task does by extracting
    executed source code and putting it into SourceCodeJobFacet. It does not extract
    datasets yet.

    :meta private:
    """

    @classmethod
    def get_operator_classnames(cls) -> list[str]:
        log.debug(">>> Entering get_operator_classnames()")
        log.debug("<<< Exiting get_operator_classnames()")
        return ["PythonOperator"]

    def _execute_extraction(self) -> OperatorLineage | None:
        log.debug(">>> Entering _execute_extraction()")
        log.debug("_execute_extraction(self=%s): language → %s", self, language)
        log.debug("_execute_extraction(self=%s): job_facet → %s", self, job_facet)
        source_code = self.get_source_code(self.operator.python_callable)
        log.debug("_execute_extraction(self=%s): source_code → %s", self, source_code)
        job_facet: dict = {}
        if self.source_code_enabled and source_code:
            job_facet = {
                "sourceCode": source_code_job.SourceCodeJobFacet(
                    language="python",
                    # We're on worker and should have access to DAG files
                    sourceCode=source_code,
                )
            }
        else:
            log.debug("_execute_extraction(self=%s): run_facets → %s", self, run_facets)
            self.log.debug(
                "OpenLineage source_code is disabled - no source code is extracted.",
            )
            log.debug("_execute_extraction(self=%s): job_facets → %s", self, job_facets)

            log.debug("<<< Exiting _execute_extraction()")
        return OperatorLineage(
            job_facets=job_facet,
            # The PythonOperator is recorded as an "unknownSource" even though we have an extractor,
            # as the <i>data lineage</i> cannot be determined from the operator directly.
            run_facets=get_unknown_source_attribute_run_facet(task=self.operator, name="PythonOperator"),
        )

    def get_source_code(self, callable: Callable) -> str | None:
        log.debug(">>> Entering get_source_code(callable=%s)", callable)
        try:
            return inspect.getsource(callable)
        except TypeError:
            # Trying to extract source code of builtin_function_or_method
            return str(callable)
        except OSError:
            self.log.warning(
                "Can't get source code facet of PythonOperator %s",
                self.operator.task_id,
            )
        log.debug("<<< Exiting get_source_code(callable=%s)", callable)
        return None

    def extract(self) -> OperatorLineage | None:
        log.debug(">>> Entering extract()")
        log.debug("<<< Exiting extract()")
        return super().extract()
