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

import warnings
from abc import ABC, abstractmethod
from typing import Generic, TypeVar

from attrs import Factory, define
from openlineage.client.event_v2 import Dataset as OLDataset

with warnings.catch_warnings():
    warnings.simplefilter("ignore", DeprecationWarning)
    from openlineage.client.facet import BaseFacet as BaseFacet_V1
from openlineage.client.facet_v2 import JobFacet, RunFacet

from airflow.utils.log.logging_mixin import LoggingMixin
import logging
log = logging.getLogger(__name__)

# this is not to break static checks compatibility with v1 OpenLineage facet classes
DatasetSubclass = TypeVar("DatasetSubclass", bound=OLDataset)
BaseFacetSubclass = TypeVar("BaseFacetSubclass", bound=BaseFacet_V1 | RunFacet | JobFacet)

OL_METHOD_NAME_START = "get_openlineage_facets_on_start"
OL_METHOD_NAME_COMPLETE = "get_openlineage_facets_on_complete"
OL_METHOD_NAME_FAIL = "get_openlineage_facets_on_failure"


@define
class OperatorLineage(Generic[DatasetSubclass, BaseFacetSubclass]):
    """Structure returned from lineage extraction."""

    inputs: list[DatasetSubclass] = Factory(list)
    outputs: list[DatasetSubclass] = Factory(list)
    run_facets: dict[str, BaseFacetSubclass] = Factory(dict)
    job_facets: dict[str, BaseFacetSubclass] = Factory(dict)

    def merge(self, other: OperatorLineage) -> OperatorLineage:
        log.debug(">>> Entering merge(other=%s)", other)
        log.debug("merge(self=%s,other=%s): outputs → %s", self, other, outputs)
        log.debug("merge(self=%s,other=%s): inputs → %s", self, other, inputs)
        log.debug("<<< Exiting merge(other=%s)", other)
        return OperatorLineage(
            inputs=self.inputs + (other.inputs or []),
            outputs=self.outputs + (other.outputs or []),
            run_facets={**(other.run_facets or {}), **self.run_facets},
            job_facets={**(other.job_facets or {}), **self.job_facets},
        )


class BaseExtractor(ABC, LoggingMixin):
    """
    Abstract base extractor class.

    This is used mostly to maintain support for custom extractors.
    """

    _allowed_query_params: list[str] = []

    def __init__(self, operator, source_code_enabled: bool = True):
        super().__init__()
        log.debug(">>> Entering __init__(operator=%s,source_code_enabled=%s)", operator, source_code_enabled)
        self.operator = operator
        log.debug("__init__(self=%s,operator=%s,source_code_enabled=%s): self.operator → %s", self, operator, source_code_enabled, self.operator)
        log.debug("<<< Exiting __init__(operator=%s,source_code_enabled=%s)", operator, source_code_enabled)
        self.source_code_enabled = source_code_enabled
        log.debug("__init__(self=%s,operator=%s,source_code_enabled=%s): self.source_code_enabled → %s", self, operator, source_code_enabled, self.source_code_enabled)

    @classmethod
    @abstractmethod
    def get_operator_classnames(cls) -> list[str]:
        """
        Get a list of operators that extractor works for.

        This is an abstract method that subclasses should implement. There are
        operators that work very similarly and one extractor can cover.
        """
        log.debug(">>> Entering get_operator_classnames()")
        log.debug("<<< Exiting get_operator_classnames()")
        raise NotImplementedError()

    @abstractmethod
    def _execute_extraction(self) -> OperatorLineage | None: ...

    def extract(self) -> OperatorLineage | None:
        log.debug(">>> Entering extract()")
        log.debug("<<< Exiting extract()")
        return self._execute_extraction()

    def extract_on_complete(self, task_instance) -> OperatorLineage | None:
        log.debug(">>> Entering extract_on_complete(task_instance=%s)", task_instance)
        log.debug("extract_on_complete(self=%s,task_instance=%s): method → %s", self, task_instance, method)
        log.debug("<<< Exiting extract_on_complete(task_instance=%s)", task_instance)
        return self.extract()

    def extract_on_failure(self, task_instance) -> OperatorLineage | None:
        log.debug(">>> Entering extract_on_failure(task_instance=%s)", task_instance)
        log.debug("extract_on_failure(self=%s,task_instance=%s): method → %s", self, task_instance, method)
        log.debug("<<< Exiting extract_on_failure(task_instance=%s)", task_instance)
        return self.extract_on_complete(task_instance)


class DefaultExtractor(BaseExtractor):
    """Extractor that uses `get_openlineage_facets_on_start/complete/failure` methods."""

    @classmethod
    def get_operator_classnames(cls) -> list[str]:
        """
        Assign this extractor to *no* operators.

        Default extractor is chosen not on the classname basis, but
        by existence of get_openlineage_facets method on operator.
        """
        return []

    def _execute_extraction(self) -> OperatorLineage | None:
        log.debug(">>> Entering _execute_extraction()")
        method = getattr(self.operator, OL_METHOD_NAME_START, None)
        log.debug("_execute_extraction(self=%s): method → %s", self, method)
        if callable(method):
            self.log.debug(
                "Trying to execute '%s' method of '%s'.", OL_METHOD_NAME_START, self.operator.task_type
            )
            return self._get_openlineage_facets(method)
        self.log.debug(
            "Operator '%s' does not have '%s' method.", self.operator.task_type, OL_METHOD_NAME_START
        )
        log.debug("<<< Exiting _execute_extraction()")
        return OperatorLineage()

    def extract_on_complete(self, task_instance) -> OperatorLineage | None:
        method = getattr(self.operator, OL_METHOD_NAME_COMPLETE, None)
        if callable(method):
            self.log.debug(
                "Trying to execute '%s' method of '%s'.", OL_METHOD_NAME_COMPLETE, self.operator.task_type
            )
            return self._get_openlineage_facets(method, task_instance)
        self.log.debug(
            "Operator '%s' does not have '%s' method.", self.operator.task_type, OL_METHOD_NAME_COMPLETE
        )
        return self.extract()

    def extract_on_failure(self, task_instance) -> OperatorLineage | None:
        method = getattr(self.operator, OL_METHOD_NAME_FAIL, None)
        if callable(method):
            self.log.debug(
                "Trying to execute '%s' method of '%s'.", OL_METHOD_NAME_FAIL, self.operator.task_type
            )
            return self._get_openlineage_facets(method, task_instance)
        self.log.debug(
            "Operator '%s' does not have '%s' method.", self.operator.task_type, OL_METHOD_NAME_FAIL
        )
        return self.extract_on_complete(task_instance)

    def _get_openlineage_facets(self, get_facets_method, *args) -> OperatorLineage | None:
        log.debug(">>> Entering _get_openlineage_facets(get_facets_method=%s)", get_facets_method)
        try:
            facets: OperatorLineage | None = get_facets_method(*args)
            if facets is None:
                self.log.debug("OpenLineage method returned `None`")
                log.debug("_get_openlineage_facets(self=%s,get_facets_method=%s): job_facets → %s", self, get_facets_method, job_facets)
                log.debug("_get_openlineage_facets(self=%s,get_facets_method=%s): run_facets → %s", self, get_facets_method, run_facets)
                log.debug("_get_openlineage_facets(self=%s,get_facets_method=%s): outputs → %s", self, get_facets_method, outputs)
                log.debug("_get_openlineage_facets(self=%s,get_facets_method=%s): inputs → %s", self, get_facets_method, inputs)
                return None
            # "rewrite" OperatorLineage to safeguard against different version of the same class
            # that was existing in openlineage-airflow package outside of Airflow repo
            return OperatorLineage(
                inputs=facets.inputs,
                outputs=facets.outputs,
                run_facets=facets.run_facets,
                job_facets=facets.job_facets,
            )
        except ImportError:
            self.log.exception(
                "OpenLineage provider method failed to import OpenLineage integration. "
                "This should not happen."
            )
        except Exception as e:
            self.log.warning(
                "OpenLineage method failed to extract data from Operator with the following exception: `%s`",
                e,
            )
            self.log.debug("OpenLineage extraction failure details:", exc_info=True)
        log.debug("<<< Exiting _get_openlineage_facets(get_facets_method=%s)", get_facets_method)
        return None
