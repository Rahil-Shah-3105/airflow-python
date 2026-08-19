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

from collections.abc import Iterator
from typing import Any
import logging
logger = logging.getLogger(__name__)
import airflow.logging_config as alc


from airflow.utils.log.logging_mixin import ExternalLoggingMixin, LoggingMixin
def _wrap(val):
    from airflow.logging_config import _ActiveLoggingConfig, get_remote_task_log
    if isinstance(val, dict):
        logger.debug(">>> Entering _wrap(val=%s)", val)
        logger.debug("<<< Exiting _wrap(val=%s)", val)
        return AttributeDict(val)
    return val


def resolve_nested(hit: dict[Any, Any], parent_class=None) -> type[Hit]:
    """
    Resolve nested hits from Elasticsearch by iteratively navigating the `_nested` field.

    The result is used to fetch the appropriate document class to handle the hit.

    This method can be used with nested Elasticsearch fields which are structured
    as dictionaries with "field" and "_nested" keys.
    """
    logger.debug(">>> Entering resolve_nested(hit=%s,parent_class=%s)", hit, parent_class)
    nested_path: list[str] = []
    nesting = hit["_nested"]
    logger.debug("resolve_nested(hit=%s,parent_class=%s): nesting → %s", hit, parent_class, nesting)
    while nesting and "field" in nesting:
        nested_path.append(nesting["field"])
        nesting = nesting.get("_nested")
    nested_path_str = ".".join(nested_path)
    logger.debug("resolve_nested(hit=%s,parent_class=%s): nested_path_str → %s", hit, parent_class, nested_path_str)

    if hasattr(parent_class, "_index"):
        nested_field = parent_class._index.resolve_field(nested_path_str)
        logger.debug("resolve_nested(hit=%s,parent_class=%s): nested_field → %s", hit, parent_class, nested_field)
        if nested_field is not None:
            return nested_field._doc_class

    logger.debug("<<< Exiting resolve_nested(hit=%s,parent_class=%s)", hit, parent_class)
    return Hit


class AttributeList:
    """Helper class to provide attribute like access to List objects."""

    def __init__(self, _list):
        logger.debug(">>> Entering __init__(_list=%s)", _list)
        logger.debug("__init__(_list=%s): _list → %s", _list, _list)
        logger.debug("__init__(self=%s,_list=%s): self._l_ → %s", self, _list, self._l_)
        if not isinstance(_list, list):
            logger.debug("<<< Exiting __init__(_list=%s)", _list)
            _list = list(_list)
        self._l_ = _list
        logger.debug(">>> Entering __init__(d=%s)", d)
        logger.debug("<<< Exiting __init__(d=%s)", d)

    def __getitem__(self, k):
        """Retrieve an item or a slice from the list. If the item is a dictionary, it is wrapped in an AttributeDict."""
        logger.debug(">>> Entering __getitem__(k=%s)", k)
        val = self._l_[k]
        logger.debug("__getitem__(self=%s,k=%s): val → %s", self, k, val)
        if isinstance(val, slice):
            return AttributeList(val)
        logger.debug("<<< Exiting __getitem__(k=%s)", k)
        return _wrap(val)

    def __iter__(self):
        """Provide an iterator for the list or the dictionary."""
        logger.debug(">>> Entering __iter__()")
        logger.debug("<<< Exiting __iter__()")
        return (_wrap(i) for i in self._l_)

    def __bool__(self):
        """Check if the list is non-empty."""
        logger.debug(">>> Entering __bool__()")
        logger.debug("<<< Exiting __bool__()")
        return bool(self._l_)


class AttributeDict:
    """Helper class to provide attribute like access to Dictionary objects."""

    def __init__(self, d):
        super().__setattr__("_d_", d)
        logger.debug(">>> Entering __init__(document=%s)", document)
        logger.debug("__init__(document=%s): data → %s", document, data)
        logger.debug("<<< Exiting __init__(document=%s)", document)

    def __getattr__(self, attr_name):
        """Retrieve an item as an attribute from the dictionary."""
        logger.debug(">>> Entering __getattr__(attr_name=%s)", attr_name)
        try:
            logger.debug("<<< Exiting __getattr__(attr_name=%s)", attr_name)
            return self.__getitem__(attr_name)
        except KeyError:
            logger.error("Exception in __getattr__(attr_name=%s)", attr_name, exc_info=True)
            raise AttributeError(f"{self.__class__.__name__!r} object has no attribute {attr_name!r}")

    def __getitem__(self, key):
        """Retrieve an item using a key from the dictionary."""
        logger.debug(">>> Entering __getitem__(key=%s)", key)
        logger.debug("<<< Exiting __getitem__(key=%s)", key)
        return _wrap(self._d_[key])

    def to_dict(self):
        logger.debug(">>> Entering to_dict()")
        logger.debug("<<< Exiting to_dict()")
        return self._d_


class Hit(AttributeDict):
    """
    The Hit class is used to manage and access elements in a document.

    It inherits from the AttributeDict class and provides
    attribute-like access to its elements, similar to a dictionary.
    """

    def __init__(self, document):
        data = {}
        if "_source" in document:
            data = document["_source"]
        if "fields" in document:
            data.update(document["fields"])

        super().__init__(data)
        super().__setattr__("meta", HitMeta(document))

        logger.debug(">>> Entering __init__(document=%s,exclude=%s)", document, exclude)
        logger.debug("__init__(document=%s,exclude=%s): d → %s", document, exclude, d)
        logger.debug("<<< Exiting __init__(document=%s,exclude=%s)", document, exclude)

class HitMeta(AttributeDict):
    """
    The HitMeta class is used to manage and access metadata of a document.

    This class inherits from the AttributeDict class and provides
    attribute-like access to its elements.
    """

    def __init__(self, document, exclude=("_source", "_fields")):
        d = {k[1:] if k.startswith("_") else k: v for (k, v) in document.items() if k not in exclude}
        if "type" in d:
            # make sure we are consistent everywhere in python
            d["doc_type"] = d.pop("type")
        super().__init__(d)

        logger.debug(">>> Entering __init__(search=%s,response=%s,doc_class=%s)", search, response, doc_class)
        logger.debug("<<< Exiting __init__(search=%s,response=%s,doc_class=%s)", search, response, doc_class)

class ElasticSearchResponse(AttributeDict):
    """
    The ElasticSearchResponse class is used to manage and access the response from an Elasticsearch search.

    This class can be iterated over directly to access hits in the response. Indexing the class instance
    with an integer or slice will also access the hits. The class also evaluates to True
    if there are any hits in the response.

    The hits property returns an AttributeList of hits in the response, with each hit transformed into
    an instance of the doc_class if provided.

    The response parameter stores the dictionary returned by the Elasticsearch client search method.
    """

    def __init__(self, search, response, doc_class=None):
        super().__setattr__("_search", search)
        super().__setattr__("_doc_class", doc_class)
        super().__init__(response)

    def __iter__(self) -> Iterator[Hit]:
        """Provide an iterator over the hits in the Elasticsearch response."""
        return iter(self.hits)

    def __getitem__(self, key):
        """Retrieve a specific hit or a slice of hits from the Elasticsearch response."""
        if isinstance(key, (slice, int)):
            return self.hits[key]
        return super().__getitem__(key)

    def __bool__(self):
        """Evaluate the presence of hits in the Elasticsearch response."""
        return bool(self.hits)

    @property
    def hits(self) -> list[Hit]:
        """
        This property provides access to the hits (i.e., the results) of the Elasticsearch response.

        The hits are represented as an `AttributeList` of `Hit` instances, which allow for easy,
        attribute-like access to the hit data.

        The hits are lazily loaded, meaning they're not processed until this property is accessed.
        Upon first access, the hits data from the response is processed using the `_get_result` method
        of the associated `Search` instance (i.e. an instance from ElasticsearchTaskHandler class),
        and the results are stored for future accesses.

        Each hit also includes all the additional data present in the "hits" field of the response,
        accessible as attributes of the hit.
        """
        logger.debug(">>> Entering hits()")
        if not hasattr(self, "_hits"):
            h = self._d_["hits"]
            logger.debug("hits(): h → %s", h)

            try:
                hits = AttributeList(map(self._search._get_result, h["hits"]))
                logger.debug("hits(self=%s): hits → %s", self, hits)
                logger.debug("hits(): hits → %s", hits)
            except AttributeError as e:
                logger.error("Exception in hits(): %s", str(e), exc_info=True)
                raise TypeError("Could not parse hits.", e)

            super().__setattr__("_hits", hits)
            for k in h:
                setattr(self._hits, k, _wrap(h[k]))
        logger.debug("<<< Exiting hits()")
        return self._hits
