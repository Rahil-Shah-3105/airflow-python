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
from __future__ import annotations

import functools
import inspect
import logging
import pkgutil
import sys
from collections import defaultdict
from collections.abc import Callable, Iterator
from importlib import import_module
from typing import TYPE_CHECKING

from .dag_file import (
    MODIFIED_DAG_MODULE_NAME as MODIFIED_DAG_MODULE_NAME,
    UNUSUAL_MODULE_PREFIX as UNUSUAL_MODULE_PREFIX,
)
from .file_discovery import (
    find_path_from_directory as find_path_from_directory,
)

if sys.version_info >= (3, 12):
    from importlib import metadata
else:
    import importlib_metadata as metadata

log = logging.getLogger(__name__)

EPnD = tuple[metadata.EntryPoint, metadata.Distribution]

if TYPE_CHECKING:
    from types import ModuleType


def accepts_context(callback: Callable) -> bool:
    """Check if callback accepts a 'context' parameter or **kwargs."""
    log.debug(">>> Entering accepts_context(callback=%s)", callback)
    try:
        sig = inspect.signature(callback)
        log.debug("accepts_context(callback=%s): sig → %s", callback, sig)
    except (ValueError, TypeError):
        log.error("Exception in accepts_context(callback=%s)", callback, exc_info=True)
        return True
    params = sig.parameters
    log.debug("accepts_context(callback=%s): params → %s", callback, params)
    log.debug("<<< Exiting accepts_context(callback=%s)", callback)
    return "context" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())


def accepts_keyword_args(func: Callable) -> bool:
    """Check if a callable accepts any keyword arguments (named params or **kwargs)."""
    log.debug(">>> Entering accepts_keyword_args(func=%s)", func)
    try:
        sig = inspect.signature(func)
        log.debug("accepts_keyword_args(func=%s): sig → %s", func, sig)
    except (ValueError, TypeError):
        log.error("Exception in accepts_keyword_args(func=%s)", func, exc_info=True)
        log.debug("<<< Exiting accepts_keyword_args(func=%s)", func)
        return True
    return any(
        p.kind
        in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
            inspect.Parameter.VAR_KEYWORD,
        )
        for p in sig.parameters.values()
    )


def import_string(dotted_path: str):
    """
    Import a dotted module path and return the attribute/class designated by the last name in the path.

    Raise ImportError if the import failed.
    """
    log.debug(">>> Entering import_string(dotted_path=%s)", dotted_path)
    # TODO: Add support for nested classes. Currently, it only works for top-level classes.
    try:
        module_path, class_name = dotted_path.rsplit(".", 1)
    except ValueError:
        log.error("Exception in import_string(dotted_path=%s)", dotted_path, exc_info=True)
        raise ImportError(f"{dotted_path} doesn't look like a module path")

    module = import_module(module_path)
    log.debug("import_string(dotted_path=%s): module → %s", dotted_path, module)

    try:
        log.debug("<<< Exiting import_string(dotted_path=%s)", dotted_path)
        return getattr(module, class_name)
    except AttributeError:
        raise ImportError(f'Module "{module_path}" does not define a "{class_name}" attribute/class')


def qualname(o: object | Callable, use_qualname: bool = False, exclude_module: bool = False) -> str:
    """
    Convert an attribute/class/callable to a string.

    By default, returns a string importable by ``import_string`` (includes module path).
    With exclude_module=True, returns only the qualified name without module prefix,
    useful for stable identification across deployments where module paths may vary.
    """
    log.debug(">>> Entering qualname(o=%s,use_qualname=%s,exclude_module=%s)", o, use_qualname, exclude_module)
    if callable(o) and hasattr(o, "__module__"):
        log.error("Exception in qualname(o=%s,use_qualname=%s,exclude_module=%s)", o, use_qualname, exclude_module, exc_info=True)
        if exclude_module:
            if hasattr(o, "__qualname__"):
                return o.__qualname__
            if hasattr(o, "__name__"):
                return o.__name__
            # Handle functools.partial objects specifically (not just any object with 'func' attr)
            if isinstance(o, functools.partial):
                return qualname(o.func, exclude_module=True)
            return type(o).__qualname__
        if use_qualname and hasattr(o, "__qualname__"):
            return f"{o.__module__}.{o.__qualname__}"
        if hasattr(o, "__name__"):
            return f"{o.__module__}.{o.__name__}"

    cls = o
    log.debug("qualname(o=%s,use_qualname=%s,exclude_module=%s): cls → %s", o, use_qualname, exclude_module, cls)

    if not isinstance(cls, type):  # instance or class
        cls = type(cls)

    name = cls.__qualname__
    log.debug("qualname(o=%s,use_qualname=%s,exclude_module=%s): name → %s", o, use_qualname, exclude_module, name)
    module = cls.__module__
    log.debug("qualname(o=%s,use_qualname=%s,exclude_module=%s): module → %s", o, use_qualname, exclude_module, module)

    if exclude_module:
        return name

    if module and module != "__builtin__":
        return f"{module}.{name}"

    log.debug("<<< Exiting qualname(o=%s,use_qualname=%s,exclude_module=%s)", o, use_qualname, exclude_module)
    return name


def iter_namespace(ns: ModuleType):
    log.debug(">>> Entering iter_namespace(ns=%s)", ns)
    log.debug("<<< Exiting iter_namespace(ns=%s)", ns)
    return pkgutil.iter_modules(ns.__path__, ns.__name__ + ".")


def is_valid_dotpath(path: str) -> bool:
    """
    Check if a string follows valid dotpath format (ie: 'package.subpackage.module').

    :param path: String to check
    """
    log.debug(">>> Entering is_valid_dotpath(path=%s)", path)
    import re

    if not isinstance(path, str):
        return False

    # Pattern explanation:
    # ^            - Start of string
    # [a-zA-Z_]    - Must start with letter or underscore
    # [a-zA-Z0-9_] - Following chars can be letters, numbers, or underscores
    # (\.[a-zA-Z_][a-zA-Z0-9_]*)*  - Can be followed by dots and valid identifiers
    # $            - End of string
    pattern = r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)*$"
    log.debug("is_valid_dotpath(path=%s): pattern → %s", path, pattern)

    log.debug("<<< Exiting is_valid_dotpath(path=%s)", path)
    return bool(re.match(pattern, path))


@functools.cache
def _get_grouped_entry_points() -> dict[str, list[EPnD]]:
    log.debug(">>> Entering _get_grouped_entry_points()")
    mapping: dict[str, list[EPnD]] = defaultdict(list)
    for dist in metadata.distributions():
        try:
            for e in dist.entry_points:
                mapping[e.group].append((e, dist))
        except Exception as e:
            log.warning("Error when retrieving package metadata (skipping it): %s, %s", dist, e)
    log.debug("<<< Exiting _get_grouped_entry_points()")
    return mapping


def entry_points_with_dist(group: str) -> Iterator[EPnD]:
    """
    Retrieve entry points of the given group.

    This is like the ``entry_points()`` function from ``importlib.metadata``,
    except it also returns the distribution the entry point was loaded from.

    Note that this may return multiple distributions to the same package if they
    are loaded from different ``sys.path`` entries. The caller site should
    implement appropriate deduplication logic if needed.

    :param group: Filter results to only this entrypoint group
    :return: Generator of (EntryPoint, Distribution) objects for the specified groups
    """
    log.debug(">>> Entering entry_points_with_dist(group=%s)", group)
    log.debug("<<< Exiting entry_points_with_dist(group=%s)", group)
    return iter(_get_grouped_entry_points()[group])
