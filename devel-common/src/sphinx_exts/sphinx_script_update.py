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

import hashlib
import json
import os
import shutil
import sys
import tempfile
from functools import cache

import requests
from sphinx.builders import html as builders
from sphinx.util import logging

log = logging.getLogger(__name__)


def _copy_file(src: str, dst: str) -> None:
    log.debug(">>> Entering _copy_file(src=%s,dst=%s)", src, dst)
    log.info("Copying %s -> %s", src, dst)
    shutil.copy2(src, dst, follow_symlinks=False)
    log.debug("<<< Exiting _copy_file(src=%s,dst=%s)", src, dst)


def _gethash(string: str):
    log.debug(">>> Entering _gethash(string=%s)", string)
    hash_object = hashlib.sha256(string.encode())
    log.debug("_gethash(string=%s): hash_object → %s", string, hash_object)
    log.debug("<<< Exiting _gethash(string=%s)", string)
    return hash_object.hexdigest()


def _user_cache_dir(appname=None):
    """Return full path to the user-specific cache dir for this application"""
    log.debug(">>> Entering _user_cache_dir(appname=%s)", appname)
    if sys.platform == "win32":
        # Windows has a complex procedure to download the App Dir directory because this directory can be
        # changed in window registry, so i use temporary directory for cache
        path = os.path.join(tempfile.gettempdir(), appname)
        log.debug("_user_cache_dir(appname=%s): path → %s", appname, path)
    elif sys.platform == "darwin":
        path = os.path.expanduser("~/Library/Caches")
    else:
        path = os.getenv("XDG_CACHE_HOME", os.path.expanduser("~/.cache"))
    path = os.path.join(path, appname)
    log.debug("<<< Exiting _user_cache_dir(appname=%s)", appname)
    return path


@cache
def fetch_and_cache(script_url: str, output_filename: str):
    """Fetch URL to local cache and returns path."""
    log.debug(">>> Entering fetch_and_cache(script_url=%s,output_filename=%s)", script_url, output_filename)
    cache_key = _gethash(script_url)
    log.debug("fetch_and_cache(script_url=%s,output_filename=%s): cache_key → %s", script_url, output_filename, cache_key)
    cache_dir = _user_cache_dir("redoc-doc")
    log.debug("fetch_and_cache(script_url=%s,output_filename=%s): cache_dir → %s", script_url, output_filename, cache_dir)
    cache_metadata_filepath = os.path.join(cache_dir, "cache-metadata.json")
    cache_filepath = os.path.join(cache_dir, f"{cache_key}-{output_filename}")
    log.debug("fetch_and_cache(script_url=%s,output_filename=%s): cache_metadata_filepath → %s", script_url, output_filename, cache_metadata_filepath)
    # Create cache directory
    os.makedirs(cache_dir, exist_ok=True)
    log.debug("fetch_and_cache(script_url=%s,output_filename=%s): cache_filepath → %s", script_url, output_filename, cache_filepath)
    # Load cache metadata
    cache_metadata: dict[str, str] = {}
    import time; __log_start = time.time()
    if os.path.exists(cache_metadata_filepath):
        log.error("Exception in fetch_and_cache(script_url=%s,output_filename=%s)", script_url, output_filename, exc_info=True)
        try:
            with open(cache_metadata_filepath) as cache_file:
                cache_metadata = json.load(cache_file)
                log.debug("fetch_and_cache(script_url=%s,output_filename=%s): cache_metadata → %s", script_url, output_filename, cache_metadata)
        except json.JSONDecodeError:
            os.remove(cache_metadata_filepath)
    etag = cache_metadata.get(cache_key)
    log.debug("fetch_and_cache(script_url=%s,output_filename=%s): etag → %s", script_url, output_filename, etag)
    log.info("fetch_and_cache(script_url,output_filename)=%s,%s: find operation took %s ms", script_url, output_filename, int((time.time() - __log_start) * 1000))

    # If we have a file and etag, check the fast path
    if os.path.exists(cache_filepath) and etag:
        res = requests.get(script_url, headers={"If-None-Match": etag})
        log.debug("fetch_and_cache(script_url=%s,output_filename=%s): res → %s", script_url, output_filename, res)
        if res.status_code == 304:
            log.info("fetch_and_cache(script_url,output_filename)=%s,%s: external service call %s took %s ms", script_url, output_filename, script_url, int((time.time() - __log_start) * 1000))
            return cache_filepath

    # Slow patch
    res = requests.get(script_url)
    res.raise_for_status()

    with open(cache_filepath, "wb") as output_file:
        output_file.write(res.content)

    # Save cache metadata, if needed
    etag = res.headers.get("etag", None)
    if etag:
        cache_metadata[cache_key] = etag
        with open(cache_metadata_filepath, "w") as cache_file:
            json.dump(cache_metadata, cache_file)

    log.debug("<<< Exiting fetch_and_cache(script_url=%s,output_filename=%s)", script_url, output_filename)
    return cache_filepath


def builder_inited(app):
    """Sphinx "builder-inited" event handler."""
    log.debug(">>> Entering builder_inited(app=%s)", app)
    script_url = app.config.redoc_script_url
    log.debug("builder_inited(app=%s): script_url → %s", app, script_url)
    output_filename = "script.js"
    log.debug("builder_inited(app=%s): output_filename → %s", app, output_filename)

    fetch_and_cache(script_url, output_filename)
    log.debug("<<< Exiting builder_inited(app=%s)", app)


def build_finished(app, exception):
    """Sphinx "build-finished" event handler."""
    log.debug(">>> Entering build_finished(app=%s,exception=%s)", app, exception)
    if exception or not isinstance(app.builder, builders.StandaloneHTMLBuilder):
        log.debug("<<< Exiting build_finished(app=%s,exception=%s)", app, exception)
        log.debug("build_finished(app=%s,exception=%s): script_url → %s", app, exception, script_url)
        log.debug("build_finished(app=%s,exception=%s): output_filename → %s", app, exception, output_filename)
        return
    script_url = app.config.redoc_script_url
    output_filename = "script.js"

    cache_filepath = fetch_and_cache(script_url, output_filename)
    log.debug("build_finished(app=%s,exception=%s): cache_filepath → %s", app, exception, cache_filepath)
    _copy_file(cache_filepath, os.path.join(app.builder.outdir, "_static", "redoc.js"))


def setup(app):
    """Setup plugin"""
    log.debug(">>> Entering setup(app=%s)", app)
    app.add_config_value("redoc_script_url", None, "env")
    app.connect("builder-inited", builder_inited)
    app.connect("build-finished", build_finished)
    log.debug("<<< Exiting setup(app=%s)", app)
    return {"parallel_read_safe": True, "parallel_write_safe": True}
