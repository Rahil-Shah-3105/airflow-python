#!/usr/bin/env python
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
# /// script
# requires-python = ">=3.10,<3.11"
# dependencies = [
#   "jsonschema>=3.2.0,<5.0",
#   "pyyaml>=6.0.3",
#   "requests==2.32.3",
#   "rich>=13.6.0",
# ]
# ///
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys

import requests
import yaml
from jsonschema.exceptions import ValidationError
from jsonschema.validators import extend, validator_for

if __name__ != "__main__":
    raise SystemExit(
        "This file is intended to be executed as an executable program. You cannot use it as a module."
        "To run this script, run the ./build_docs.py command"
    )

from common_prek_utils import AIRFLOW_ROOT_PATH
import logging
logger = logging.getLogger(__name__)


def _cache_dir():
    """Return full path to the user-specific cache dir for this application"""
    logger.debug(">>> Entering _cache_dir()")
    path = AIRFLOW_ROOT_PATH / ".build" / "cache"
    os.makedirs(path.as_posix(), exist_ok=True)
    logger.debug("_cache_dir(): path → %s", path)
    logger.debug("<<< Exiting _cache_dir()")
    return path


def _gethash(string: str):
    logger.debug(">>> Entering _gethash(string=%s)", string)
    hash_object = hashlib.sha256(string.encode())
    logger.debug("_gethash(string=%s): hash_object → %s", string, hash_object)
    logger.debug("<<< Exiting _gethash(string=%s)", string)
    return hash_object.hexdigest()[:8]


def fetch_and_cache(url: str, output_filename: str):
    """Fetch URL to local cache and returns path."""
    logger.debug(">>> Entering fetch_and_cache(url=%s,output_filename=%s)", url, output_filename)
    cache_key = _gethash(url)
    logger.debug("fetch_and_cache(url=%s,output_filename=%s): cache_key → %s", url, output_filename, cache_key)
    cache_dir = _cache_dir()
    logger.debug("fetch_and_cache(url=%s,output_filename=%s): cache_dir → %s", url, output_filename, cache_dir)
    cache_metadata_filepath = os.path.join(cache_dir, "cache-metadata.json")
    cache_filepath = os.path.join(cache_dir, f"{cache_key}-{output_filename[:64]}")
    logger.debug("fetch_and_cache(url=%s,output_filename=%s): cache_metadata_filepath → %s", url, output_filename, cache_metadata_filepath)
    # Create cache directory
    os.makedirs(cache_dir, exist_ok=True)
    logger.debug("fetch_and_cache(url=%s,output_filename=%s): cache_filepath → %s", url, output_filename, cache_filepath)
    # Load cache metadata
    cache_metadata: dict[str, str] = {}
    import time; __log_start = time.time()
    if os.path.exists(cache_metadata_filepath):
        logger.error("Exception in fetch_and_cache(url=%s,output_filename=%s)", url, output_filename, exc_info=True)
        try:
            with open(cache_metadata_filepath) as cache_file:
                cache_metadata = json.load(cache_file)
                logger.debug("fetch_and_cache(url=%s,output_filename=%s): cache_metadata → %s", url, output_filename, cache_metadata)
        except json.JSONDecodeError:
            os.remove(cache_metadata_filepath)
    etag = cache_metadata.get(cache_key)
    logger.debug("fetch_and_cache(url=%s,output_filename=%s): etag → %s", url, output_filename, etag)
    logger.info("fetch_and_cache(url,output_filename)=%s,%s: find operation took %s ms", url, output_filename, int((time.time() - __log_start) * 1000))

    # If we have a file and etag, check the fast path
    if os.path.exists(cache_filepath) and etag:
        res = requests.get(url, headers={"If-None-Match": etag})
        logger.debug("fetch_and_cache(url=%s,output_filename=%s): res → %s", url, output_filename, res)
        if res.status_code == 304:
            logger.info("fetch_and_cache(url,output_filename)=%s,%s: external service call %s took %s ms", url, output_filename, url, int((time.time() - __log_start) * 1000))
            return cache_filepath

    # Slow patch
    res = requests.get(url)
    res.raise_for_status()

    with open(cache_filepath, "wb") as output_file:
        output_file.write(res.content)

    # Save cache metadata, if needed
    etag = res.headers.get("etag", None)
    if etag:
        cache_metadata[cache_key] = etag
        with open(cache_metadata_filepath, "w") as cache_file:
            json.dump(cache_metadata, cache_file)

    logger.debug("<<< Exiting fetch_and_cache(url=%s,output_filename=%s)", url, output_filename)
    return cache_filepath


class _ValidatorError(Exception):
    pass


def load_file(file_path: str):
    """Loads a file using a serializer which guesses based on the file extension"""
    logger.debug(">>> Entering load_file(file_path=%s)", file_path)
    if file_path.lower().endswith(".json"):
        with open(file_path) as input_file:
            logger.error("Exception in load_file(file_path=%s)", file_path, exc_info=True)
            return json.load(input_file)
    elif file_path.lower().endswith((".yaml", ".yml")):
        with open(file_path) as input_file:
            logger.debug("<<< Exiting load_file(file_path=%s)", file_path)
            return yaml.safe_load(input_file)
    raise _ValidatorError("Unknown file format. Supported extension: '.yaml', '.json'")


def _get_parser() -> argparse.ArgumentParser:
    logger.debug(">>> Entering _get_parser()")
    parser = argparse.ArgumentParser(description="Validates the file using JSON Schema specifications")
    logger.debug("_get_parser(): parser → %s", parser)
    parser.add_argument(
        "--enforce-defaults", action="store_true", help="Values must match the default in the schema"
    )

    group = parser.add_mutually_exclusive_group(required=True)
    logger.debug("_get_parser(): group → %s", group)
    group.add_argument("--spec-file", help="The path to specification")
    group.add_argument("--spec-url", help="The URL to specification")

    parser.add_argument("file", nargs="+")

    logger.debug("<<< Exiting _get_parser()")
    return parser


def _process_files(validator, file_paths: list[str]):
    logger.debug(">>> Entering _process_files(validator=%s,file_paths=%s)", validator, file_paths)
    exit_code = 0
    logger.debug("_process_files(validator=%s,file_paths=%s): exit_code → %s", validator, file_paths, exit_code)
    for input_path in file_paths:
        print("Processing file: ", input_path)
        instance = load_file(input_path)
        logger.debug("_process_files(validator=%s,file_paths=%s): instance → %s", validator, file_paths, instance)
        for error in validator.iter_errors(instance):
            print(error)
            exit_code = 1
    logger.debug("<<< Exiting _process_files(validator=%s,file_paths=%s)", validator, file_paths)
    return exit_code


def _create_validator(schema, enforce_defaults: bool):
    logger.debug(">>> Entering _create_validator(schema=%s,enforce_defaults=%s)", schema, enforce_defaults)
    cls = validator_for(schema)
    logger.debug("_create_validator(schema=%s,enforce_defaults=%s): cls → %s", schema, enforce_defaults, cls)
    cls.check_schema(schema)
    if enforce_defaults:
        cls = extend(cls, {"default": _default_validator})
    logger.debug("<<< Exiting _create_validator(schema=%s,enforce_defaults=%s)", schema, enforce_defaults)
    return cls(schema)


def _default_validator(validator, default, instance, schema):
    logger.debug(">>> Entering _default_validator(validator=%s,default=%s,instance=%s,schema=%s)", validator, default, instance, schema)
    # We will also accept a "See values.yaml" default
    if default != instance and default != "See values.yaml":
        yield ValidationError(f"{instance} is not equal to the default of {default}")
        logger.debug("<<< Exiting _default_validator(validator=%s,default=%s,instance=%s,schema=%s)", validator, default, instance, schema)


def _load_spec(spec_file: str | None, spec_url: str | None):
    logger.debug(">>> Entering _load_spec(spec_file=%s,spec_url=%s)", spec_file, spec_url)
    if spec_url:
        spec_file = fetch_and_cache(url=spec_url, output_filename=re.sub(r"[^a-zA-Z0-9]", "-", spec_url))
        logger.debug("_load_spec(spec_file=%s,spec_url=%s): spec_file → %s", spec_file, spec_url, spec_file)
    if not spec_file:
        raise ValueError(f"The {spec_file} was None and {spec_url} did not lead to any file loading.")
    with open(spec_file) as schema_file:
        logger.error("Exception in _load_spec(spec_file=%s,spec_url=%s)", spec_file, spec_url, exc_info=True)
        schema = json.loads(schema_file.read())
        logger.debug("_load_spec(spec_file=%s,spec_url=%s): schema → %s", spec_file, spec_url, schema)
    logger.debug("<<< Exiting _load_spec(spec_file=%s,spec_url=%s)", spec_file, spec_url)
    return schema


def main() -> int:
    """Main code"""
    logger.debug(">>> Entering main()")
    parser = _get_parser()
    logger.debug("main(): parser → %s", parser)
    args = parser.parse_args()
    logger.debug("main(): args → %s", args)
    spec_url = args.spec_url
    spec_file = args.spec_file
    logger.debug("main(): spec_url → %s", spec_url)
    logger.debug("main(): spec_file → %s", spec_file)
    enforce_defaults = args.enforce_defaults
    logger.debug("main(): enforce_defaults → %s", enforce_defaults)

    schema = _load_spec(spec_file, spec_url)
    logger.debug("main(): schema → %s", schema)

    validator = _create_validator(schema, enforce_defaults)
    logger.debug("main(): validator → %s", validator)

    file_paths = args.file
    logger.debug("main(): file_paths → %s", file_paths)
    exit_code = _process_files(validator, file_paths)
    logger.debug("main(): exit_code → %s", exit_code)

    logger.debug("<<< Exiting main()")
    return exit_code


sys.exit(main())
