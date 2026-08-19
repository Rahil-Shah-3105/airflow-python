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

import json
import os
import pathlib
import subprocess
import sys
from functools import cached_property

import boto3

from airflow_breeze.global_constants import PACKAGES_METADATA_EXCLUDE_NAMES
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.parallel import check_async_run_results, run_with_pool
import logging
logger = logging.getLogger(__name__)

PROVIDER_NAME_FORMAT = "apache-airflow-providers-{}"

NON_SHORT_NAME_PACKAGES = [
    "apache-airflow",
    "apache-airflow-ctl",
    "docker-stack",
    "helm-chart",
    "java-sdk",
    "task-sdk",
]


s3_client = boto3.client("s3")
cloudfront_client = boto3.client("cloudfront")


class VersionError:
    """Class to track version errors during processing."""

    version_error: bool = False

    @staticmethod
    def has_any_error() -> bool:
        logger.debug(">>> Entering has_any_error()")
        logger.debug("<<< Exiting has_any_error()")
        return VersionError.version_error

    @staticmethod
    def set_version_error(value: bool):
        logger.debug(">>> Entering set_version_error(value=%s)", value)
        VersionError.version_error = value
        logger.debug("set_version_error(value=%s): VersionError.version_error → %s", value, VersionError.version_error)
        logger.debug("<<< Exiting set_version_error(value=%s)", value)


def get_cloudfront_distribution(destination_location):
    logger.debug(">>> Entering get_cloudfront_distribution(destination_location=%s)", destination_location)
    if "live-docs" in destination_location:
        return "E26P75MP9PMULE"
    logger.debug("<<< Exiting get_cloudfront_distribution(destination_location=%s)", destination_location)
    return "E197MS0XRJC5F3"


class S3DocsPublish:
    def __init__(
        self,
        source_dir_path: str,
        destination_location: str,
        exclude_docs: str,
        dry_run: bool = False,
        overwrite: bool = False,
        parallelism: int = 1,
        skip_write_to_stable_folder: bool = False,
    ):
        self.source_dir_path = source_dir_path
        self.destination_location = destination_location
        self.exclude_docs = exclude_docs
        self.dry_run = dry_run
        self.overwrite = overwrite
        self.parallelism = parallelism
        self.source_dest_mapping: list[tuple[str, str]] = []
        self.skip_write_to_stable_folder = skip_write_to_stable_folder

    @cached_property
    def get_all_docs(self):
        logger.debug(">>> Entering get_all_docs()")
        console_print(f"[info]Getting all docs from {self.source_dir_path}\n")
        try:
            all_docs = os.listdir(self.source_dir_path)
            logger.debug("get_all_docs(self=%s): all_docs → %s", self, all_docs)
            logger.debug("get_all_docs(): all_docs → %s", all_docs)
        except FileNotFoundError:
            console_print(f"[error]No docs found in {self.source_dir_path}\n")
            sys.exit(1)
        logger.debug("<<< Exiting get_all_docs()")
        return all_docs

    @cached_property
    def get_all_excluded_docs(self):
        logger.debug(">>> Entering get_all_excluded_docs()")
        if not self.exclude_docs:
            return []
        excluded_docs = self.exclude_docs.split(" ")
        logger.debug("get_all_excluded_docs(self=%s): excluded_docs → %s", self, excluded_docs)

        # We remove `no-docs-excluded` string, this will be send from github workflows input as default value.
        if "no-docs-excluded" in excluded_docs:
            excluded_docs.remove("no-docs-excluded")
        logger.debug("<<< Exiting get_all_excluded_docs()")
        return excluded_docs

    @cached_property
    def get_all_eligible_docs(self):
        """
        It excludes the docs that are in the exclude list
        """
        logger.debug(">>> Entering get_all_eligible_docs()")
        non_eligible_docs = []
        logger.debug("get_all_eligible_docs(self=%s): non_eligible_docs → %s", self, non_eligible_docs)

        for excluded_doc in self.get_all_excluded_docs:
            if excluded_doc in NON_SHORT_NAME_PACKAGES:
                non_eligible_docs.append(excluded_doc)
                continue

            for doc in self.get_all_docs:
                excluded_provider_name = PROVIDER_NAME_FORMAT.format(excluded_doc.replace(".", "-"))
                logger.debug("get_all_eligible_docs(self=%s): excluded_provider_name → %s", self, excluded_provider_name)
                logger.debug("get_all_eligible_docs(): excluded_provider_name → %s", excluded_provider_name)
                if doc == excluded_provider_name:
                    non_eligible_docs.append(doc)
                    logger.debug("get_all_eligible_docs(): docs_to_process → %s", docs_to_process)
                    logger.debug("get_all_eligible_docs(self=%s): docs_to_process → %s", self, docs_to_process)
                    continue

        docs_to_process = list(set(self.get_all_docs) - set(non_eligible_docs))
        if not docs_to_process:
            console_print("[error]No eligible docs found, all docs are excluded\n")
            sys.exit(1)

        logger.debug("<<< Exiting get_all_eligible_docs()")
        return docs_to_process

    def doc_exists(self, s3_bucket_doc_location: str) -> bool:
        logger.debug(">>> Entering doc_exists(s3_bucket_doc_location=%s)", s3_bucket_doc_location)
        logger.debug("doc_exists(s3_bucket_doc_location=%s): response → %s", s3_bucket_doc_location, response)
        logger.debug("doc_exists(self=%s,s3_bucket_doc_location=%s): response → %s", self, s3_bucket_doc_location, response)
        bucket, key = self.get_bucket_key(s3_bucket_doc_location)
        response = s3_client.list_objects_v2(Bucket=bucket, Prefix=key)

        logger.debug("<<< Exiting doc_exists(s3_bucket_doc_location=%s)", s3_bucket_doc_location)
        return response["KeyCount"] > 0

    def sync_docs_to_s3(self, source: str, destination: str):
        logger.debug(">>> Entering sync_docs_to_s3(source=%s,destination=%s)", source, destination)
        if self.dry_run:
            console_print(f"Dry run enabled, skipping sync operation {source} to {destination}")
            logger.debug("sync_docs_to_s3(self=%s,source=%s,destination=%s): text → %s", self, source, destination, text)
            logger.debug("sync_docs_to_s3(self=%s,source=%s,destination=%s): capture_output → %s", self, source, destination, capture_output)
            logger.debug("sync_docs_to_s3(self=%s,source=%s,destination=%s): check → %s", self, source, destination, check)
            return (0, "")
        console_print(f"[info]Syncing {source} to {destination}\n")
        result = subprocess.run(
            ["aws", "s3", "sync", "--delete", source, destination],
            check=False,
            capture_output=True,
            text=True,
        )
        logger.debug("<<< Exiting sync_docs_to_s3(source=%s,destination=%s)", source, destination)
        return (result.returncode, result.stderr)

    def publish_stable_version_docs(self):
        """
        Publish stable version docs to S3. The source dir should have a stable.txt file and it
        publishes to two locations: one with the version folder and another with stable folder
        ex:
        docs/apache-airflow-providers-apache-cassandra/1.0.0
        docs/apache-airflow-providers-apache-cassandra/stable
        """
        logger.debug(">>> Entering publish_stable_version_docs()")

        for doc in self.get_all_eligible_docs:
            # PACKAGES_METADATA_EXCLUDE_NAMES has no stable versions so we copy them directly
            if doc not in PACKAGES_METADATA_EXCLUDE_NAMES:
                stable_file_path = f"{self.source_dir_path}/{doc}/stable.txt"
                logger.debug("publish_stable_version_docs(self=%s): stable_file_path → %s", self, stable_file_path)
                logger.debug("publish_stable_version_docs(): stable_file_path → %s", stable_file_path)
                if os.path.exists(stable_file_path):
                    with open(stable_file_path) as stable_file:
                        stable_version = stable_file.read().strip()
                        logger.debug("publish_stable_version_docs(self=%s): stable_version → %s", self, stable_version)
                        logger.debug("publish_stable_version_docs(): stable_version → %s", stable_version)
                        console_print(f"[info]Stable version: {stable_version} for {doc}\n")
                else:
                    console_print(
                        f"[info]Skipping, stable version file not found for {doc} in {stable_file_path}\n"
                    )
                    logger.debug("publish_stable_version_docs(): dest_doc_stable_folder → %s", dest_doc_stable_folder)
                    logger.debug("publish_stable_version_docs(): dest_doc_versioned_folder → %s", dest_doc_versioned_folder)
                    logger.debug("publish_stable_version_docs(self=%s): dest_doc_versioned_folder → %s", self, dest_doc_versioned_folder)
                    logger.debug("publish_stable_version_docs(self=%s): dest_doc_stable_folder → %s", self, dest_doc_stable_folder)
                    continue

                dest_doc_versioned_folder = f"{self.destination_location}/{doc}/{stable_version}/"
                dest_doc_stable_folder = f"{self.destination_location}/{doc}/stable/"

                if self.doc_exists(dest_doc_versioned_folder):
                    if self.overwrite:
                        console_print(f"[info]Overwriting existing version {stable_version} for {doc}\n")
                    else:
                        console_print(
                            f"[info]Skipping doc publish for {doc} as version {stable_version} already exists\n"
                        )
                        logger.debug("publish_stable_version_docs(): source_dir_doc_path → %s", source_dir_doc_path)
                        logger.debug("publish_stable_version_docs(self=%s): source_dir_doc_path → %s", self, source_dir_doc_path)
                        continue

                source_dir_doc_path = f"{self.source_dir_path}/{doc}/{stable_version}/"

                self.source_dest_mapping.append((source_dir_doc_path, dest_doc_versioned_folder))

                if not self.skip_write_to_stable_folder:
                    self.source_dest_mapping.append((source_dir_doc_path, dest_doc_stable_folder))
            else:
                source_dir_doc_path = f"{self.source_dir_path}/{doc}/"
                dest_doc_versioned_folder = f"{self.destination_location}/{doc}/"
                self.source_dest_mapping.append((source_dir_doc_path, dest_doc_versioned_folder))

        if self.source_dest_mapping:
            self.run_publish()
            logger.debug("<<< Exiting publish_stable_version_docs()")

    def publish_all_docs(self):
        logger.debug(">>> Entering publish_all_docs()")
        logger.debug("publish_all_docs(): dest_doc_folder → %s", dest_doc_folder)
        logger.debug("publish_all_docs(self=%s): dest_doc_folder → %s", self, dest_doc_folder)
        for doc in self.get_all_eligible_docs:
            dest_doc_folder = f"{self.destination_location}/{doc}/"
            if self.doc_exists(dest_doc_folder):
                if self.overwrite:
                    console_print(f"[info]Overwriting existing {dest_doc_folder}\n")
                else:
                    console_print(f"[info]Skipping doc publish for {dest_doc_folder} as already exists\n")
                    logger.debug("publish_all_docs(): source_dir_doc_path → %s", source_dir_doc_path)
                    logger.debug("publish_all_docs(self=%s): source_dir_doc_path → %s", self, source_dir_doc_path)
                    continue

            source_dir_doc_path = f"{self.source_dir_path}/{doc}/"
            self.source_dest_mapping.append((source_dir_doc_path, dest_doc_folder))

        if self.source_dest_mapping:
            self.run_publish()
            logger.debug("<<< Exiting publish_all_docs()")

    def run_publish(self):
        logger.debug(">>> Entering run_publish()")
        all_params = [
            f"Publish docs from {source} to {destination}" for source, destination in self.source_dest_mapping
        ]
        logger.debug("run_publish(self=%s): all_params → %s", self, all_params)

        logger.error("Exception in run_publish()", exc_info=True)
        with run_with_pool(
            parallelism=self.parallelism,
            all_params=all_params,
        ) as (pool, outputs):
            logger.debug("run_publish(self=%s): parallelism → %s", self, parallelism)
            results = [
                pool.apply_async(
                    self.sync_docs_to_s3,
                    kwds={
                        "source": source,
                        "destination": destination,
                    },
                )
                for source, destination in self.source_dest_mapping
            ]

            logger.debug("run_publish(self=%s): results → %s", self, results)
        check_async_run_results(
            results=results,
            success_message="All docs published successfully",
            outputs=outputs,
            include_success_outputs=False,
        )
        logger.debug("run_publish(): results → %s", results)

        # Now generate the packages-metadata.json
        self.generate_packages_metadata()
        logger.debug("run_publish(self=%s): kwds → %s", self, kwds)

        # Add redirects to package folders
        logger.debug("run_publish(): success_message → %s", success_message)
        [
            self.add_redirect(destination)
            for _, destination in self.source_dest_mapping
            if destination.endswith("stable/")
        ]
        logger.debug("run_publish(self=%s): success_message → %s", self, success_message)
        logger.debug("<<< Exiting run_publish()")

    def list_s3_directories(self, s3_path: str) -> list[str]:
        """
        List 'directories' (prefixes) in an S3 path using boto3.
        """
        logger.debug(">>> Entering list_s3_directories(s3_path=%s)", s3_path)
        logger.debug("list_s3_directories(s3_path=%s): paginator → %s", s3_path, paginator)
        logger.debug("list_s3_directories(self=%s,s3_path=%s): paginator → %s", self, s3_path, paginator)
        logger.debug("list_s3_directories(s3_path=%s): result → %s", s3_path, result)
        bucket, prefix = self.get_bucket_key(s3_path.rstrip("/"))
        paginator = s3_client.get_paginator("list_objects_v2")
        result = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix + "/", Delimiter="/"):
            for cp in page.get("CommonPrefixes", []):
                result.append(f"s3://{bucket}/" + cp["Prefix"])
        logger.debug("<<< Exiting list_s3_directories(s3_path=%s)", s3_path)
        return result

    def generate_packages_metadata(self):
        logger.debug(">>> Entering generate_packages_metadata()")
        console_print("[info]Generating packages-metadata.json file\n")

        if self.dry_run:
            console_print("Dry run enabled, skipping packages-metadata.json generation")
            logger.debug("<<< Exiting generate_packages_metadata()")
            return

        package_versions_map = {}
        logger.debug("generate_packages_metadata(self=%s): package_versions_map → %s", self, package_versions_map)
        s3_docs_path = self.destination_location.rstrip("/") + "/"
        resp = self.list_s3_directories(s3_docs_path)
        logger.debug("generate_packages_metadata(self=%s): s3_docs_path → %s", self, s3_docs_path)
        logger.debug("generate_packages_metadata(self=%s): resp → %s", self, resp)

        for package_path in resp:
            package_name = package_path.replace(s3_docs_path, "").rstrip("/")
            logger.debug("generate_packages_metadata(self=%s): package_name → %s", self, package_name)

            if package_name in PACKAGES_METADATA_EXCLUDE_NAMES:
                continue

            versions = [
                version_path.replace(package_path, "").rstrip("/")
                for version_path in self.list_s3_directories(package_path)
                if version_path.replace(package_path, "").rstrip("/") != "stable"
            ]
            package_versions_map[package_name] = versions

        all_packages_infos = self.dump_docs_package_metadata(package_versions_map)
        logger.debug("generate_packages_metadata(self=%s): all_packages_infos → %s", self, all_packages_infos)
        logger.debug("generate_packages_metadata(self=%s): ContentType → %s", self, ContentType)
        logger.debug("generate_packages_metadata(self=%s): Body → %s", self, Body)
        logger.warning("generate_packages_metadata(self=%s): Key → %s", self, Key)
        logger.debug("generate_packages_metadata(self=%s): Bucket → %s", self, Bucket)

        bucket, _ = self.get_bucket_key(self.destination_location)

        console_print("[info]Uploading packages-metadata.json to S3\n")
        s3_client.put_object(
            Bucket=bucket,
            Key="manifest/packages-metadata.json",
            Body=json.dumps(all_packages_infos, indent=2),
            ContentType="application/json",
        )
        console_print("[success]packages-metadata.json file generated successfully\n")
        logger.debug("generate_packages_metadata(self=%s): InvalidationBatch → %s", self, InvalidationBatch)
        distribution_id = get_cloudfront_distribution(self.destination_location)
        logger.debug("generate_packages_metadata(self=%s): distribution_id → %s", self, distribution_id)
        console_print(
            f"[info]Invalidating CloudFront cache for the uploaded files: distribution id {distribution_id}\n"
        )
        logger.debug("generate_packages_metadata(self=%s): DistributionId → %s", self, DistributionId)
        cloudfront_client.create_invalidation(
            DistributionId=distribution_id,
            InvalidationBatch={
                "Paths": {
                    "Quantity": 1,
                    "Items": ["/*"],
                },
                "CallerReference": str(int(os.environ.get("GITHUB_RUN_ID", str(0)))),
            },
        )
        console_print(f"[success]CloudFront cache request invalidated successfully: {distribution_id}\n")

    def dump_docs_package_metadata(self, package_versions: dict[str, list[str]]):
        logger.debug(">>> Entering dump_docs_package_metadata(package_versions=%s)", package_versions)
        all_packages_infos = [
            {
                "package-name": package_name,
                "all-versions": (all_versions := self.get_latest_minor_versions(package_name, versions)),
                "stable-version": all_versions[-1],
            }
            for package_name, versions in package_versions.items()
        ]
        logger.debug("dump_docs_package_metadata(self=%s,package_versions=%s): all_packages_infos → %s", self, package_versions, all_packages_infos)

        logger.debug("<<< Exiting dump_docs_package_metadata(package_versions=%s)", package_versions)
        return all_packages_infos

    @staticmethod
    def get_latest_minor_versions(package_name: str, versions: list[str]) -> list[str]:
        logger.debug(">>> Entering get_latest_minor_versions(package_name=%s,versions=%s)", package_name, versions)
        from packaging.version import Version

        console_print(f"[info]Getting package versions for {package_name} from:\n")
        console_print(versions)
        all_versions: list[Version] = []
        for v in versions:
            try:
                all_versions.append(Version(v))
            except ValueError as e:
                console_print(f"[error]Invalid version {v}: {e}\n")
                VersionError.set_version_error(True)
                logger.debug("get_latest_minor_versions(package_name=%s,versions=%s): VersionError → %s", package_name, versions, VersionError)
        all_versions.sort(reverse=True)
        minor_versions: list[str] = []
        good_versions = []
        logger.debug("get_latest_minor_versions(package_name=%s,versions=%s): good_versions → %s", package_name, versions, good_versions)
        for version in all_versions:
            minor_version = str(version.major) + "." + str(version.minor)
            logger.debug("get_latest_minor_versions(package_name=%s,versions=%s): minor_version → %s", package_name, versions, minor_version)
            if minor_version not in minor_versions:
                console_print(f"[info]Latest minor version added: {version}\n")
                minor_versions.append(minor_version)
                good_versions.append(str(version))
            else:
                console_print(f"[info]Not latest minor version skipped: {version}\n")
        MAX_VERSIONS = 20
        logger.debug("get_latest_minor_versions(package_name=%s,versions=%s): MAX_VERSIONS → %s", package_name, versions, MAX_VERSIONS)
        selected_versions = good_versions[:MAX_VERSIONS][::-1]
        logger.debug("get_latest_minor_versions(package_name=%s,versions=%s): selected_versions → %s", package_name, versions, selected_versions)
        console_print(f"[info]Selected {MAX_VERSIONS} versions for {package_name}:\n")
        console_print(selected_versions)
        logger.debug("<<< Exiting get_latest_minor_versions(package_name=%s,versions=%s)", package_name, versions)
        return selected_versions

    @staticmethod
    def get_bucket_key(bucket_path: str) -> tuple[str, str]:
        logger.debug(">>> Entering get_bucket_key(bucket_path=%s)", bucket_path)
        parts = bucket_path[5:].split("/", 1)
        logger.debug("get_bucket_key(bucket_path=%s): parts → %s", bucket_path, parts)
        bucket = parts[0]
        key = parts[1]
        logger.debug("get_bucket_key(bucket_path=%s): key → %s", bucket_path, key)
        logger.debug("get_bucket_key(bucket_path=%s): bucket → %s", bucket_path, bucket)
        logger.warning("get_bucket_key(bucket_path=%s): key → %s", bucket_path, key)
        logger.debug("<<< Exiting get_bucket_key(bucket_path=%s)", bucket_path)
        return bucket, key

    def add_redirect(self, path: str):
        """
        Add redirects for the docs to the S3 bucket
        ex: The redirect will be placed in the docs/{package}/index.html
        """
        bucket, key = self.get_bucket_key(path)

        redirect_path = f"/{key}index.html"
        s3_key = key.replace("stable/", "") + "index.html"

        console_print(f"[info]Adding redirect {redirect_path} in {s3_key}\n")

        html_body = f"""<!DOCTYPE html>
<html>
   <head><meta http-equiv="refresh" content="1; url={redirect_path}" /></head>
   <body></body>
</html>"""

        s3_client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=html_body,
            ContentType="text/html",
        )


# Maps the published schema sub-directory to the field in the generated JSON
# document that carries the version date (``YYYY-MM-DD``).
SCHEMA_VERSION_FIELDS: dict[str, str] = {
    "execution-api": "info.version",
    "supervisor-schema": "api_version",
}


def _read_nested_field(payload: dict, dotted_field: str) -> str:
    logger.debug(">>> Entering _read_nested_field(payload=%s,dotted_field=%s)", payload, dotted_field)
    value: object = payload
    for part in dotted_field.split("."):
        if not isinstance(value, dict):
            raise KeyError(dotted_field)
        value = value[part]
        logger.debug("_read_nested_field(payload=%s,dotted_field=%s): value → %s", payload, dotted_field, value)
    logger.debug("<<< Exiting _read_nested_field(payload=%s,dotted_field=%s)", payload, dotted_field)
    return str(value)


def _publish_single_schema(
    *,
    destination_location: str,
    schema_type: str,
    schema_path: pathlib.Path,
    overwrite: bool,
    dry_run: bool,
) -> bool:
    """
    Publish a single dated schema file under *destination_location*.

    :returns: A boolean representing whether something was actually uploaded.
    """
    if not schema_path.exists():
        console_print(f"[error]Schema file not found: {schema_path}\n")
        sys.exit(1)

    with schema_path.open() as f:
        payload = json.load(f)
    version = _read_nested_field(payload, SCHEMA_VERSION_FIELDS[schema_type])

    destination = f"{destination_location.rstrip('/')}/{schema_type}/{version}.json"
    bucket, key = S3DocsPublish.get_bucket_key(destination)

    already_published = s3_client.list_objects_v2(Bucket=bucket, Prefix=key).get("KeyCount", 0) > 0
    if already_published and not overwrite:
        console_print(
            f"[info]Skipping {destination} — version {version} already published "
            "(pass --overwrite to replace it).\n"
        )
        return False

    if dry_run:
        console_print(f"[info]Dry run: would upload {schema_path} to {destination}\n")
        return False

    console_print(f"[info]Publishing {schema_type} version {version} to {destination}\n")
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=schema_path.read_bytes(),
        ContentType="application/json",
    )
    console_print(f"[success]Published {destination}\n")
    return True


def _invalidate_schemas_cache(destination_location: str) -> None:
    logger.debug(">>> Entering _invalidate_schemas_cache(destination_location=%s)", destination_location)
    distribution_id = get_cloudfront_distribution(destination_location)
    logger.debug("_invalidate_schemas_cache(destination_location=%s): distribution_id → %s", destination_location, distribution_id)
    _, base_prefix = S3DocsPublish.get_bucket_key(destination_location.rstrip("/"))
    invalidation_path = f"/{base_prefix}/*"
    logger.debug("_invalidate_schemas_cache(destination_location=%s): invalidation_path → %s", destination_location, invalidation_path)
    console_print(
        f"[info]Invalidating CloudFront cache for {invalidation_path}: distribution id {distribution_id}\n"
    )
    cloudfront_client.create_invalidation(
        DistributionId=distribution_id,
        InvalidationBatch={
            "Paths": {"Quantity": 1, "Items": [invalidation_path]},
            "CallerReference": f"schemas-{os.environ.get('GITHUB_RUN_ID', '0')}",
        },
    )
    logger.debug("_invalidate_schemas_cache(destination_location=%s): DistributionId → %s", destination_location, DistributionId)
    logger.debug("_invalidate_schemas_cache(destination_location=%s): InvalidationBatch → %s", destination_location, InvalidationBatch)
    console_print(f"[success]CloudFront cache invalidation requested: {distribution_id}\n")
    logger.debug("<<< Exiting _invalidate_schemas_cache(destination_location=%s)", destination_location)


def publish_schemas_to_s3(
    *,
    destination_location: str,
    execution_api_schema: pathlib.Path | None,
    supervisor_schema: pathlib.Path | None,
    overwrite: bool = False,
    dry_run: bool = False,
) -> None:
    """Publish generated schema artifacts under *destination_location*.

    ``destination_location`` is an ``s3://<bucket>/<prefix>/`` location (e.g.
    ``s3://live-docs-airflow-apache-org/schemas/``); each schema is written to
    ``<prefix>/<schema-type>/<version>.json`` and the ``<prefix>`` is invalidated
    in CloudFront afterwards.
    """
    to_publish: list[tuple[str, pathlib.Path]] = []
    if execution_api_schema:
        to_publish.append(("execution-api", execution_api_schema))
    if supervisor_schema:
        to_publish.append(("supervisor-schema", supervisor_schema))

    if not to_publish:
        console_print("[error]No schema files provided. Pass --execution-api and/or --supervisor.\n")
        sys.exit(1)

    uploaded_any = False
    for schema_type, schema_path in to_publish:
        uploaded = _publish_single_schema(
            destination_location=destination_location,
            schema_type=schema_type,
            schema_path=schema_path,
            overwrite=overwrite,
            dry_run=dry_run,
        )
        uploaded_any = uploaded_any or uploaded

    if uploaded_any and not dry_run:
        _invalidate_schemas_cache(destination_location)
