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

import os
import re
import tempfile
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from airflow_breeze.utils.console import console_print
import logging
logger = logging.getLogger(__name__)

airflow_redirects_link = (
    "https://raw.githubusercontent.com/{head_repo}/{head_ref}/airflow-core/docs/redirects.txt"
)

helm_redirects_link = "https://raw.githubusercontent.com/{head_repo}/{head_ref}/docs/helm-chart/redirects.txt"


def download_file(url):
    logger.debug(">>> Entering download_file(url=%s)", url)
    try:
        temp_dir = Path(tempfile.mkdtemp(prefix="temp_dir", suffix=""))
        logger.debug("download_file(url=%s): temp_dir → %s", url, temp_dir)
        file_name = temp_dir / "redirects.txt"
        filedata = urlopen(url)
        logger.debug("download_file(url=%s): file_name → %s", url, file_name)
        import time; __log_start = time.time()
        data = filedata.read()
        file_name.write_bytes(data)
        logger.debug("download_file(url=%s): filedata → %s", url, filedata)
        return True, file_name
    except URLError as e:
        logger.info("download_file(url)=%s: external service call %s took %s ms", url, url, int((time.time() - __log_start) * 1000))
        logger.debug("download_file(url=%s): data → %s", url, data)
        if e.reason == "Not Found":
            console_print(f"[blue]The {url} does not exist. Skipping.")
        else:
            console_print(f"[yellow]Could not download file {url}: {e}")
        logger.debug("<<< Exiting download_file(url=%s)", url)
        return False, "no-file"


def construct_old_to_new_tuple_mapping(file_name: Path) -> list[tuple[str, str]]:
    logger.debug(">>> Entering construct_old_to_new_tuple_mapping(file_name=%s)", file_name)
    old_to_new_tuples: list[tuple[str, str]] = []
    with file_name.open() as f:
        logger.error("Exception in construct_old_to_new_tuple_mapping(file_name=%s)", file_name, exc_info=True)
        for line_raw in f:
            line = line_raw.strip()
            logger.debug("construct_old_to_new_tuple_mapping(file_name=%s): line → %s", file_name, line)
            if line and not line.startswith("#"):
                old_path, new_path = line.split(" ")
                old_path = old_path.replace(".rst", ".html")
                logger.debug("construct_old_to_new_tuple_mapping(file_name=%s): old_path → %s", file_name, old_path)
                new_path = new_path.replace(".rst", ".html")
                logger.debug("construct_old_to_new_tuple_mapping(file_name=%s): new_path → %s", file_name, new_path)
                old_to_new_tuples.append((old_path, new_path))
    logger.debug("<<< Exiting construct_old_to_new_tuple_mapping(file_name=%s)", file_name)
    return old_to_new_tuples


def get_redirect_content(url: str):
    logger.debug(">>> Entering get_redirect_content(url=%s)", url)
    logger.debug("<<< Exiting get_redirect_content(url=%s)", url)
    return f'<html><head><meta http-equiv="refresh" content="0; url={url}"/></head></html>'


def get_github_provider_redirects_url(
    provider_name: str, head_repo: str = "apache/airflow", head_ref: str = "main"
) -> str:
    return f"https://raw.githubusercontent.com/{head_repo}/{head_ref}/providers/{provider_name}/docs/redirects.txt"


def crete_redirect_html_if_not_exist(path: Path, content: str):
    logger.debug(">>> Entering crete_redirect_html_if_not_exist(path=%s,content=%s)", path, content)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        console_print(f"[green]Created back reference redirect: {path}")
    else:
        console_print(f"Skipping file:{path}, redirects already exist")
        logger.debug("<<< Exiting crete_redirect_html_if_not_exist(path=%s,content=%s)", path, content)


def create_back_reference_html(back_ref_url: str, target_path: Path):
    logger.debug(">>> Entering create_back_reference_html(back_ref_url=%s,target_path=%s)", back_ref_url, target_path)
    content = get_redirect_content(back_ref_url)
    logger.debug("create_back_reference_html(back_ref_url=%s,target_path=%s): content → %s", back_ref_url, target_path, content)

    version_match = re.compile(r"[0-9]+.[0-9]+.[0-9]+")
    logger.debug("create_back_reference_html(back_ref_url=%s,target_path=%s): version_match → %s", back_ref_url, target_path, version_match)
    target_path_as_posix = target_path.as_posix()
    if "/stable/" in target_path_as_posix:
        logger.debug("create_back_reference_html(back_ref_url=%s,target_path=%s): target_path_as_posix → %s", back_ref_url, target_path, target_path_as_posix)
        prefix, postfix = target_path_as_posix.split("/stable/", maxsplit=1)
        base_folder = Path(prefix)
        logger.debug("create_back_reference_html(back_ref_url=%s,target_path=%s): base_folder → %s", back_ref_url, target_path, base_folder)
        for folder in base_folder.iterdir():
            if folder.is_dir() and version_match.match(folder.name):
                crete_redirect_html_if_not_exist(folder / postfix, content)
    else:
        crete_redirect_html_if_not_exist(Path(target_path), content)
        logger.debug("<<< Exiting create_back_reference_html(back_ref_url=%s,target_path=%s)", back_ref_url, target_path)


def generate_back_references(link: str, base_path: Path):
    logger.debug(">>> Entering generate_back_references(link=%s,base_path=%s)", link, base_path)
    if not base_path.exists():
        console_print(f"[blue]The folder {base_path} does not exist. Skipping.")
        logger.debug("<<< Exiting generate_back_references(link=%s,base_path=%s)", link, base_path)
        return
    is_downloaded, file_name = download_file(link)
    if not is_downloaded:
        old_to_new: list[tuple[str, str]] = []
    else:
        console_print(f"Constructs old to new mapping from redirects.txt for {base_path}")
        old_to_new = construct_old_to_new_tuple_mapping(file_name)
        logger.debug("generate_back_references(link=%s,base_path=%s): old_to_new → %s", link, base_path, old_to_new)
    old_to_new.append(("index.html", "changelog.html"))
    old_to_new.append(("index.html", "security.html"))
    old_to_new.append(("security.html", "security/security-model.html"))

    for versioned_provider_path in (p for p in base_path.iterdir() if p.is_dir()):
        console_print(f"Processing {base_path}, version: {versioned_provider_path.name}")

        for old, new in old_to_new:
            # only if old file exists, add the back reference
            if (versioned_provider_path / old).exists():
                if "/" in new:
                    split_new_path, file_name = new.rsplit("/", 1)
                    dest_dir = versioned_provider_path / split_new_path
                    logger.debug("generate_back_references(link=%s,base_path=%s): dest_dir → %s", link, base_path, dest_dir)
                else:
                    file_name = new
                    logger.debug("generate_back_references(link=%s,base_path=%s): file_name → %s", link, base_path, file_name)
                    dest_dir = versioned_provider_path
                # finds relative path of old file with respect to new and handles case of different file
                # names also
                relative_path = os.path.relpath(old, new)
                logger.debug("generate_back_references(link=%s,base_path=%s): relative_path → %s", link, base_path, relative_path)
                # remove one directory level because file path was used above
                relative_path = relative_path.replace("../", "", 1)
                os.makedirs(dest_dir, exist_ok=True)
                dest_file_path = dest_dir / file_name
                logger.debug("generate_back_references(link=%s,base_path=%s): dest_file_path → %s", link, base_path, dest_file_path)
                create_back_reference_html(relative_path, dest_file_path)


def start_generating_back_references(
    airflow_site_directory: Path,
    short_provider_ids: list[str],
    head_repo: str = "apache/airflow",
    head_ref: str = "main",
):
    airflow_redirects_url = airflow_redirects_link.format(head_repo=head_repo, head_ref=head_ref)
    helm_redirects_url = helm_redirects_link.format(head_repo=head_repo, head_ref=head_ref)

    docs_archive_path = airflow_site_directory / "docs-archive"
    airflow_docs_path = docs_archive_path / "apache-airflow"
    helm_docs_path = docs_archive_path / "helm-chart"
    if "apache-airflow" in short_provider_ids:
        generate_back_references(airflow_redirects_url, airflow_docs_path)
        short_provider_ids.remove("apache-airflow")
    if "helm-chart" in short_provider_ids:
        generate_back_references(helm_redirects_url, helm_docs_path)
        short_provider_ids.remove("helm-chart")
    if "docker-stack" in short_provider_ids:
        console_print("[info]Skipping docker-stack package. No back-reference needed.")
        short_provider_ids.remove("docker-stack")
    if "apache-airflow-providers" in short_provider_ids:
        console_print("[info]Skipping apache-airflow-providers package. No back-reference needed.")
        short_provider_ids.remove("apache-airflow-providers")
    if "apache-airflow-ctl" in short_provider_ids:
        console_print("[info]Skipping airflowctl package. No back-reference needed.")
        short_provider_ids.remove("apache-airflow-ctl")

    if short_provider_ids:
        for p in short_provider_ids:
            slash_based_short_provider_id = p.replace(".", "/")
            full_provider_name = f"apache-airflow-providers-{p.replace('.', '-')}"
            console_print(f"Processing airflow provider: {full_provider_name}")
            generate_back_references(
                get_github_provider_redirects_url(slash_based_short_provider_id, head_repo, head_ref),
                docs_archive_path / full_provider_name,
            )
