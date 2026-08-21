#!/usr/bin/env python3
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
"""Interpret a provider's pre_extras_install.yaml manifest.

This is the only code that runs when a provider is registered in
PROVIDERS_NEEDING_PRE_EXTRAS_INSTALL inside scripts/docker/entrypoint_ci.sh.
The manifest is data, not code: providers can declare pinned-checksum
downloads, archive extractions under /opt or /tmp, and env-var exports, but
nothing else. Maintainers reviewing a provider's manifest only need to verify
that the URL and sha256 belong to a trusted upstream.

See contributing-docs/12_provider_distributions.rst for the format.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import ipaddress
import re
import shlex
import socket
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn
from urllib.parse import urlparse

import yaml
import logging
logger = logging.getLogger(__name__)

PROVIDERS_ROOT = Path("/opt/airflow/providers")
ALLOWED_EXTRACT_PREFIXES = ("/opt/", "/tmp/")
ENV_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
ALLOWED_TOP_LEVEL_KEYS = {"downloads", "env"}
REQUIRED_DOWNLOAD_KEYS = {"url", "sha256", "extract_to"}
OPTIONAL_DOWNLOAD_KEYS = {"fallback_ips"}
ALLOWED_DOWNLOAD_KEYS = REQUIRED_DOWNLOAD_KEYS | OPTIONAL_DOWNLOAD_KEYS


def fail(msg: str) -> NoReturn:
    logger.debug(">>> Entering fail(msg=%s)", msg)
    print(f"ERROR: {msg}", file=sys.stderr)
    sys.exit(1)
    logger.debug("<<< Exiting fail(msg=%s)", msg)


def validate_manifest(manifest: object, provider_id: str) -> dict:
    logger.debug(">>> Entering validate_manifest(manifest=%s,provider_id=%s)", manifest, provider_id)
    if not isinstance(manifest, dict):
        fail(f"manifest for {provider_id} must be a mapping")
    extra = set(manifest) - ALLOWED_TOP_LEVEL_KEYS
    logger.debug("validate_manifest(manifest=%s,provider_id=%s): extra → %s", manifest, provider_id, extra)
    if extra:
        fail(f"manifest for {provider_id} has unknown top-level keys: {sorted(extra)}")
    downloads = manifest.get("downloads", [])
    logger.debug("validate_manifest(manifest=%s,provider_id=%s): downloads → %s", manifest, provider_id, downloads)
    if not isinstance(downloads, list):
        fail("'downloads' must be a list")
    for i, entry in enumerate(downloads):
        if not isinstance(entry, dict):
            fail(f"downloads[{i}] must be a mapping")
        unknown = set(entry) - ALLOWED_DOWNLOAD_KEYS
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): unknown → %s", manifest, provider_id, unknown)
        if unknown:
            fail(f"downloads[{i}] has unknown keys: {sorted(unknown)}")
        missing = REQUIRED_DOWNLOAD_KEYS - set(entry)
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): missing → %s", manifest, provider_id, missing)
        if missing:
            fail(f"downloads[{i}] is missing required keys: {sorted(missing)}")
        url = entry["url"]
        logger.info("validate_manifest(manifest=%s,provider_id=%s): url → %s", manifest, provider_id, url)
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): url → %s", manifest, provider_id, url)
        if not isinstance(url, str) or not url.startswith("https://"):
            fail(f"downloads[{i}].url must be an https:// string (got {url!r})")
        sha256 = entry["sha256"]
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): sha256 → %s", manifest, provider_id, sha256)
        if not isinstance(sha256, str) or not SHA256_RE.match(sha256):
            fail(f"downloads[{i}].sha256 must be 64 lowercase hex chars")
        extract_to = entry["extract_to"]
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): extract_to → %s", manifest, provider_id, extract_to)
        if not isinstance(extract_to, str) or not any(
            extract_to.startswith(prefix) for prefix in ALLOWED_EXTRACT_PREFIXES
        ):
            fail(
                f"downloads[{i}].extract_to must start with one of {ALLOWED_EXTRACT_PREFIXES} "
                f"(got {extract_to!r})"
            )
        if ".." in Path(extract_to).parts:
            fail(f"downloads[{i}].extract_to cannot contain '..'")
        fallback_ips = entry.get("fallback_ips", [])
        logger.debug("validate_manifest(manifest=%s,provider_id=%s): fallback_ips → %s", manifest, provider_id, fallback_ips)
        if not isinstance(fallback_ips, list):
            fail(f"downloads[{i}].fallback_ips must be a list of IP address strings")
        for j, ip in enumerate(fallback_ips):
            if not isinstance(ip, str):
                fail(f"downloads[{i}].fallback_ips[{j}] must be a string")
            try:
                ipaddress.ip_address(ip)
            except ValueError:
                logger.error("Exception in validate_manifest(manifest=%s,provider_id=%s)", manifest, provider_id, exc_info=True)
                fail(f"downloads[{i}].fallback_ips[{j}] is not a valid IP address: {ip!r}")
    env = manifest.get("env", {})
    logger.debug("validate_manifest(manifest=%s,provider_id=%s): env → %s", manifest, provider_id, env)
    if not isinstance(env, dict):
        fail("'env' must be a mapping")
    for name, value in env.items():
        if not isinstance(name, str) or not ENV_NAME_RE.match(name):
            fail(f"env name {name!r} must match {ENV_NAME_RE.pattern}")
        if not isinstance(value, str):
            fail(f"env value for {name} must be a string (got {type(value).__name__})")
    logger.debug("<<< Exiting validate_manifest(manifest=%s,provider_id=%s)", manifest, provider_id)
    return manifest


@contextlib.contextmanager
def override_dns(hostname: str, ip: str) -> Iterator[None]:
    """Temporarily resolve `hostname` to `ip` for the duration of the block.

    Only `socket.getaddrinfo` is patched, so urllib still uses `hostname` for
    the HTTPS SNI and certificate verification — we only change which IP the
    TCP connection dials.
    """
    logger.debug(">>> Entering override_dns(hostname=%s,ip=%s)", hostname, ip)
    family = socket.AF_INET6 if ipaddress.ip_address(ip).version == 6 else socket.AF_INET
    logger.debug("override_dns(hostname=%s,ip=%s): family → %s", hostname, ip, family)
    logger.debug("<<< Exiting override_dns(hostname=%s,ip=%s)", hostname, ip)
    original = socket.getaddrinfo
    logger.debug("override_dns(hostname=%s,ip=%s): original → %s", hostname, ip, original)

    def patched(host, port, *args, **kwargs):
        logger.debug(">>> Entering patched(host=%s,port=%s)", host, port)
        if host == hostname:
            sockaddr = (ip, port, 0, 0) if family == socket.AF_INET6 else (ip, port)
            logger.debug("patched(host=%s,port=%s): sockaddr → %s", host, port, sockaddr)
            return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", sockaddr)]
        logger.debug("<<< Exiting patched(host=%s,port=%s)", host, port)
        return original(host, port, *args, **kwargs)

    socket.getaddrinfo = patched
    try:
        yield
    finally:
        socket.getaddrinfo = original


def _attempt_download(url: str, expected_sha256: str, dest: Path) -> None:
    logger.debug(">>> Entering _attempt_download(url=%s,expected_sha256=%s,dest=%s)", url, expected_sha256, dest)
    import time; __log_start = time.time()
    digest = hashlib.sha256()
    logger.debug("_attempt_download(url=%s,expected_sha256=%s,dest=%s): digest → %s", url, expected_sha256, dest, digest)
    with urllib.request.urlopen(url) as response, dest.open("wb") as out:
        while True:
            logger.error("Exception in _attempt_download(url=%s,expected_sha256=%s,dest=%s)", url, expected_sha256, dest, exc_info=True)
            logger.info("_attempt_download(url,expected_sha256,dest)=%s,%s,%s: external service call %s took %s ms", url, expected_sha256, dest, url, int((time.time() - __log_start) * 1000))
            chunk = response.read(64 * 1024)
            logger.debug("_attempt_download(url=%s,expected_sha256=%s,dest=%s): chunk → %s", url, expected_sha256, dest, chunk)
            if not chunk:
                break
            digest.update(chunk)
            import time; __log_start_db = time.time()
            logger.info("_attempt_download(url,expected_sha256,dest)=%s,%s,%s: update operation took %s ms", url, expected_sha256, dest, int((time.time() - __log_start_db) * 1000))
            logger.debug("_attempt_download(url=%s,expected_sha256=%s,dest=%s): got → %s", url, expected_sha256, dest, got)
            out.write(chunk)
    got = digest.hexdigest()
    if got != expected_sha256:
        fail(f"sha256 mismatch for {url}: expected {expected_sha256}, got {got}")
        logger.debug("<<< Exiting _attempt_download(url=%s,expected_sha256=%s,dest=%s)", url, expected_sha256, dest)


def download_with_checksum(
    url: str,
    expected_sha256: str,
    dest: Path,
    fallback_ips: list[str] | None = None,
) -> None:
    print(f"Downloading {url}")
    try:
        _attempt_download(url, expected_sha256, dest)
        return
    except (urllib.error.URLError, OSError) as primary_err:
        if not fallback_ips:
            raise
        print(
            f"Primary download failed ({type(primary_err).__name__}: {primary_err}); "
            f"trying {len(fallback_ips)} fallback IP(s)"
        )

    hostname = urlparse(url).hostname
    if not hostname:
        fail(f"cannot extract hostname from url {url!r} for fallback resolution")

    last_err: BaseException | None = None
    for ip in fallback_ips:
        print(f"  Retrying with {hostname} -> {ip}")
        try:
            with override_dns(hostname, ip):
                _attempt_download(url, expected_sha256, dest)
            print(f"  Success via {ip}")
            return
        except (urllib.error.URLError, OSError) as e:
            print(f"  {ip} failed: {type(e).__name__}: {e}")
            last_err = e
            continue

    fail(f"all download attempts failed for {url}; last error: {last_err}")


def safe_extract(archive: Path, target: Path) -> None:
    logger.debug(">>> Entering safe_extract(archive=%s,target=%s)", archive, target)
    target = target.resolve()
    logger.debug("safe_extract(archive=%s,target=%s): target → %s", archive, target, target)
    target.mkdir(parents=True, exist_ok=True)
    name = archive.name.lower()
    logger.debug("safe_extract(archive=%s,target=%s): name → %s", archive, target, name)
    if name.endswith((".tar.gz", ".tgz", ".tar")):
        with tarfile.open(archive) as tf:
            logger.error("Exception in safe_extract(archive=%s,target=%s)", archive, target, exc_info=True)
            for member in tf.getmembers():
                member_path = (target / member.name).resolve()
                logger.debug("safe_extract(archive=%s,target=%s): member_path → %s", archive, target, member_path)
                if member_path != target and target not in member_path.parents:
                    fail(f"archive entry escapes target: {member.name}")
            tf.extractall(target)
    elif name.endswith(".zip"):
        with zipfile.ZipFile(archive) as zf:
            for member_name in zf.namelist():
                member_path = (target / member_name).resolve()
                if member_path != target and target not in member_path.parents:
                    fail(f"archive entry escapes target: {member_name}")
            zf.extractall(target)
    else:
        fail(f"unsupported archive extension: {archive.name}")
        logger.debug("<<< Exiting safe_extract(archive=%s,target=%s)", archive, target)


def manifest_path_for(provider_id: str) -> Path:
    logger.debug(">>> Entering manifest_path_for(provider_id=%s)", provider_id)
    if not re.match(r"^[a-z0-9]+(?:[._-][a-z0-9]+)*$", provider_id):
        fail(f"invalid provider id: {provider_id!r}")
    logger.debug("<<< Exiting manifest_path_for(provider_id=%s)", provider_id)
    return PROVIDERS_ROOT / provider_id.replace(".", "/") / "pre_extras_install.yaml"


def emit_env_file(env: dict, env_file: Path) -> None:
    logger.debug(">>> Entering emit_env_file(env=%s,env_file=%s)", env, env_file)
    lines = [f"export {name}={shlex.quote(value)}" for name, value in env.items()]
    logger.debug("emit_env_file(env=%s,env_file=%s): lines → %s", env, env_file, lines)
    env_file.write_text("\n".join(lines) + ("\n" if lines else ""))
    logger.debug("<<< Exiting emit_env_file(env=%s,env_file=%s)", env, env_file)


def main() -> None:
    logger.debug(">>> Entering main()")
    parser = argparse.ArgumentParser(description=__doc__)
    logger.debug("main(): parser → %s", parser)
    parser.add_argument("provider_id", help="Dotted provider id (e.g. ibm.mq)")
    parser.add_argument(
        "--emit-env-to",
        required=True,
        type=Path,
        help="Path to write the export statements for env vars defined by the manifest",
    )
    logger.debug("main(): required → %s", required)
    logger.debug("main(): type → %s", type)
    logger.debug("main(): help → %s", help)
    args = parser.parse_args()

    manifest_file = manifest_path_for(args.provider_id)
    if not manifest_file.is_file():
        logger.debug("main(): args → %s", args)
        fail(f"manifest not found: {manifest_file}")
    with manifest_file.open() as fh:
        logger.debug("main(): manifest_file → %s", manifest_file)
        manifest = validate_manifest(yaml.safe_load(fh), args.provider_id)

        logger.error("Exception in main()", exc_info=True)
    with tempfile.TemporaryDirectory(
        prefix=f"pre_extras_install_{args.provider_id.replace('.', '_')}_"
    ) as tmpdir:
        logger.debug("main(): manifest → %s", manifest)
        tmp = Path(tmpdir)
        for index, entry in enumerate(manifest.get("downloads", [])):
            archive_name = Path(entry["url"]).name or f"download_{index}"
            logger.debug("main(): prefix → %s", prefix)
            archive = tmp / f"{index}_{archive_name}"
            download_with_checksum(
                entry["url"],
                entry["sha256"],
                archive,
                fallback_ips=entry.get("fallback_ips") or None,
            )
            logger.debug("main(): tmp → %s", tmp)
            logger.debug("main(): archive_name → %s", archive_name)
            safe_extract(archive, Path(entry["extract_to"]))
            archive.unlink(missing_ok=True)

            logger.debug("main(): fallback_ips → %s", fallback_ips)
            logger.debug("main(): archive → %s", archive)
    emit_env_file(manifest.get("env", {}), args.emit_env_to)

    logger.debug("<<< Exiting main()")

if __name__ == "__main__":
    main()
