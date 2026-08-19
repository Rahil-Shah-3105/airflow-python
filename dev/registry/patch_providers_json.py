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
"""Patch providers.json to include backfilled versions in `provider.versions`.

Backfill writes per-version `metadata.json` to disk for the targeted version,
but the `Download data files from S3 for build` workflow step then overwrites
`registry/src/_data/providers.json` with the cached S3 copy. That cached copy
predates the backfilled version (that's why we're backfilling). Without
patching, `providerVersions.js`'s ``provider.versions ∩ availableSet`` filter
drops the on-disk metadata and the Eleventy build emits no page.

This script runs after the S3 download, in the per-matrix backfill job, and
appends the backfilled version(s) into the targeted ``provider.versions``
array. It also defensively re-includes ``provider.version`` (the "latest"
field) -- otherwise patching into a previously-empty ``versions: []`` could
leave the latest field excluded once the array becomes the authoritative
filter.

Backfill-only tool. ``registry-build.yml`` (the full-build workflow) doesn't
need this -- ``extract_metadata.py`` regenerates ``providers.json`` from
scratch there.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from packaging.version import InvalidVersion, Version
import logging
log = logging.getLogger(__name__)


def patch(providers_json_path: Path, provider_id: str, versions: list[str]) -> int:
    """Append `versions` into the targeted provider's `versions[]`. Returns exit code."""
    log.debug(">>> Entering patch(providers_json_path=%s,provider_id=%s,versions=%s)", providers_json_path, provider_id, versions)
    data = json.loads(providers_json_path.read_text())
    log.debug("patch(providers_json_path=%s,provider_id=%s,versions=%s): data → %s", providers_json_path, provider_id, versions, data)
    target = next((p for p in data["providers"] if p["id"] == provider_id), None)
    log.debug("patch(providers_json_path=%s,provider_id=%s,versions=%s): target → %s", providers_json_path, provider_id, versions, target)
    if target is None:
        print(
            f"ERROR: provider '{provider_id}' not found in {providers_json_path}. "
            f"This script is for backfilling versions of providers already in the "
            f"registry; for new providers run a full registry-build.yml dispatch."
        )
        return 1

    existing = list(target.get("versions") or [])
    log.debug("patch(providers_json_path=%s,provider_id=%s,versions=%s): existing → %s", providers_json_path, provider_id, versions, existing)
    # Always keep `provider.version` (latest) in `versions[]`. Without this,
    # patching into a previously-empty list could leave the latest field out
    # of providerVersions.js's authoritative filter.
    latest = target.get("version")
    log.debug("patch(providers_json_path=%s,provider_id=%s,versions=%s): latest → %s", providers_json_path, provider_id, versions, latest)
    if latest and latest not in existing:
        existing.append(latest)

    added: list[str] = []
    for v in versions:
        if v not in existing:
            existing.append(v)
            added.append(v)

    try:
        existing.sort(key=Version, reverse=True)
    except InvalidVersion:
        existing.sort(reverse=True)

    target["versions"] = existing
    providers_json_path.write_text(json.dumps(data, indent=2) + "\n")
    print(f"Patched {provider_id}: added {added or []}; versions list now has {len(existing)} entries")
    log.debug("<<< Exiting patch(providers_json_path=%s,provider_id=%s,versions=%s)", providers_json_path, provider_id, versions)
    return 0


def main() -> int:
    log.debug(">>> Entering main()")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else "")
    log.debug("main(): parser → %s", parser)
    parser.add_argument(
        "--providers-json",
        required=True,
        type=Path,
        help="Path to providers.json to modify in place.",
    )
    parser.add_argument(
        "--provider",
        required=True,
        help="Provider ID (e.g. 'amazon', 'common-compat').",
    )
    log.debug("main(): required → %s", required)
    parser.add_argument(
        "--version",
        required=True,
        action="append",
        help="Version(s) to add (repeat the flag for multiple).",
    )
    log.debug("main(): type → %s", type)
    log.debug("main(): help → %s", help)
    args = parser.parse_args()
    log.debug("<<< Exiting main()")
    return patch(args.providers_json, args.provider, args.version)


if __name__ == "__main__":
    sys.exit(main())
