#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""Refuse any file the release build's attest job did not get from its build jobs as built.

Usage: check-release-artifacts.py <folder> <name> <sha256> [<name> <sha256> ...]

The folder must hold exactly the named files (nothing else, nothing in a subfolder), and each must have the
SHA-256 its build job reported. A build step can reach the run's artifact token, so it could replace or add
an artifact; the hashes come from each build job's own output, so one platform's build cannot change
another's file unseen. Each hash must be 64 lowercase hex characters.
"""

import hashlib
import re
import sys
from pathlib import Path

SHA256 = re.compile(r"[0-9a-f]{64}")


def fail(message):
    print(f"check-release-artifacts: {message}", file=sys.stderr)
    sys.exit(1)


def sha256_of(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv):
    if len(argv) < 4 or len(argv) % 2 != 0:
        fail("usage: check-release-artifacts.py <folder> <name> <sha256> [<name> <sha256> ...]")
    folder = Path(argv[1])
    if not folder.is_dir():
        fail(f"{folder} is not a folder")
    expected = {}
    for name, digest in zip(argv[2::2], argv[3::2]):
        if not name or "/" in name or "\\" in name or name in (".", ".."):
            fail(f"'{name}' is not a plain file name")
        if not SHA256.fullmatch(digest):
            fail(f"the reported SHA-256 of {name} is not 64 lowercase hex characters")
        if name in expected:
            fail(f"{name} is named twice")
        expected[name] = digest

    found = {}
    for entry in folder.iterdir():
        if entry.is_symlink() or not entry.is_file():
            fail(f"{entry.name} is not a plain file")
        found[entry.name] = entry

    extra = sorted(set(found) - set(expected))
    missing = sorted(set(expected) - set(found))
    if extra:
        fail(f"unexpected files: {', '.join(extra)}")
    if missing:
        fail(f"missing files: {', '.join(missing)}")
    for name, digest in sorted(expected.items()):
        actual = sha256_of(found[name])
        if actual != digest:
            fail(f"{name} has SHA-256 {actual}, but its build job reported {digest}")
    print(f"check-release-artifacts: {len(expected)} files match their build jobs' SHA-256")


if __name__ == "__main__":
    main(sys.argv)
