#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""Refuse a release tag the unsigned release build must not build.

Usage: check-release-tag.py <tag> <main-ref>

The tag must be vX.Y.Z, its commit must be on <main-ref> (the workflow passes origin/main), and at that
commit both Cargo.toml's package version and src/config.rs's HOST_VERSION must be X.Y.Z. Run it from the
repository; it reads the files at the tag's commit, not the working tree.
"""

import re
import subprocess
import sys

TAG_PATTERN = re.compile(r"v(\d+\.\d+\.\d+)")
CARGO_VERSION = re.compile(r'^version\s*=\s*"([^"]*)"', re.MULTILINE)
HOST_VERSION = re.compile(r'^pub const HOST_VERSION: &str = "([^"]*)";', re.MULTILINE)


def fail(message):
    print(f"check-release-tag: {message}", file=sys.stderr)
    sys.exit(1)


def git(*args):
    result = subprocess.run(["git", *args], capture_output=True, text=True)
    return result.returncode, result.stdout


def file_at(commit, path):
    code, text = git("show", f"{commit}:{path}")
    if code != 0:
        fail(f"{path} is missing at the tagged commit")
    return text


def cargo_package_version(text):
    # The [package] table's own version, not a dependency's.
    package = re.search(r"^\[package\]\s*$(.*?)(?=^\[|\Z)", text, re.MULTILINE | re.DOTALL)
    if not package:
        fail("Cargo.toml has no [package] table")
    match = CARGO_VERSION.search(package.group(1))
    if not match:
        fail("Cargo.toml's [package] table has no version")
    return match.group(1)


def main(argv):
    if len(argv) != 3:
        fail("usage: check-release-tag.py <tag> <main-ref>")
    tag, main_ref = argv[1], argv[2]
    match = TAG_PATTERN.fullmatch(tag)
    if not match:
        fail(f"'{tag}' is not a release tag (vX.Y.Z)")
    version = match.group(1)

    code, out = git("rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}")
    if code != 0:
        fail(f"tag {tag} does not exist")
    commit = out.strip()
    code, _ = git("merge-base", "--is-ancestor", commit, main_ref)
    if code != 0:
        fail(f"the commit of {tag} is not on {main_ref}")

    cargo = cargo_package_version(file_at(commit, "Cargo.toml"))
    if cargo != version:
        fail(f"Cargo.toml's version is {cargo}, not {version}")
    host = HOST_VERSION.search(file_at(commit, "src/config.rs"))
    if not host:
        fail("src/config.rs has no HOST_VERSION")
    if host.group(1) != version:
        fail(f"src/config.rs's HOST_VERSION is {host.group(1)}, not {version}")
    print(f"check-release-tag: {tag} is on {main_ref} and names version {version}")


if __name__ == "__main__":
    main(sys.argv)
