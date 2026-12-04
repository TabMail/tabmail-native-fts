#!/usr/bin/env python3
"""Verify that the compiled update-key trust set matches the tracked policy, and the policy's promotion dates.

A policy with a pending key (a bridge release) must name the earliest time that key may be promoted,
`pendingSignerPromotionNotBefore`, and it must be this rotation's: later than the `signerPromotedAt` the bridge keeps
from the previous rotation, and not the date a kept `earlySignerPromotion` record names. A promoted policy (no pending key) that keeps that date must have
`signerPromotedAt` at or after it, unless it carries an `earlySignerPromotion` record whose `notBefore` names that
same date: an early promotion is a recorded decision, never a silent one, and a record left from an earlier rotation
names another date and excuses nothing. Times are UTC, written as 2026-01-31T12:00:00.000Z.
"""

from __future__ import annotations

import datetime
import json
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
POLICY_PATH = ROOT / "release" / "update-signing-policy.json"
UTC_TIME_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{3})?Z")
SOURCE_PATH = ROOT / "src" / "update_signature.rs"
CARGO_PATH = ROOT / "Cargo.toml"


def fail(message: str) -> None:
    print(f"ERROR: {message}", file=sys.stderr)
    raise SystemExit(1)


def version_tuple(value: str) -> tuple[int, ...]:
    try:
        return tuple(int(part) for part in value.split("."))
    except ValueError:
        fail(f"invalid numeric version in signing policy: {value!r}")


def utc_time(name: str, value: object) -> datetime.datetime:
    if not isinstance(value, str) or not UTC_TIME_RE.fullmatch(value):
        fail(f"{name} must be a UTC time such as 2026-01-31T12:00:00.000Z, not {value!r}")
    try:
        return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        fail(f"{name} is not a valid time: {value!r}")


policy = json.loads(POLICY_PATH.read_text(encoding="utf-8"))
source = SOURCE_PATH.read_text(encoding="utf-8")
cargo = CARGO_PATH.read_text(encoding="utf-8")

array_match = re.search(
    r"pub const UPDATE_PUBLIC_KEYS_BASE64:.*?=\s*&\[(.*?)\];",
    source,
    flags=re.DOTALL,
)
if not array_match:
    fail("could not locate UPDATE_PUBLIC_KEYS_BASE64 in src/update_signature.rs")

compiled_keys = re.findall(r'"([A-Za-z0-9+/]{43}=)"', array_match.group(1))
active_key = policy.get("activeManifestSigningPublicKeyBase64", "")
previous_keys = policy.get("previousTrustedManifestSigningPublicKeysBase64", [])
pending_key = policy.get("pendingManifestSigningPublicKeyBase64", "")
expected_keys = [active_key, *previous_keys]
if pending_key:
    expected_keys.append(pending_key)

if not active_key:
    fail("activeManifestSigningPublicKeyBase64 is missing")
if len(compiled_keys) != len(set(compiled_keys)):
    fail("UPDATE_PUBLIC_KEYS_BASE64 contains a duplicate key")
if len(expected_keys) != len(set(expected_keys)):
    fail("tracked active/transitional signing policy contains a duplicate key")
if set(compiled_keys) != set(expected_keys):
    fail(
        "compiled update-key trust set does not match active + transitional policy keys"
    )

version_match = re.search(r'^version\s*=\s*"([0-9]+(?:\.[0-9]+)+)"', cargo, re.MULTILINE)
if not version_match:
    fail("could not read the package version from Cargo.toml")
current_version = version_tuple(version_match.group(1))

bridge_version = policy.get("bridgeReleaseVersion", "")
if previous_keys and bridge_version and current_version > version_tuple(bridge_version):
    fail(
        "previous transitional update key survived beyond bridge release "
        f"{bridge_version}; retire it before releasing {version_match.group(1)}"
    )

for retired in policy.get("retiredManifestSigningPublicKeys", []):
    public_key = retired.get("publicKeyBase64", "")
    first_untrusted = retired.get("firstUntrustedVersion", "")
    if not public_key or not first_untrusted:
        fail("each retired key needs publicKeyBase64 and firstUntrustedVersion")
    if current_version >= version_tuple(first_untrusted) and public_key in compiled_keys:
        fail(
            f"retired update key is still trusted in {version_match.group(1)} "
            f"(retirement begins at {first_untrusted})"
        )

not_before_value = policy.get("pendingSignerPromotionNotBefore")
if pending_key and not_before_value is None:
    fail("a pending update key needs pendingSignerPromotionNotBefore, the earliest time it may be promoted")
if not_before_value is not None:
    not_before = utc_time("pendingSignerPromotionNotBefore", not_before_value)
    if pending_key:
        # A promotion keeps its not-before, so a bridge that only adds the pending key would still carry the previous
        # rotation's date, already past, and the promotion would need no early decision.
        previous_value = policy.get("signerPromotedAt")
        if previous_value is not None and not_before <= utc_time("signerPromotedAt", previous_value):
            fail(
                f"pendingSignerPromotionNotBefore {not_before_value} is not later than the previous promotion "
                f"({previous_value}); set this rotation's not-before"
            )
        early = policy.get("earlySignerPromotion")
        if isinstance(early, dict) and "notBefore" in early and \
                utc_time("earlySignerPromotion.notBefore", early["notBefore"]) == not_before:
            fail(
                f"pendingSignerPromotionNotBefore {not_before_value} is the previous rotation's, named by its "
                "earlySignerPromotion record; set this rotation's not-before"
            )
    else:
        promoted_at = utc_time("signerPromotedAt", policy.get("signerPromotedAt"))
        early = policy.get("earlySignerPromotion")
        if promoted_at < not_before and not (isinstance(early, dict) and early.get("notBefore") == not_before_value):
            fail(
                f"the signer was promoted at {policy['signerPromotedAt']}, before its not-before {not_before_value}, "
                "and no earlySignerPromotion record names that not-before"
            )

print(
    f"OK: native FTS {version_match.group(1)} trusts exactly "
    f"{len(compiled_keys)} policy-approved update key(s)"
)
