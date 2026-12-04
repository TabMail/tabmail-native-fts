#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

import datetime
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "scripts" / "check-update-signing-policy.py"
OLD_KEY = "Uirza74DhxMIoj54D/XkTymObvX/SpZiG1l1g+6BADE="
NEW_KEY = "/OXegyjt64MgpTdxla2NvQvUWHf8F8IJoyPyiax5A7k="


def utc(days):
    """A UTC time `days` from now, in the policy's form."""
    moment = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=days)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def bridge(**fields):
    return {
        "activeManifestSigningPublicKeyBase64": OLD_KEY,
        "bridgeReleaseVersion": "0.11.1",
        "pendingManifestSigningPublicKeyBase64": NEW_KEY,
        "pendingSignerPromotionNotBefore": utc(14),
        "previousTrustedManifestSigningPublicKeysBase64": [],
        **fields,
    }


def promoted(**fields):
    return {
        "activeManifestSigningPublicKeyBase64": NEW_KEY,
        "bridgeReleaseVersion": "0.11.1",
        "previousTrustedManifestSigningPublicKeysBase64": [OLD_KEY],
        **fields,
    }


class TestUpdateSigningPolicy(unittest.TestCase):
    def run_checker(self, version, compiled_keys, policy):
        with tempfile.TemporaryDirectory(prefix="tm-signing-policy-") as temp:
            root = Path(temp)
            (root / "scripts").mkdir()
            (root / "src").mkdir()
            (root / "release").mkdir()
            shutil.copy2(CHECKER, root / "scripts" / CHECKER.name)
            (root / "Cargo.toml").write_text(
                f'[package]\nname = "fixture"\nversion = "{version}"\n',
                encoding="utf-8",
            )
            key_lines = "\n".join(f'    "{key}",' for key in compiled_keys)
            (root / "src" / "update_signature.rs").write_text(
                "pub const UPDATE_PUBLIC_KEYS_BASE64: &[&str] = &[\n"
                f"{key_lines}\n"
                "];\n",
                encoding="utf-8",
            )
            (root / "release" / "update-signing-policy.json").write_text(
                json.dumps(policy),
                encoding="utf-8",
            )
            return subprocess.run(
                ["python3", str(root / "scripts" / CHECKER.name)],
                check=False,
                capture_output=True,
                text=True,
            )

    def test_accepts_active_only_successor_release(self):
        result = self.run_checker(
            "0.11.2",
            [NEW_KEY],
            {
                "activeManifestSigningPublicKeyBase64": NEW_KEY,
                "previousTrustedManifestSigningPublicKeysBase64": [],
                "retiredManifestSigningPublicKeys": [
                    {
                        "publicKeyBase64": OLD_KEY,
                        "firstUntrustedVersion": "0.11.2",
                    }
                ],
            },
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_accepts_old_active_plus_pending_key_in_bridge_release(self):
        result = self.run_checker(
            "0.11.1",
            [OLD_KEY, NEW_KEY],
            bridge(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_accepts_promoted_bridge_keys_regardless_of_array_order(self):
        result = self.run_checker(
            "0.11.1",
            [OLD_KEY, NEW_KEY],
            {
                "activeManifestSigningPublicKeyBase64": NEW_KEY,
                "bridgeReleaseVersion": "0.11.1",
                "previousTrustedManifestSigningPublicKeysBase64": [OLD_KEY],
            },
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_retired_key_at_first_untrusted_version(self):
        result = self.run_checker(
            "0.11.2",
            [NEW_KEY, OLD_KEY],
            {
                "activeManifestSigningPublicKeyBase64": NEW_KEY,
                "previousTrustedManifestSigningPublicKeysBase64": [OLD_KEY],
                "retiredManifestSigningPublicKeys": [
                    {
                        "publicKeyBase64": OLD_KEY,
                        "firstUntrustedVersion": "0.11.2",
                    }
                ],
            },
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("retired update key is still trusted", result.stderr)

    def test_rejects_transitional_key_in_release_after_bridge(self):
        result = self.run_checker(
            "0.11.2",
            [NEW_KEY, OLD_KEY],
            {
                "activeManifestSigningPublicKeyBase64": NEW_KEY,
                "bridgeReleaseVersion": "0.11.1",
                "previousTrustedManifestSigningPublicKeysBase64": [OLD_KEY],
            },
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("survived beyond bridge release 0.11.1", result.stderr)

    def test_rejects_a_compiled_key_missing_from_policy(self):
        result = self.run_checker(
            "0.11.2",
            [NEW_KEY, OLD_KEY],
            {
                "activeManifestSigningPublicKeyBase64": NEW_KEY,
                "previousTrustedManifestSigningPublicKeysBase64": [],
            },
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match active + transitional policy keys", result.stderr)


class TestPromotionDates(unittest.TestCase):
    run_checker = TestUpdateSigningPolicy.run_checker

    def assert_refused(self, policy, text):
        result = self.run_checker("0.11.1", [OLD_KEY, NEW_KEY], policy)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(text, result.stderr)
        # One ERROR line, never an uncaught exception.
        self.assertTrue(result.stderr.startswith("ERROR: "), result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def assert_passes(self, policy):
        result = self.run_checker("0.11.1", [OLD_KEY, NEW_KEY], policy)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_the_tracked_policy_passes(self):
        result = subprocess.run(["python3", str(CHECKER)], check=False, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_bridge_needs_a_not_before(self):
        policy = bridge()
        del policy["pendingSignerPromotionNotBefore"]
        self.assert_refused(policy, "a pending update key needs pendingSignerPromotionNotBefore")

    def test_a_bridge_keeping_the_previous_rotation_s_promotion_time_passes(self):
        self.assert_passes(bridge(signerPromotedAt=utc(-200)))

    def test_a_bridge_keeping_the_previous_rotation_s_not_before_is_refused(self):
        # After an on-time promotion the kept date is at or before signerPromotedAt.
        for not_before in (utc(-201), utc(-200)):
            with self.subTest(not_before):
                self.assert_refused(bridge(pendingSignerPromotionNotBefore=not_before, signerPromotedAt=utc(-200)),
                                    "is not later than the previous promotion")
        # The same instant in the other written form.
        self.assert_refused(bridge(pendingSignerPromotionNotBefore=utc(-200).replace(".000Z", "Z"),
                                   signerPromotedAt=utc(-200)), "is not later than the previous promotion")
        self.assert_passes(bridge(pendingSignerPromotionNotBefore=utc(14), signerPromotedAt=utc(-200)))
        self.assert_refused(bridge(signerPromotedAt=utc(-200)[:10]), "signerPromotedAt must be a UTC time")

    def test_a_bridge_keeping_an_early_promotion_s_not_before_is_refused(self):
        # After an early promotion the kept date is later than signerPromotedAt, and the record names it.
        stale = utc(-190)
        for named in (stale, stale.replace(".000Z", "Z")):
            with self.subTest(named):
                self.assert_refused(bridge(pendingSignerPromotionNotBefore=stale, signerPromotedAt=utc(-200),
                                           earlySignerPromotion={"notBefore": named}), "named by its earlySignerPromotion")
        self.assert_passes(bridge(signerPromotedAt=utc(-200), earlySignerPromotion={"notBefore": stale}))
        self.assert_refused(bridge(earlySignerPromotion={"notBefore": "soon"}), "earlySignerPromotion.notBefore must be")

    def test_a_not_before_that_is_not_a_utc_time_is_refused(self):
        later = utc(14)
        for value in (later[:10], later.replace("Z", "+00:00"), later.replace(".000Z", ""), later + ":00", 1):
            with self.subTest(value):
                self.assert_refused(bridge(pendingSignerPromotionNotBefore=value), "pendingSignerPromotionNotBefore")
        self.assert_refused(bridge(pendingSignerPromotionNotBefore=later[:5] + "13" + later[7:]),
                            "pendingSignerPromotionNotBefore is not a valid time")
        self.assert_passes(bridge(pendingSignerPromotionNotBefore=utc(14).replace(".000Z", "Z")))

    def test_a_promotion_at_or_after_its_not_before_passes(self):
        not_before = utc(-30)
        self.assert_passes(promoted(pendingSignerPromotionNotBefore=not_before, signerPromotedAt=utc(-29)))
        self.assert_passes(promoted(pendingSignerPromotionNotBefore=not_before, signerPromotedAt=not_before))
        # The same instant written without and with milliseconds: compared as times, not as text.
        self.assert_passes(promoted(pendingSignerPromotionNotBefore=not_before.replace(".000Z", "Z"),
                                    signerPromotedAt=not_before))

    def test_a_promotion_before_its_not_before_is_refused(self):
        self.assert_refused(promoted(pendingSignerPromotionNotBefore=utc(-10), signerPromotedAt=utc(-11)),
                            "before its not-before")

    def test_an_early_promotion_with_its_record_passes(self):
        not_before = utc(-10)
        self.assert_passes(promoted(pendingSignerPromotionNotBefore=not_before, signerPromotedAt=utc(-11),
                                    earlySignerPromotion={"notBefore": not_before}))

    def test_an_early_promotion_with_another_rotation_s_record_is_refused(self):
        for early in ({"notBefore": utc(-200)}, {}, utc(-10), None):
            with self.subTest(early):
                self.assert_refused(promoted(pendingSignerPromotionNotBefore=utc(-10), signerPromotedAt=utc(-11),
                                             earlySignerPromotion=early), "no earlySignerPromotion record names")

    def test_a_promoted_policy_keeping_its_not_before_needs_its_promotion_time(self):
        self.assert_refused(promoted(pendingSignerPromotionNotBefore=utc(-10)), "signerPromotedAt must be a UTC time")
        self.assert_refused(promoted(pendingSignerPromotionNotBefore=utc(-10), signerPromotedAt=utc(-9)[:10]),
                            "signerPromotedAt must be a UTC time")

    def test_a_promoted_policy_without_a_not_before_is_not_dated(self):
        self.assert_passes(promoted(signerPromotedAt=utc(-1)))


if __name__ == "__main__":
    unittest.main()
