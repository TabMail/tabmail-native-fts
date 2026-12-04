#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""The release build workflow (.github/workflows/build-unsigned.yml) runs in this public repository.

It may only start from a tag push, may never see a secret, an environment or a cache, uses only actions
pinned to a full commit SHA, builds with an exact toolchain on exact runner labels, and keeps the jobs that
build apart from the one that attests and publishes. The file is read as text, as the workflow's own rules
are about its text.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "build-unsigned.yml"

BUILD_JOBS = ("build-macos", "build-windows", "build-linux")
RUNNER_LABELS = {
    "check-tag": "ubuntu-24.04",
    "build-macos": "macos-15",
    "build-windows": "windows-2025",
    "build-linux": "ubuntu-24.04",
    "attest": "ubuntu-24.04",
}
ALLOWED_EXPRESSIONS = {
    "github.ref",
    "github.ref_name",
    "github.token",
    "runner.temp",
    "steps.hash.outputs.sha256",
    "steps.attest.outputs.bundle-path",
    "needs.build-macos.outputs.sha256",
    "needs.build-windows.outputs.sha256",
    "needs.build-linux.outputs.sha256",
}
EXPRESSION = re.compile(r"\$\{\{(.*?)\}\}", re.S)
BLOCK_SCALAR = re.compile(r"^(\s*)(- )?[A-Za-z0-9_-]+:\s*[|>][-+]?\s*$")


def lines(text):
    """The lines, trailing spaces removed, without the YAML comment lines.

    A line starting with # inside a block scalar (a `run: |` script) is not a YAML comment: GitHub still
    evaluates any expression in it, so it is kept.
    """
    out = []
    block_indent = None
    for line in text.split("\n"):
        line = line.rstrip()
        indent = len(line) - len(line.lstrip())
        if block_indent is not None and line.strip() and indent <= block_indent:
            block_indent = None
        if block_indent is None and line.strip().startswith("#"):
            continue
        out.append(line)
        if block_indent is None:
            match = BLOCK_SCALAR.match(line)
            if match:
                block_indent = len(match.group(1))
    return out


def jobs(all_lines):
    """Each job's lines, keyed by its name."""
    start = all_lines.index("jobs:")
    result = {}
    name = None
    for line in all_lines[start + 1:]:
        match = re.fullmatch(r"  ([a-z-]+):", line)
        if match:
            name = match.group(1)
            result[name] = []
        elif name is not None:
            result[name].append(line)
    return result


def steps(job_lines):
    """Each step's lines, in order."""
    result = []
    for line in job_lines:
        if line.startswith("      - "):
            result.append([line])
        elif result and (line.startswith("        ") or not line.strip()):
            result[-1].append(line)
    return result


def run_scripts(text_lines):
    """The text of every `run:` script, single-line or block."""
    scripts = []
    index = 0
    while index < len(text_lines):
        line = text_lines[index]
        match = re.match(r"^(\s*)run:\s*(.*)$", line)
        if not match:
            index += 1
            continue
        indent, rest = len(match.group(1)), match.group(2)
        if rest in ("|", ">", "|-", ">-"):
            body = []
            index += 1
            while index < len(text_lines) and (not text_lines[index].strip()
                                                or len(text_lines[index]) - len(text_lines[index].lstrip()) > indent):
                body.append(text_lines[index])
                index += 1
            scripts.append("\n".join(body))
        else:
            scripts.append(rest)
            index += 1
    return scripts


def block_permissions(job_lines):
    start = job_lines.index("    permissions:")
    granted = []
    for line in job_lines[start + 1:]:
        if not line.startswith("      "):
            break
        granted.append(line.strip())
    return granted


class TestBuildUnsignedWorkflow(unittest.TestCase):
    def setUp(self):
        self.text = WORKFLOW.read_text(encoding="utf-8")
        self.lines = lines(self.text)
        self.body = "\n".join(self.lines)
        self.jobs = jobs(self.lines)

    def test_it_starts_only_from_a_tag_push(self):
        start = self.lines.index("on:")
        trigger = []
        for line in self.lines[start + 1:]:
            if line and not line.startswith(" "):
                break
            if line.strip():
                trigger.append(line.strip())
        self.assertEqual(trigger, ["push:", "tags:", '- "v*"'])

    def test_it_names_no_secret_environment_or_cache(self):
        lowered = self.body.lower()
        self.assertNotIn("secrets", lowered)
        self.assertNotIn("inherit", lowered)
        self.assertNotIn("environment:", lowered)
        self.assertNotIn("cache", lowered)

    def test_it_grants_nothing_by_default(self):
        self.assertIn("permissions: {}", self.lines)

    def test_its_expressions_are_only_the_few_it_needs(self):
        found = {expression.strip() for expression in EXPRESSION.findall(self.body)}
        self.assertEqual(found, ALLOWED_EXPRESSIONS)

    def test_no_run_script_holds_an_expression(self):
        scripts = run_scripts(self.lines)
        self.assertGreaterEqual(len(scripts), 15)
        for script in scripts:
            self.assertNotIn("${{", script, script)

    def test_a_comment_line_inside_a_run_script_is_read(self):
        fixture = lines("    steps:\n      - name: x\n        run: |\n          set -e\n"
                        "          # ${{ toJSON(\n          secrets) }}\n"
                        "      # a YAML comment ${{ secrets.X }}\n      - name: y\n        run: echo y\n")
        scripts = run_scripts(fixture)
        self.assertEqual(len(scripts), 2)
        self.assertIn("${{", scripts[0])
        self.assertEqual(EXPRESSION.findall("\n".join(fixture)), [" toJSON(\n          secrets) "])

    def test_no_step_or_job_runs_on_a_condition_or_continues_on_error(self):
        for line in self.lines:
            self.assertIsNone(re.match(r"^\s*(- )?if\s*:", line), line)
        self.assertNotIn("continue-on-error", self.body)

    def test_the_run_script_reader_sees_an_inline_expression(self):
        fixture = lines("    steps:\n      - name: x\n        run: |\n          echo ${{ needs.a.outputs.b }}\n"
                        "      - name: y\n        run: echo ${{ github.token }}\n")
        scripts = run_scripts(fixture)
        self.assertEqual(len(scripts), 2)
        self.assertTrue(all("${{" in script for script in scripts))

    def test_the_jobs_are_the_tag_check_three_builds_and_the_attest_job(self):
        self.assertEqual(set(self.jobs), set(RUNNER_LABELS))

    def test_every_job_runs_on_its_exact_runner_label(self):
        for name, label in RUNNER_LABELS.items():
            self.assertIn(f"    runs-on: {label}", self.jobs[name], name)
        self.assertNotIn("-latest", self.body)

    def test_the_tag_check_runs_before_every_build(self):
        self.assertIn('        run: python3 -I scripts/check-release-tag.py "$TAG" origin/main', self.jobs["check-tag"])
        for name in BUILD_JOBS:
            self.assertIn("    needs: check-tag", self.jobs[name], name)
        self.assertIn("    needs: [build-macos, build-windows, build-linux]", self.jobs["attest"])

    def test_the_build_jobs_and_the_tag_check_may_only_read(self):
        for name in ("check-tag", *BUILD_JOBS):
            self.assertEqual(block_permissions(self.jobs[name]), ["contents: read"], name)

    def test_the_attest_job_grants_only_what_publishing_needs(self):
        granted = block_permissions(self.jobs["attest"])
        self.assertEqual(sorted(granted), ["attestations: write", "contents: write", "id-token: write"])

    def test_each_build_job_checks_the_exact_toolchain(self):
        for name in BUILD_JOBS:
            text = "\n".join(self.jobs[name])
            self.assertIn('rustup toolchain install "$RUST_TOOLCHAIN"', text, name)
            self.assertIn('          [ "$(rustc -V)" = "$RUSTC_VERSION" ] || {\n'
                          '            echo "::error::$RUSTC_VERSION is required"\n'
                          '            exit 1\n'
                          '          }', text, name)
        self.assertRegex(self.body, r'\n  RUST_TOOLCHAIN: "\d+\.\d+\.\d+"\n')
        self.assertRegex(self.body, r'\n  RUSTC_VERSION: "rustc \d+\.\d+\.\d+ \([0-9a-f]{9} \d{4}-\d{2}-\d{2}\)"\n')
        self.assertIn('  RUSTUP_TOOLCHAIN: "', self.body)

    def test_each_build_job_builds_locked_and_runs_both_checks(self):
        for name in BUILD_JOBS:
            text = "\n".join(self.jobs[name])
            builds = re.findall(r"cargo build[^\n]*", text)
            self.assertTrue(builds, name)
            for build in builds:
                self.assertIn("--release --locked", build, name)
            self.assertIn("scripts/check-update-signing-policy.py", text, name)
            self.assertIn("scripts/check-third-party-notices.py .", text, name)

    def test_the_macos_build_keeps_the_home_folder_out_and_both_slices_in(self):
        text = "\n".join(self.jobs["build-macos"])
        self.assertIn('export RUSTFLAGS="--remap-path-prefix=${HOME}=~"', text)
        self.assertIn('          if strings -a "$RUNNER_TEMP/out/fts_helper-macos-universal" | grep -F "$HOME" >/dev/null; then\n'
                      '            echo "::error::the binary still contains the runner\'s home folder"\n'
                      '            exit 1\n'
                      '          fi', text)
        self.assertIn('          [ "$archs" = "arm64 x86_64" ] || {\n'
                      '            echo "::error::the universal binary does not hold exactly x86_64 and arm64"\n'
                      '            exit 1\n'
                      '          }', text)

    def test_each_build_job_hands_on_one_binary_and_its_hash(self):
        for name in BUILD_JOBS:
            job = self.jobs[name]
            self.assertIn("      sha256: ${{ steps.hash.outputs.sha256 }}", job, name)
            text = "\n".join(job)
            self.assertEqual(text.count("uses: actions/upload-artifact@"), 1, name)
            self.assertIn("          retention-days: 1", job, name)
            self.assertIn("          if-no-files-found: error", job, name)

    def test_the_attest_job_builds_nothing(self):
        text = "\n".join(self.jobs["attest"])
        for command in ("cargo", "rustup", "rustc", "lipo", "make", "npm"):
            self.assertNotIn(command, text)

    def test_the_attest_job_receives_each_binary_by_name_and_checks_it_before_attesting(self):
        attest_steps = steps(self.jobs["attest"])
        names = [step[0] for step in attest_steps]
        downloads = [step for step in attest_steps if any("actions/download-artifact@" in line for line in step)]
        self.assertEqual(len(downloads), 3)
        received = [line.strip() for step in downloads for line in step if line.startswith("          name: ")]
        handed_on = [line.strip() for job in BUILD_JOBS for line in self.jobs[job] if line.startswith("          name: ")]
        expected = ["name: fts_helper-macos-universal", "name: fts_helper-windows-x86_64.exe", "name: fts_helper-linux-x86_64"]
        self.assertEqual(received, expected)
        self.assertEqual(handed_on, expected)
        check = names.index("      - name: Check the binaries are the ones the build jobs reported")
        attest = names.index("      - name: Attest the binaries and the notices")
        self.assertLess(max(names.index(step[0]) for step in downloads), check)
        self.assertLess(check, attest)
        check_text = "\n".join(attest_steps[check])
        self.assertIn("python3 -I scripts/check-release-artifacts.py", check_text)
        for job in BUILD_JOBS:
            self.assertIn(f"${{{{ needs.{job}.outputs.sha256 }}}}", check_text)

    def test_the_attestation_covers_exactly_the_named_release_files(self):
        self.assertIn("          subject-path: ${{ runner.temp }}/out/fts_helper-*", self.jobs["attest"])
        self.assertEqual(self.body.count("subject-path:"), 1)

    def test_the_release_is_a_pre_release_of_the_existing_tag_with_unsigned_names(self):
        job = [line for line in self.jobs["attest"] if line.strip()]
        text = "\n".join(job)
        self.assertTrue(text.endswith(
            '          gh release create "$TAG" \\\n'
            '            --repo "$GITHUB_REPOSITORY" \\\n'
            '            --verify-tag \\\n'
            '            --prerelease \\\n'
            '            --title "$TAG" \\\n'
            '            --notes-file "$RUNNER_TEMP/notes.md" \\\n'
            '            "$RUNNER_TEMP"/out/*'), text[-600:])
        self.assertEqual(self.body.count("gh release create"), 1)
        self.assertNotIn("--latest", self.body)
        for asset in ('fts_helper-$version-macos-universal-unsigned"',
                      'fts_helper-$version-windows-x86_64-unsigned.exe"',
                      'fts_helper-$version-linux-x86_64-unsigned"',
                      'fts_helper-$version-THIRD_PARTY_NOTICES.txt"',
                      'fts_helper-$version-unsigned.attestation.jsonl"'):
            self.assertIn(asset, text)

    def test_every_action_is_pinned_to_a_full_commit(self):
        uses = [line.strip() for line in self.lines if re.match(r"^\s*(- )?uses:", line)]
        self.assertGreaterEqual(len(uses), 9)
        for line in uses:
            reference = line.split("@", 1)[1].split(" ", 1)[0] if "@" in line else ""
            self.assertRegex(reference, r"^[0-9a-f]{40}$", line)

    def test_every_checkout_drops_its_credentials(self):
        stripped = [line.strip() for line in self.lines]
        checkouts = [i for i, line in enumerate(stripped) if "uses: actions/checkout@" in line]
        self.assertEqual(len(checkouts), 5)
        for index in checkouts:
            following = []
            for line in stripped[index + 1:]:
                if line.startswith("- "):
                    break
                following.append(line)
            self.assertIn("persist-credentials: false", following)


if __name__ == "__main__":
    unittest.main()
