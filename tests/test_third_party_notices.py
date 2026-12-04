#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""THIRD_PARTY_NOTICES.txt credits every crate the helper is built from, with real license texts."""

import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "scripts" / "check-third-party-notices.py"
GENERATOR = ROOT / "scripts" / "generate-third-party-notices.sh"
NOTICES = ROOT / "THIRD_PARTY_NOTICES.txt"

spec = importlib.util.spec_from_file_location("check_third_party_notices", CHECKER)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class TestThirdPartyNotices(unittest.TestCase):
    def test_the_repository_notices_credit_every_shipped_crate(self):
        result = subprocess.run([sys.executable, "-I", str(CHECKER), str(ROOT)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_every_release_target_is_covered(self):
        # Thunderbird ships macOS universal, Windows x64 and Linux x64; Voice adds the arm64 builds.
        self.assertEqual(set(checker.targets(ROOT)), {
            "aarch64-apple-darwin", "x86_64-apple-darwin",
            "x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc",
            "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu",
        })

    def test_a_crate_missing_from_the_notices_is_reported(self):
        notices = "- serde 1.0.217 (https://github.com/serde-rs/serde)\n"
        found = checker.problems(notices, {"serde 1.0.217", "ring 0.17.14"})
        self.assertEqual(len(found), 1)
        self.assertIn("ring 0.17.14", found[0])
        self.assertNotIn("serde", found[0])

    def test_a_crate_credited_at_another_version_is_reported(self):
        found = checker.problems("- ring 0.17.13 (https://github.com/briansmith/ring)\n",
                                 {"ring 0.17.14"})
        self.assertEqual(len(found), 1)
        self.assertIn("ring 0.17.14", found[0])

    def test_an_unfilled_license_template_is_reported(self):
        for placeholder in ("Copyright (c) <year> <copyright holders>", "Copyright (c) <year> <owner>."):
            found = checker.problems(f"- ring 0.17.14\n\n{placeholder}\n", {"ring 0.17.14"})
            self.assertEqual(len(found), 1, placeholder)
            self.assertIn("unfilled license template", found[0])

    def test_the_apache_appendix_is_not_mistaken_for_a_template(self):
        notices = "- tokenizers 0.21.4\n\n   Copyright [yyyy] [name of copyright owner]\n"
        self.assertEqual(checker.problems(notices, {"tokenizers 0.21.4"}), [])

    def test_the_notices_carry_the_components_outside_the_crate_list(self):
        text = NOTICES.read_text(encoding="utf-8")
        for needle in (
            "https://github.com/TabMail/tabmail-native-fts",  # MPL-2.0 source offer
            "Copyright (c) The Rust Project Contributors",  # the Rust standard library
            "all-MiniLM-L6-v2",  # the embedding model
            "Copyright (c) Microsoft Corporation",  # its MIT base model
            "Copyright (c) 2002-2021  K.Kosako",  # Oniguruma, compiled in by onig_sys
            "The author disclaims copyright to this source code.",  # SQLite
            "Copyright (c) 2024 Alex Garcia",  # sqlite-vec
            "Community Data License Agreement - Permissive - Version 2.0",  # webpki-roots
            "Copyright 2015-2020 the fiat-crypto authors",  # fiat-crypto code compiled into ring
            "Copyright © 1991-2018 Unicode, Inc.",  # regex-syntax's Unicode tables
            # ring and rustls-webpki files that carry their own ISC notice
            "Copyright (c) 2014, Google Inc.", "Portions Copyright (c) 2014, 2015, Google Inc.",
            "Copyright (c) 2015, Google Inc.", "Portions Copyright (c) 2016, Google Inc.",
            "Copyright (c) 2019, Google Inc.", "Copyright (c) 2014, Intel Corporation.",
            "Copyright 2016 Simon Sapin.", "Copyright 2018 Trent Clarke.", "Copyright 2016 David Judd.",
            "Copyright 2023 Daniel McCarney.", "Copyright 2022 Rafael Fernández López.",
        ):
            self.assertIn(needle, text)

    def test_the_notices_are_plain_text(self):
        text = NOTICES.read_text(encoding="utf-8")
        for escaped in ("&quot;", "&amp;", "&lt;", "&gt;", "&#x"):
            self.assertNotIn(escaped, text)

    def test_a_license_without_its_text_is_reported(self):
        notices = sample_notices().replace(MIT_TEXT, "")
        found = checker.problems(notices, {"serde 1.0.217"})
        self.assertEqual(len(found), 1)
        self.assertIn("no text: MIT License (MIT)", found[0])
        self.assertEqual(checker.problems(sample_notices(), {"serde 1.0.217"}), [])

    def test_a_crate_missing_from_a_license_its_clarification_names_is_reported(self):
        # cargo-about ignores a clarification whose pinned file changed and falls back to the
        # crate's own files: onig_sys then appears under MIT only, without Oniguruma's BSD notice.
        clarified = {"onig_sys": ["MIT", "BSD-2-Clause"], "absent-crate": ["ISC"]}
        notices = sample_notices("onig_sys 69.9.1")
        found = checker.problems(notices, {"onig_sys 69.9.1"}, clarified)
        self.assertEqual(len(found), 1)
        self.assertIn("does not credit onig_sys under BSD-2-Clause", found[0])
        self.assertNotIn("absent-crate", found[0])  # not shipped, so not required
        bsd = ("\n" + "=" * 80 + "\nBSD 2-Clause \"Simplified\" License (BSD-2-Clause)\nUsed by:\n- onig_sys 69.9.1\n"
               + "-" * 80 + "\n\nCopyright (c) 2099 Fixture Authors\n")
        self.assertEqual(checker.problems(notices + bsd, {"onig_sys 69.9.1"}, clarified), [])

    def test_every_clarification_names_the_licenses_of_its_files(self):
        clarified = checker.clarified_licenses(ROOT)
        self.assertEqual(sorted(clarified["onig_sys"]), ["BSD-2-Clause", "MIT"])
        self.assertEqual(sorted(clarified["libsqlite3-sys"]), ["MIT", "blessing"])
        self.assertEqual(set(clarified["ring"]), {"ISC", "Apache-2.0", "MIT"})
        self.assertEqual(clarified["rustls-webpki"], ["ISC", "ISC", "ISC"])
        self.assertEqual(sorted(clarified["regex-syntax"]), ["MIT", "Unicode-DFS-2016"])

    def test_a_crate_credited_in_fewer_sections_than_its_pinned_files_is_reported(self):
        # rustls-webpki's own LICENSE is ISC too, so after a fallback it is still credited under ISC,
        # but without the two files that carry other copyright holders.
        clarified = {"rustls-webpki": ["ISC", "ISC", "ISC"]}
        one = ("\n" + "=" * 80 + "\nISC License (ISC)\nUsed by:\n- rustls-webpki 0.103.16\n" + "-" * 80
               + "\n\nCopyright 2015 Brian Smith.\n")
        notices = sample_notices().replace("- serde 1.0.217", "- rustls-webpki 0.103.16") + one
        found = checker.problems(notices, {"rustls-webpki 0.103.16"}, clarified)
        self.assertEqual(len(found), 1)
        self.assertIn("rustls-webpki in all 3 of its pinned license files (found 2)", found[0])
        three = notices + one.replace("2015 Brian Smith", "2023 Fixture Author")
        self.assertEqual(checker.problems(three, {"rustls-webpki 0.103.16"}, clarified), [])


MIT_TEXT = "Copyright (c) 2014 The Serde Authors\n\nPermission is hereby granted, free of charge, ...\n"


def sample_notices(*crates):
    used_by = "".join(f"- {c} (https://example.com/{c.split()[0]})\n" for c in crates or ("serde 1.0.217",))
    return ("THIRD-PARTY SOFTWARE NOTICES\n" + "=" * 80 + "\n\nPART 1\n\nPART 2. RUST CRATES\n\n"
            + "=" * 80 + "\nMIT License (MIT)\nUsed by:\n" + used_by + "-" * 80 + "\n\n" + MIT_TEXT)


FAKE_CARGO = """#!{python}
# A stand-in for cargo: `tree` and `about` answer from files named in the environment, and every
# call is logged.
import json, os, shutil, sys
args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(args) + "\\n")
if args[:1] == ["tree"]:
    sys.stderr.write(os.environ.get("FAKE_TREE_STDERR", ""))
    sys.stdout.write(open(os.environ["FAKE_TREE_OUT"]).read())
    sys.exit(int(os.environ.get("FAKE_TREE_RC", "0")))
if args[:2] == ["about", "--version"]:
    print("cargo-about " + os.environ["FAKE_ABOUT_VERSION"])
    sys.exit(0)
if args[:2] == ["about", "generate"]:
    shutil.copyfile(os.environ["FAKE_ABOUT_OUT"], args[args.index("-o") + 1])
    sys.exit(0)
sys.exit(101)
"""


class TestNoticeScripts(unittest.TestCase):
    """The checker and the generator, run as the release flows run them, against a stand-in cargo."""

    TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-apple-darwin")

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.root = self.tmp / "repo"
        (self.root / "scripts").mkdir(parents=True)
        shutil.copy(CHECKER, self.root / "scripts")
        shutil.copy(GENERATOR, self.root / "scripts")
        (self.root / "about.toml").write_text(
            "accepted = [\"MIT\"]\ntargets = [\n" + "".join(f'    "{t}",\n' for t in self.TARGETS) + "]\n")
        bin_dir = self.tmp / "bin"
        bin_dir.mkdir()
        cargo = bin_dir / "cargo"
        cargo.write_text(FAKE_CARGO.replace("{python}", sys.executable))
        cargo.chmod(0o755)
        self.log = self.tmp / "cargo.log"
        self.tree = self.tmp / "tree.txt"
        self.tree.write_text("tabmail-native-fts v0.12.2 (/repo)\nserde v1.0.217\nserde v1.0.217 (*)\n")
        self.generated = self.tmp / "generated.txt"
        self.env = {
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.tmp),
            "CARGO": str(cargo),
            "FAKE_LOG": str(self.log),
            "FAKE_TREE_OUT": str(self.tree),
            "FAKE_ABOUT_VERSION": "0.9.3",
            "FAKE_ABOUT_OUT": str(self.generated),
        }

    def run_checker(self, **env):
        return subprocess.run([sys.executable, "-I", str(self.root / "scripts" / CHECKER.name), str(self.root)],
                              capture_output=True, text=True, env={**self.env, **env})

    def run_generator(self, **env):
        return subprocess.run(["bash", str(self.root / "scripts" / GENERATOR.name)],
                              capture_output=True, text=True, env={**self.env, **env})

    def cargo_calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def write_notices(self, *crates):
        (self.root / "THIRD_PARTY_NOTICES.txt").write_text(sample_notices(*crates))

    def test_complete_notices_pass_and_every_target_is_queried(self):
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        result = self.run_checker()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("credits every shipped crate", result.stdout)
        [call] = self.cargo_calls()
        self.assertEqual(call[0], "tree")
        self.assertIn("--locked", call)
        self.assertEqual([call[i + 1] for i, a in enumerate(call) if a == "--target"], list(self.TARGETS))
        # A release builder caches only its own platform's crates; the check must be free to fetch
        # the rest (an offline query fails on a fresh cache).
        self.assertNotIn("--offline", call)

    def test_a_shipped_crate_missing_from_the_notices_fails(self):
        self.write_notices("tabmail-native-fts 0.12.2")
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("does not credit: serde 1.0.217", result.stderr)

    def test_a_missing_notices_file_fails_before_cargo_runs(self):
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("THIRD_PARTY_NOTICES.txt is missing", result.stderr)
        self.assertEqual(self.cargo_calls(), [])

    def test_a_cargo_failure_fails(self):
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        result = self.run_checker(FAKE_TREE_RC="101", FAKE_TREE_STDERR="error: failed to download")
        self.assertEqual(result.returncode, 1)
        self.assertIn("cargo tree failed", result.stderr)
        self.assertIn("failed to download", result.stderr)

    def test_an_empty_dependency_graph_fails(self):
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        self.tree.write_text("")
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("cargo tree listed no crates", result.stderr)

    def test_an_about_toml_without_targets_fails_before_cargo_runs(self):
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        (self.root / "about.toml").write_text("accepted = [\"MIT\"]\n")
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("names no release targets", result.stderr)
        self.assertEqual(self.cargo_calls(), [])

    def test_a_crate_missing_from_a_license_its_clarification_names_fails(self):
        with open(self.root / "about.toml", "a") as about:
            about.write('[serde.clarify]\nlicense = "MIT AND ISC"\n'
                        '[[serde.clarify.files]]\npath = "LICENSE-MIT"\nlicense = "MIT"\nchecksum = "00"\n'
                        '[[serde.clarify.files]]\npath = "LICENSE-ISC"\nlicense = "ISC"\nchecksum = "00"\n')
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("does not credit serde under ISC", result.stderr)

    def test_a_clarification_file_without_a_license_fails(self):
        with open(self.root / "about.toml", "a") as about:
            about.write('[serde.clarify]\nlicense = "MIT"\n[[serde.clarify.files]]\npath = "LICENSE-MIT"\nchecksum = "00"\n')
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        result = self.run_checker()
        self.assertEqual(result.returncode, 1)
        self.assertIn("a clarification file of serde names no license", result.stderr)

    def test_the_generator_writes_the_file_and_checks_it(self):
        self.generated.write_text(sample_notices("tabmail-native-fts 0.12.2", "serde 1.0.217"))
        result = self.run_generator()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.root / "THIRD_PARTY_NOTICES.txt").read_text(), self.generated.read_text())
        self.assertEqual([c[:2] for c in self.cargo_calls()], [["about", "--version"], ["about", "generate"], ["tree", "--edges"]])

    def test_the_generator_fails_when_its_output_misses_a_crate(self):
        self.generated.write_text(sample_notices("tabmail-native-fts 0.12.2"))
        result = self.run_generator()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not credit: serde 1.0.217", result.stderr)

    def test_the_generator_refuses_another_cargo_about_version(self):
        self.write_notices("tabmail-native-fts 0.12.2", "serde 1.0.217")
        before = (self.root / "THIRD_PARTY_NOTICES.txt").read_text()
        self.generated.write_text("written by the wrong cargo-about")
        result = self.run_generator(FAKE_ABOUT_VERSION="0.9.4")
        self.assertEqual(result.returncode, 1)
        self.assertIn("needs cargo-about 0.9.3 (found: cargo-about 0.9.4)", result.stderr)
        self.assertEqual((self.root / "THIRD_PARTY_NOTICES.txt").read_text(), before)
        self.assertEqual([c[:2] for c in self.cargo_calls()], [["about", "--version"]])


FIXTURE_LICENSE = """MIT License

Copyright (c) 2099 Fixture Authors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""


FIXTURE_BSD = """Copyright (c) 2099 Fixture Authors
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
"""


class TestTemplate(unittest.TestCase):
    """about.hbs and about.toml, rendered by the pinned cargo-about, reproduce each crate's own
    licenses in full, and the checker refuses a clarification cargo-about did not apply."""

    def render(self, clarify_checksum=None):
        version = subprocess.run(["cargo", "about", "--version"], capture_output=True, text=True)
        self.assertEqual(version.stdout.strip(), "cargo-about 0.9.3",
                         "needs cargo-about 0.9.3: cargo install cargo-about --version 0.9.3 --locked --features cli")
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        (tmp / "src").mkdir()
        (tmp / "src" / "lib.rs").write_text("")
        (tmp / "Cargo.toml").write_text(
            '[package]\nname = "fixture-crate"\nversion = "1.2.3"\nedition = "2021"\nlicense = "MIT"\n'
            'repository = "https://example.com/fixture-crate"\n\n[workspace]\n')
        (tmp / "LICENSE").write_text(FIXTURE_LICENSE)
        about = 'accepted = ["MIT", "BSD-2-Clause"]\n'
        if clarify_checksum is not None:
            # Like onig_sys: the crate says MIT, and a second file it bundles is BSD-2-Clause.
            (tmp / "BUNDLED-COPYING").write_text(FIXTURE_BSD)
            about += ('[fixture-crate.clarify]\nlicense = "MIT AND BSD-2-Clause"\n'
                      '[[fixture-crate.clarify.files]]\npath = "LICENSE"\nlicense = "MIT"\n'
                      f'checksum = "{hashlib.sha256(FIXTURE_LICENSE.encode()).hexdigest()}"\n'
                      '[[fixture-crate.clarify.files]]\npath = "BUNDLED-COPYING"\nlicense = "BSD-2-Clause"\n'
                      f'checksum = "{clarify_checksum}"\n')
        (tmp / "about.toml").write_text(about)
        shutil.copy(ROOT / "about.hbs", tmp)
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=tmp, check=True, capture_output=True)
        result = subprocess.run(["cargo", "about", "generate", "--frozen", "--fail", "about.hbs", "-o", "out.txt"],
                                cwd=tmp, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return (tmp / "out.txt").read_text(encoding="utf-8"), checker.clarified_licenses(tmp)

    def test_the_template_reproduces_a_crates_license_text_and_credit(self):
        rendered, _ = self.render()
        self.assertIn(FIXTURE_LICENSE.strip(), rendered)
        self.assertIn("- fixture-crate 1.2.3 (https://example.com/fixture-crate)", rendered)
        self.assertEqual(checker.problems(rendered, {"fixture-crate 1.2.3"}), [])

    def test_an_applied_clarification_passes_and_an_ignored_one_is_refused(self):
        applied, clarified = self.render(hashlib.sha256(FIXTURE_BSD.encode()).hexdigest())
        self.assertIn(FIXTURE_BSD.strip(), applied)
        self.assertEqual(checker.problems(applied, {"fixture-crate 1.2.3"}, clarified), [])
        # The bundled file changed since its checksum was pinned: cargo-about still exits 0, without
        # the bundled file's notice.
        ignored, clarified = self.render("0" * 64)
        self.assertNotIn(FIXTURE_BSD.strip(), ignored)
        found = checker.problems(ignored, {"fixture-crate 1.2.3"}, clarified)
        self.assertEqual(len(found), 1)
        self.assertIn("does not credit fixture-crate under BSD-2-Clause", found[0])



INCLUDE_STR = re.compile(r'include_str!\(concat!\(env!\("CARGO_MANIFEST_DIR"\), "/([^"]+)"\)\)')


def compiled_in_text_files():
    """Every repository file the helper compiles in with include_str!, as paths relative to ROOT."""
    sources = sorted((ROOT / "src").rglob("*.rs"))
    texts = [source.read_text() for source in sources]
    paths = sorted({path for text in texts for path in INCLUDE_STR.findall(text)})
    uses = sum(text.count("include_str!") for text in texts)
    return paths, uses, sum(len(INCLUDE_STR.findall(text)) for text in texts)


class TestCompiledInTextFiles(unittest.TestCase):
    """A Windows checkout (Git for Windows sets core.autocrlf=true) gives every file the helper compiles in as text
    with the same bytes as the repository, so the Windows binary embeds the notices published beside it."""

    def test_every_include_str_names_a_repository_file_in_the_one_form_this_test_reads(self):
        paths, uses, matched = compiled_in_text_files()
        self.assertIn("THIRD_PARTY_NOTICES.txt", paths)
        self.assertEqual(matched, uses, "an include_str! this test cannot read: name the file as the notices do")

    def test_a_crlf_checkout_gives_each_compiled_in_file_unchanged(self):
        paths, _, _ = compiled_in_text_files()
        with tempfile.TemporaryDirectory() as folder:
            env = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ}
            for path in paths:
                with self.subTest(path=path):
                    committed = subprocess.run(["git", "-C", str(ROOT), "cat-file", "blob", f":{path}"],
                                               env=env, capture_output=True, check=True).stdout
                    subprocess.run(["git", "-C", str(ROOT), "-c", "core.autocrlf=true", "-c", "core.eol=crlf",
                                    "checkout-index", f"--prefix={folder}/", "--", path],
                                   env=env, capture_output=True, check=True)
                    checked_out = (Path(folder) / path).read_bytes()
                    self.assertNotIn(b"\r", committed)
                    self.assertEqual(checked_out, committed)


if __name__ == "__main__":
    unittest.main()
