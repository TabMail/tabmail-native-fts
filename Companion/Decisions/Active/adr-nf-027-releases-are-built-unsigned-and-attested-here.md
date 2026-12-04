# ADR-NF-027: Releases Are Built Unsigned and Attested in This Repository

**Status:** Accepted · **Date:** 2026-12-04

## Context

Until now no public record tied a shipped helper to a commit. The macOS binary was built on a release
maintainer's Mac, and the Windows and Linux binaries were built by private workflows that could build any ref.
The private signing and publishing step needs an input it can check before it signs anything.

## Decision

- **A release tag builds the release.** `.github/workflows/build-unsigned.yml` runs only when a tag is pushed.
  `scripts/check-release-tag.py` refuses, before any build, a tag that is not `vX.Y.Z`, whose commit is not on
  `main`, or whose version is not both `Cargo.toml`'s package version and `src/config.rs`'s `HOST_VERSION` (both
  read at the tag's commit). A release never moves a tag; a failed build or a later rejection is fixed by a new
  version.
- **The build jobs hold nothing.** One job per platform (macOS universal, Windows x86_64, Linux x86_64), each with
  a read-only token and no secret, environment or Actions cache, builds with `cargo build --release --locked` on
  an exact runner label and an exact Rust toolchain whose `rustc -V` the job checks. Each runs
  `scripts/check-update-signing-policy.py` and `scripts/check-third-party-notices.py`, as every release flow did.
  The macOS job keeps the runner's home folder out of the binary and checks both slices. Each hands on one binary
  and reports its SHA-256 as a job output.
- **A separate job attests and publishes, and builds nothing.** It receives the three binaries by exact name.
  `scripts/check-release-artifacts.py` refuses any extra, missing or changed file: a build step can reach the
  run's artifact token, so the hashes come from each build job's own output. The job then attests the binaries
  and the notices file and creates the tag's Release as a pre-release holding
  `fts_helper-<ver>-<platform>-unsigned[.exe]`, `fts_helper-<ver>-THIRD_PARTY_NOTICES.txt` and the attestation
  bundle. The crates' build scripts therefore never hold a token that can attest or write.
- **The workflow's text is tested.** `tests/test_build_unsigned_workflow.py` pins the tag-only trigger, no
  secrets, environment or cache, the expression allow-list, no expression inside a `run:` script (values reach
  scripts only through `env:`), each job's permissions, the exact labels and toolchain, the locked builds and both
  checks, the order of the attest job's steps, and full-SHA action pins.
- **Signing and publishing stay private.** The signed binaries, installers and update manifests are made from
  these files by a separate run that verifies the attestation first. The CDN keeps the names clients read today.

## Consequences

- Every release names the commit and workflow it was built from, and anyone can check a binary against it with
  `gh attestation verify`.
- The C compilers come with the runner image behind its label, which GitHub updates; the label fixes the OS and
  its glibc, the job fixes the Rust toolchain.
- The Release stays a pre-release until the signed files are attached.

## Related

ADR-NF-024 (the notices file ships with every form, and is attested here).
