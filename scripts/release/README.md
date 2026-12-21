# Release publication

Releases are cut by `.github/workflows/release.yml`: `workflow_dispatch` with a
version opens a `release/vX.Y.Z` PR (workspace version bump in `Cargo.toml` +
`Cargo.lock`); merging that PR runs the `publish` jobs, which build the
five-platform matrix, assemble `mixin-agent-<version>-<platform>.tar.gz` +
`SHA256SUMS` + `manifest.json` per target, emit `latest.json` + the `stable`
pointer + `install.sh` + `install.ps1`, create the annotated tag `vX.Y.Z` via
the GitHub API and publish the GitHub release (draft -> assets -> publish).
Only the repository's own GITHUB_TOKEN is used; the channel is stable-only.

The channel layout (read by `pa-core::update` and the installers):

- `{repo}/releases/latest/download/latest.json` — channel manifest (`version`,
  `binaries_v2` rows for the five platforms);
- `{repo}/releases/latest/download/stable` — the version pointer (one line);
- `{repo}/releases/latest/download/install.sh` / `install.ps1` — the installer
  scripts (the repo copies);
- `{repo}/releases/download/v<version>/mixin-agent-<version>-<platform>.tar.gz`
  and `SHA256SUMS`.

The archives are assembled by `scripts/release/assemble_artifacts.py`; the
bundled catalog comes from `scripts/release/bundle_catalog.py`.
