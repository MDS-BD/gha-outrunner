# Changelog

## Unreleased

### Fixes

- Upgrade actions/scaleset from 0.4.0 to 0.5.0, handling messages and acquisitions in Scaler.Scale with retry-safe processing and per-request HTTP retries.
- Require Go 1.27.3 for scaleset 0.5.0. HTTP retry diagnostics now use the SDK's DEBUG logs rather than per-attempt ERROR logs; final listener failures remain user-visible.
- Update the golang.org/x dependency family to current compatible versions.

- Retain a pool's discovery turn until it offers capacity above its existing demand, preventing an idle peer from indefinitely reserving a slot freed by job cancellation.
- Interrupt and reissue grouped long polls when their effective capacity offer changes, while retaining unacknowledged reservations and leaving ungrouped polling unchanged.
- Avoid interrupting discovery-only capacity decreases while idle, and classify intentional grouped poll cancellations as DEBUG rather than HTTP errors without hiding genuine failures.
- Apply the application's log levels to root GitHub API and message-session HTTP clients, preserving per-request retry policies and visibility of genuine errors.
- Handle SIGTERM through the normal runner shutdown path.
- Observe unexpected Tart VM and runner exits and tear down their environments without inventing a GitHub job result.
- Wait for Tart startup and processes during shutdown, clean up partial startup failures with bounded contexts, and report unresolved deletion errors.
- Replace prefix-based Tart orphan deletion with a persistent ownership manifest and exclusive host lock; protect configured base images and preserve unrecorded VMs.

### Features

- GitHub App authentication globally or per runner, with explicit PAT overrides and no silent fallback after App authentication failures.
- Shared runner groups provide process-local aggregate `max_runners` limits across runner definitions while preserving each definition's individual cap and existing behavior for ungrouped runners; queued reservations are not preempted to free capacity for other pools. Grouped Tart leases are held through confirmed clone deletion.
- Configure a global GitHub runner group ID with an optional per-runner override; omitted IDs default to group `1`.
- `outrunner service install|restart|status|uninstall` manages a macOS launchd user agent (start at login, restart on exit, logs in `~/Library/Logs/outrunner.log`), replacing `brew services`, which Homebrew casks cannot provide. `install` removes the legacy `sh.brew.outrunner` agent.

The shared-group scheduling behavior has not yet been smoke-tested against a real GitHub deployment or Tart host.

## [1.2.0] - 2026-04-20

### Features

- Multi-repo config: runners can now specify per-runner `url` and `token_file` to target different repositories from a single outrunner instance. Runners without overrides fall back to the global config values. Fully backward compatible — existing configs work unchanged.
- Scaleset clients are deduplicated by (url, token) pair, so runners targeting the same repository share a single client.
- Deterministic runner startup order (sorted alphabetically by scale set name).

## [1.1.2] - 2026-04-08

### Fixes

- Capture tart stderr on VM/runner failure — previously only logged `exit status 1` with no detail. Stderr is now streamed to a temp file and the last 1KB shown inline in the error log. Log files are cleaned up on success.

## [1.1.1] - 2026-04-06

Minor bugfix release.

### Fixes

- Disable `PrivateTmp` in systemd service — libvirt provisioner creates qcow2 overlays in `/tmp` that QEMU needs to access outside the namespace
- Clarify Windows virtiofs mount requirements in docs: WinFsp install, `VirtioFsSvc` auto-start, default drive letter (Z:)

## [1.1.0] - 2026-04-04

### Features

- Docker provisioner: bind mounts (`mounts` field with `source`, `target`, `read_only` per entry)
- Tart provisioner: shared directories via `tart run --dir` (`mounts` field with `name`, `source`, `read_only` per entry)
- Libvirt provisioner: virtiofs host directory share (`mount` field with `source`; tag derived from basename; `memoryBacking`/`memfd` added to domain XML automatically)

Primary use case: persistent build cache shared across ephemeral runners without network round-trips.

## [1.0.0] - 2026-03-31

First stable release.

### Features

- Ephemeral GitHub Actions runners via Docker, libvirt/KVM, and Tart backends
- Automatic scale set registration via GitHub's scaleset API
- One goroutine per runner with full lifecycle management (provisioning → idle → running → stopping)
- Orphan cleanup on startup to remove leftover containers/VMs from previous runs
- YAML configuration with per-runner labels, resource limits, and backend selection
- Token resolution with multiple sources (CLI flag, env var, systemd-creds, token file)
- Human-readable log format
- `--version` flag with build-time version injection

### Packaging

- Signed deb and rpm packages via GoReleaser
- Homebrew cask (`brew install --cask mds-bd/tools/outrunner`)
- Direct public GitHub release downloads for deb and rpm packages; installs do not subscribe to package repositories
- systemd service unit with security hardening
- Default config template with quick-setup instructions

### Documentation

- Tutorials for all five backend/platform combinations
- How-to guides for production deployment, custom images, and organization setup
- CLI, configuration, and provisioner reference
- Architecture, security model, and release pipeline docs
