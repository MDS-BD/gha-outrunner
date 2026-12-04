# CLI Reference

## Install

```bash
# macOS
brew tap MDS-BD/tools
brew install --cask mds-bd/tools/outrunner

# Ubuntu / Debian
VERSION=1.2.0 # replace with the latest release version
curl -fLO "https://github.com/MDS-BD/gha-outrunner/releases/download/v${VERSION}/outrunner_${VERSION}_linux_amd64.deb"
sudo dpkg -i "outrunner_${VERSION}_linux_amd64.deb"

# Fedora / RHEL
curl -fLO "https://github.com/MDS-BD/gha-outrunner/releases/download/v${VERSION}/outrunner_${VERSION}_linux_amd64.rpm"
sudo dnf install "./outrunner_${VERSION}_linux_amd64.rpm"

# From source
go install github.com/MDS-BD/gha-outrunner/cmd/outrunner@latest
```

The deb package installs the binary, systemd service, and default configuration; it does not subscribe the machine to an apt repository.

## Usage

```
outrunner [flags]
```

outrunner registers a GitHub Actions [scale set](https://github.com/actions/scaleset) on a repository or organization, then listens for jobs and provisions ephemeral runner environments for each one.

## Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--config` | string | `/etc/outrunner/config.yml` | Config file path. |
| `--url` | string | | Default repository or org URL. Overrides global `url` in config. Per-runner `url` overrides take precedence. |
| `--token` | string | | GitHub PAT. Overrides env var and global config. Per-runner `token_file` overrides take precedence. |
| `--max-runners` | int | `2` | Default max concurrent runners per scale set. |
| `-h`, `--help` | | | Show help. |
| `-v`, `--version` | | | Print version. |

## Service (macOS)

```
outrunner service install [--config path] [--binary path]
outrunner service restart | status | uninstall
```

Manages a launchd user agent (`~/Library/LaunchAgents/com.mds-bd.outrunner.plist`) that starts at login, restarts on exit, and logs to `~/Library/Logs/outrunner.log`.

| Flag | Default | Description |
|------|---------|-------------|
| `--config` | `<prefix>/etc/outrunner/config.yml`, derived from the binary | Config file the agent runs with. Must exist. |
| `--binary` | `outrunner` on `PATH` | Binary the agent runs. Defaults to the stable Homebrew symlink rather than the versioned Caskroom path, so upgrades keep working. |

`install` replaces an already loaded agent and removes the legacy `sh.brew.outrunner` agent. On Linux, use the systemd unit shipped with the deb/rpm packages.

## Token Resolution

The GitHub token is resolved in this order (per runner):

1. Per-runner `token_file` (if set on the runner in config)
2. `--token` CLI flag
3. `GITHUB_TOKEN` environment variable
4. `$CREDENTIALS_DIRECTORY/github-token` (systemd-creds)
5. Global `token_file` in config file

## URL Resolution

The GitHub URL is resolved in this order (per runner):

1. Per-runner `url` (if set on the runner in config)
2. `--url` CLI flag
3. Global `url` in config file

For production deployments, use systemd-creds (encrypted at rest) or an environment file. See the [setup guides](../setup/).

## Examples

As a service (config has url and token_file):

```bash
outrunner
```

With CLI overrides (for testing):

```bash
outrunner \
  --url https://github.com/myorg/myrepo \
  --token ghp_xxx \
  --config outrunner.yml
```

## Behavior

- On startup, outrunner creates one scale set per runner defined in the config file. Each scale set is named after the runner's key in the `runners` map. If a scale set with that name already exists, it reuses it (updating labels if they changed).
- Scale sets are kept across restarts. They are not deleted on shutdown.
- On shutdown (Ctrl+C / SIGINT), outrunner stops all running environments and deregisters their runners from GitHub.
- If outrunner is force-killed (SIGKILL), running environments may be left behind. On next startup, each provisioner cleans up orphaned environments whose names start with the runner's key.

## GitHub PAT Requirements

Create a **fine-grained** Personal Access Token at [github.com/settings/tokens](https://github.com/settings/tokens?type=beta):

- **Resource owner:** The organization or user that owns the repository.
- **Repository access:** Select the target repository (or all repositories for org-wide use).
- **Permissions:** Administration -> Read and write.

Classic tokens also work but fine-grained tokens are recommended for least-privilege.

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Clean shutdown (Ctrl+C) |
| 1 | Error (invalid config, authentication failure, listener error) |
