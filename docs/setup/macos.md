# Install on macOS

This guide sets up outrunner with Docker. You'll need Docker running via Colima, Docker Desktop, or Podman. For VM-based backends (Tart), see the [backend guides](#next-steps) after completing setup.

## 1. Install outrunner

```bash
brew tap MDS-BD/tools
brew install --cask mds-bd/tools/outrunner
```

## 2. Create a GitHub PAT

For organization deployments, [GitHub App authentication](from-source.md#github-app-recommended) avoids a user-bound PAT. Follow that setup instead of steps 2–3, and use its `app` block when editing the configuration in step 4.

Go to [github.com/settings/tokens?type=beta](https://github.com/settings/tokens?type=beta) and create a fine-grained token:

- **Token name:** outrunner
- **Resource owner:** Your user or organization
- **Repository access:** Select the repository you want to use
- **Permissions:** Administration -> Read and write

## 3. Set up the token

```bash
mkdir -p $(brew --prefix)/etc/outrunner
echo -n "ghp_YOUR_TOKEN" > $(brew --prefix)/etc/outrunner/token
chmod 600 $(brew --prefix)/etc/outrunner/token
```

## 4. Edit the config

Create `$(brew --prefix)/etc/outrunner/config.yml` - set the `url` to your repository or organization and define your runners (start from [`packaging/config.yml`](https://github.com/MDS-BD/gha-outrunner/blob/main/packaging/config.yml)):

```yaml
url: https://github.com/your-org/your-repo
token_file: /opt/homebrew/etc/outrunner/token

runners:
  linux:
    labels: [self-hosted, linux]
    docker:
      image: ghcr.io/actions/actions-runner:latest
```

See the [configuration reference](../reference/configuration.md) for all options.

## 5. Run outrunner as a service

Homebrew casks can't register `brew services`, so outrunner installs itself as a launchd user agent. It starts at login, restarts if it exits, and logs to `~/Library/Logs/outrunner.log`. A user agent (rather than a system daemon) is required because Colima, Docker Desktop, and Tart all run in your user session.

```bash
outrunner service install
tail -f ~/Library/Logs/outrunner.log
```

`install` points the agent at `$(brew --prefix)/etc/outrunner/config.yml`; pass `--config` for another path. It also removes the `sh.brew.outrunner` agent left behind by the former Homebrew formula. Re-run it at any time to rewrite the agent.

Manage it with:

```bash
outrunner service restart     # after brew upgrade or a config change
outrunner service status      # launchd state, PID, last exit code
outrunner service uninstall   # stop and remove the agent
```

Don't run a second `outrunner` by hand while the agent is up: both compete for the same scale set sessions.

To start on boot without anyone at the keyboard (headless Mac mini), enable automatic login for this user in System Settings -> Users & Groups, and make sure your Docker runtime also starts at login (`brew services start colima`, or Docker Desktop's "Start at login").

You should see outrunner connect and start listening for jobs.

## 6. Run a test workflow

In your GitHub repository, create `.github/workflows/test-outrunner.yml`:

```yaml
name: Test Outrunner

on:
  workflow_dispatch:

jobs:
  hello:
    runs-on: [self-hosted, linux]
    steps:
      - run: echo "Hello from an ephemeral container!"
      - run: uname -a
```

Push this file, then go to GitHub -> Actions -> "Test Outrunner" -> "Run workflow".

Check the log:

```bash
tail -f $(brew --prefix)/var/log/outrunner.log
```

## Next steps

outrunner is now running with Docker. For other backends:

- [macOS VMs via Tart](../tutorial/tart-macos.md)
- [Linux ARM64 VMs via Tart](../tutorial/tart-linux.md)
