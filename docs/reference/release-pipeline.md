# Release Pipeline

This project is a public fork published as `MDS-BD/gha-outrunner`. It retains the `outrunner` binary and Linux system packages. GoReleaser publishes anonymous public GitHub release downloads and updates the `MDS-BD/tools` Homebrew cask in `MDS-BD/homebrew-tools`.

## Release workflow

Pushing a semantic-version tag (`v*`) runs `.github/workflows/release.yml`:

1. Checks out the exact source revision, installs the Go version from `go.mod`, verifies dependencies, and records the actual compiler.
2. Generates per-target dependency/license inventories, complete dependency and Go runtime/vendor license bundles, third-party notices, and version-specific provenance.
3. Builds `outrunner` for macOS arm64, Linux amd64, and Linux arm64. Linux also receives deb and rpm packages; no Debian repository is added or subscribed by package installation.
4. Signs the macOS binary with the configured Developer ID Application certificate and submits it for Apple notarization; publishes release assets and checksums.
5. Mints a separate, short-lived GitHub App token scoped to `MDS-BD/homebrew-tools` and asks GoReleaser to update `Casks/outrunner.rb` on the tap's main branch. End users download release files anonymously; publisher credentials are never required by the cask.

The release preparation script requires `go-licenses` version `v1.6.0` to be available from the Go module proxy. It compares all three target dependency closures and fails rather than emitting mismatched or missing license evidence. Review every generated scanner report and notice, including assembly warnings, before releasing; automation is not a legal determination.

## Required publisher configuration

Configure the following repository secrets before the first release:

| Secret | Purpose |
| --- | --- |
| `HOMEBREW_RELEASER_APP_ID` | Existing Homebrew releaser GitHub App client ID; the App must have access to `MDS-BD/homebrew-tools`. |
| `HOMEBREW_RELEASER_APP_PRIVATE_KEY` | Existing Homebrew releaser App private key; the generated installation token is scoped to `contents: write` on the tap repository only. |
| `MACOS_SIGN_P12` | Base64-encoded authorized Developer ID Application `.p12` certificate. |
| `MACOS_SIGN_PASSWORD` | Password for that signing certificate. |
| `MACOS_NOTARY_ISSUER_ID` | App Store Connect issuer UUID for the authorized signing account. |
| `MACOS_NOTARY_KEY_ID` | App Store Connect API key ID. |
| `MACOS_NOTARY_KEY` | Base64-encoded App Store Connect `.p8` API key. |
| `GPG_SIGNING_KEY` | Existing package/checksum signing subkey export. |
| `GPG_FINGERPRINT` | Fingerprint matching that checksum-signing subkey. |

`GITHUB_TOKEN` is supplied by GitHub Actions with source-repository `contents: write`. The macOS certificate and notarization credentials must belong to an owner-authorized Developer ID / App Store Connect account; the repository does not assert an identity. Configure these secrets before tagging so macOS artifacts cannot bypass signing/notarization.

## Release audit and local preparation

Run from the repository root with the Go version selected using `go-version-file: go.mod`, plus `jq`, `tar`, and network access for the pinned scanner/dependencies:

```sh
go version
go env GOVERSION GOROOT GOTOOLCHAIN GOOS GOARCH
go mod verify
make audit-release-licenses
goreleaser check
goreleaser release --snapshot --clean --skip=publish,notarize,sign,nfpm
```

This credential-free snapshot validates binaries, archives, checksums, and cask generation. Signed deb/rpm packaging and macOS signing/notarization require publisher credentials and separate verification before release.

Review `release-license-inventory.csv`, `THIRD-PARTY-NOTICES`, `LICENSES/`, and `PROVENANCE.txt`. Inspect target archives, packages, checksums, `go version -m` build details and full license contents before creating a tag. The generated dependency inventory records the module version and license source URL; each target is audited separately; actual Go vendor runtime modules and notice files are pinned to the compiler's `GOROOT` and retained in the license bundle. Refresh all evidence after dependency, source, entrypoint, target or compiler changes.

For anonymous end-user installation on macOS:

```sh
brew tap MDS-BD/tools
brew install --cask mds-bd/tools/outrunner
outrunner --help
codesign -dv --verbose=2 "$(command -v outrunner)" 2>&1
spctl --assess --type execute -vv "$(command -v outrunner)"
```

An artifact snapshot is not a release, notarization result, anonymous-download verification, or successful tap write. Record these publisher-side results independently. Never remove Gatekeeper quarantine as a substitute for valid signature and notarization.

For canonical legal-audit, archive-inspection, anonymous download, and consumer verification requirements, use the [MDS-BD tap publication playbook](https://github.com/MDS-BD/homebrew-tools/blob/main/PUBLISHING.md).
