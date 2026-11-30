#!/bin/bash
set -euo pipefail

# Regenerate the dependency-license inventory, complete release bundle, and
# provenance with the same Go toolchain that will build the release.
ENTRYPOINT=./cmd/outrunner
AUDIT_DIR=$(mktemp -d "${TMPDIR:-/tmp}/outrunner-license-audit.XXXXXX")
trap 'rm -rf "$AUDIT_DIR"' EXIT
mkdir -p "$AUDIT_DIR/bin"

go version | tee "$AUDIT_DIR/compiler-version.txt"
go env GOVERSION GOROOT GOTOOLCHAIN GOOS GOARCH | tee "$AUDIT_DIR/compiler-environment.txt"
GOROOT=$(go env GOROOT)
GO_LICENSE="$GOROOT/LICENSE"
if [ ! -f "$GO_LICENSE" ] && [ "${GOROOT##*/}" = libexec ]; then
  GO_LICENSE="${GOROOT%/libexec}/LICENSE"
fi
if [ ! -f "$GO_LICENSE" ]; then
  printf 'Missing license for the selected Go distribution at %s\n' "$GOROOT" >&2
  exit 1
fi

GOBIN="$AUDIT_DIR/bin" go install github.com/google/go-licenses@v1.6.0
for target in darwin/arm64 linux/amd64 linux/arm64; do
  os=${target%/*}
  arch=${target#*/}
  target_name="$os-$arch"

  GOOS="$os" GOARCH="$arch" CGO_ENABLED=0 GOFLAGS=-mod=readonly \
    go list -mod=readonly -deps -json "$ENTRYPOINT" > "$AUDIT_DIR/$target_name-packages.json"
  jq -r 'select(.Module != null and (.Module.Main != true)) | [.Module.Path, .Module.Version] | @tsv' \
    "$AUDIT_DIR/$target_name-packages.json" | sort -u > "$AUDIT_DIR/$target_name-modules.tsv"
  jq -r 'select(.Module == null and (.ImportPath | startswith("vendor/"))) | .ImportPath' \
    "$AUDIT_DIR/$target_name-packages.json" | sort -u > "$AUDIT_DIR/$target_name-vendor-imports.txt"

  GOOS="$os" GOARCH="$arch" CGO_ENABLED=0 GOFLAGS=-mod=readonly \
    "$AUDIT_DIR/bin/go-licenses" report "$ENTRYPOINT" > "$AUDIT_DIR/$target_name-report.csv"
  GOOS="$os" GOARCH="$arch" CGO_ENABLED=0 GOFLAGS=-mod=readonly \
    "$AUDIT_DIR/bin/go-licenses" save "$ENTRYPOINT" --save_path="$AUDIT_DIR/$target_name-licenses"
done

# Any target-specific dependency/license difference needs manual review rather
# than silently using an incomplete target's notice set.
for target in linux/amd64 linux/arm64; do
  target_name=${target//\//-}
  cmp "$AUDIT_DIR/darwin-arm64-modules.tsv" "$AUDIT_DIR/$target_name-modules.tsv"
  cmp "$AUDIT_DIR/darwin-arm64-report.csv" "$AUDIT_DIR/$target_name-report.csv"
  diff -ru "$AUDIT_DIR/darwin-arm64-licenses" "$AUDIT_DIR/$target_name-licenses"
done

cp "$AUDIT_DIR/darwin-arm64-report.csv" release-license-inventory.csv
rm -rf LICENSES
mkdir -p LICENSES/third-party LICENSES/go/vendor
cp -R "$AUDIT_DIR/darwin-arm64-licenses/." LICENSES/third-party/
chmod -R u+w LICENSES/third-party
# Retain the owner's full project license in each public release archive.
rm -rf LICENSES/third-party/github.com/MDS-BD/gha-outrunner
cp "$GO_LICENSE" LICENSES/go/LICENSE
mkdir -p LICENSES/third-party/github.com/digitalocean/go-libvirt/internal/go-xdr
LIBVIRT_DIR=$(go list -m -f '{{.Dir}}' github.com/digitalocean/go-libvirt)
DOCKER_DIR=$(go list -m -f '{{.Dir}}' github.com/docker/docker)
cp "$LIBVIRT_DIR/internal/go-xdr/LICENSE" LICENSES/third-party/github.com/digitalocean/go-libvirt/internal/go-xdr/LICENSE
cp "$DOCKER_DIR/NOTICE" LICENSES/third-party/github.com/docker/docker/NOTICE

# Determine exact Go toolchain modules whose code is compiled for any supported
# target, then bundle that toolchain's complete license and PATENTS files.
cat "$AUDIT_DIR"/*-vendor-imports.txt | sort -u > "$AUDIT_DIR/runtime-vendor-imports.txt"
awk '$1 == "#" && NF >= 3 { print $2 "\t" $3 }' "$GOROOT/src/vendor/modules.txt" \
  | sort -u > "$AUDIT_DIR/runtime-vendor-modules.tsv"
: > "$AUDIT_DIR/used-runtime-vendor-modules.tsv"
while IFS= read -r imported; do
  import_path=${imported#vendor/}
  awk -F '\t' -v import_path="$import_path" '
    index(import_path, $1) == 1 && (length(import_path) == length($1) || substr(import_path, length($1) + 1, 1) == "/") && length($1) > longest {
      module = $1
      version = $2
      longest = length($1)
    }
    END { if (module != "") print module "\t" version }
  ' "$AUDIT_DIR/runtime-vendor-modules.tsv" >> "$AUDIT_DIR/used-runtime-vendor-modules.tsv"
done < "$AUDIT_DIR/runtime-vendor-imports.txt"
sort -u "$AUDIT_DIR/used-runtime-vendor-modules.tsv" -o "$AUDIT_DIR/used-runtime-vendor-modules.tsv"

while IFS=$'\t' read -r module version; do
  [ -n "$module" ] || continue
  source_dir="$GOROOT/src/vendor/$module"
  destination="LICENSES/go/vendor/$module"
  mkdir -p "$destination"
  if [ -f "$source_dir/LICENSE" ]; then
    cp "$source_dir/LICENSE" "$destination/LICENSE"
  else
    printf 'Missing Go runtime license for %s@%s in %s\n' "$module" "$version" "$source_dir" >&2
    exit 1
  fi
  if [ -f "$source_dir/PATENTS" ]; then
    cp "$source_dir/PATENTS" "$destination/PATENTS"
  fi
  if [ -f "$source_dir/NOTICE" ]; then
    cp "$source_dir/NOTICE" "$destination/NOTICE"
  fi
done < "$AUDIT_DIR/used-runtime-vendor-modules.tsv"

{
  printf 'outrunner release: third-party licenses and notices\n'
  printf 'Dependency license source URLs and SPDX identifiers are recorded in release-license-inventory.csv.\n'
  printf 'Complete applicable dependency texts and notices are in LICENSES/third-party/.\n\n'
  awk -F, '$1 != "github.com/MDS-BD/gha-outrunner" { printf "- %s — SPDX: %s — license source: %s\n", $1, $3, $2 }' release-license-inventory.csv
  printf '\nGo toolchain: %s; the complete Go license is LICENSES/go/LICENSE.\n' "$(go version)"
  printf 'Go runtime-vendor module versions and source files:\n'
  while IFS=$'\t' read -r module version; do
    [ -n "$module" ] || continue
    printf -- '- %s@%s — %s/src/vendor/%s/LICENSE' "$module" "$version" "$GOROOT" "$module"
    if [ -f "$GOROOT/src/vendor/$module/PATENTS" ]; then
      printf '; %s/src/vendor/%s/PATENTS' "$GOROOT" "$module"
    fi
    printf '\n'
  done < "$AUDIT_DIR/used-runtime-vendor-modules.tsv"
} > THIRD-PARTY-NOTICES

SOURCE_COMMIT=$(git rev-parse HEAD)
SOURCE_VERSION=$(git describe --tags --exact-match 2>/dev/null || printf 'commit-%s' "${SOURCE_COMMIT:0:12}")
{
  printf 'outrunner release provenance\n'
  printf 'Source version: %s\n' "$SOURCE_VERSION"
  printf 'Source commit: %s\n' "$SOURCE_COMMIT"
  printf 'Go compiler: %s\n' "$(go version)"
  printf 'Go GOROOT provenance: %s\n' "$GOROOT"
  printf 'Go environment (GOVERSION, GOROOT, GOTOOLCHAIN, GOOS, GOARCH):\n'
  go env GOVERSION GOROOT GOTOOLCHAIN GOOS GOARCH
  printf 'Audited release package: %s\n' "$ENTRYPOINT"
  printf 'Supported release targets: darwin/arm64, linux/amd64, linux/arm64 (CGO_ENABLED=0).\n'
  printf 'Per-target dependency module/version inventories:\n'
  for target in darwin/arm64 linux/amd64 linux/arm64; do
    target_name=${target//\//-}
    printf '\n[%s]\n' "$target"
    cat "$AUDIT_DIR/$target_name-modules.tsv"
    printf '[Go runtime-vendor packages]\n'
    cat "$AUDIT_DIR/$target_name-vendor-imports.txt"
  done
  printf '\nGo runtime-vendor module versions and license sources:\n'
  while IFS=$'\t' read -r module version; do
    [ -n "$module" ] || continue
    printf '%s@%s — %s/src/vendor/%s/LICENSE' "$module" "$version" "$GOROOT" "$module"
    if [ -f "$GOROOT/src/vendor/$module/PATENTS" ]; then
      printf '; %s/src/vendor/%s/PATENTS' "$GOROOT" "$module"
    fi
    printf '\n'
  done < "$AUDIT_DIR/used-runtime-vendor-modules.tsv"
  printf '\nDependency license/notice source URLs: release-license-inventory.csv.\n'
  printf 'Complete license texts: LICENSES/ (third-party dependencies and Go toolchain/runtime).\n'
  printf 'This record describes the compiler and dependencies selected for this release build.\n'
} > PROVENANCE.txt

printf 'Complete additional source notices are included: go-libvirt internal/go-xdr/LICENSE (ISC), Docker NOTICE v28.5.2.\n' >> THIRD-PARTY-NOTICES

printf 'Generated release-license-inventory.csv, THIRD-PARTY-NOTICES, LICENSES/, and PROVENANCE.txt\n'
