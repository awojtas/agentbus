#!/usr/bin/env bash
# Builds agentbus for every platform the npm package ships and packs the package into npm-dist/,
# at a release's version: scripts/build-release.sh vX.Y.Z
set -euo pipefail

version=${1:?usage: build-release.sh vX.Y.Z}
[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "build-release.sh: $version is not vX.Y.Z" >&2; exit 2; }
cd "$(dirname "$0")/.."
rm -rf npm-dist
mkdir npm-dist
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

# One package holds the binary for every platform. Not a package per platform as optional
# dependencies: npm serves a new tarball minutes after its publish, and an install in that gap, or
# npm 9's in-place upgrade, skips the optional one and leaves no binary.
pkg="$stage/agentbus"
cp -r npm/agentbus "$pkg"
cp LICENSE "$pkg/"
# Each directory is named for Node's process.platform-process.arch, which bin/agentbus.js reads.
for target in linux/amd64 linux/arm64 windows/amd64 windows/arm64; do
  goos=${target%/*}
  goarch=${target#*/}
  node_os=${goos/windows/win32}
  exe=agentbus
  [ "$goos" = windows ] && exe=agentbus.exe
  CGO_ENABLED=0 GOOS=$goos GOARCH=$goarch go build -trimpath \
    -ldflags="-s -X main.version=$version" -o "$pkg/$node_os-${goarch/amd64/x64}/$exe" ./cmd/agentbus
done
(cd "$pkg" && npm pkg set "version=${version#v}")
npm pack --silent --pack-destination npm-dist "$pkg" >/dev/null
ls npm-dist
