#!/usr/bin/env bash
# Builds agentbus for every platform the npm package ships, packs the package into npm-dist/, and
# archives the same binaries, with checksums.txt and the install scripts, into release-dist/ for the
# GitHub Release, at a release's version: scripts/build-release.sh vX.Y.Z
set -euo pipefail

version=${1:?usage: build-release.sh vX.Y.Z}
[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "build-release.sh: $version is not vX.Y.Z" >&2; exit 2; }
cd "$(dirname "$0")/.."
rm -rf npm-dist release-dist
mkdir npm-dist release-dist
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
targets=(linux/amd64 linux/arm64 windows/amd64 windows/arm64)

# One package holds the binary for every platform. Not a package per platform as optional
# dependencies: npm serves a new tarball minutes after its publish, and an install in that gap, or
# npm 9's in-place upgrade, skips the optional one and leaves no binary.
pkg="$stage/agentbus"
cp -r npm/agentbus "$pkg"
cp LICENSE "$pkg/"
# Each directory is named for Node's process.platform-process.arch, which bin/agentbus.js reads.
for target in "${targets[@]}"; do
  goos=${target%/*}
  goarch=${target#*/}
  node_os=${goos/windows/win32}
  exe=agentbus
  [ "$goos" = windows ] && exe=agentbus.exe
  # -buildvcs=false: Go stamps the commit's tag, if any, into the binary, and a re-run finds the tag
  # its first run pushed, so it would build different bytes from the Release it is checking against.
  CGO_ENABLED=0 GOOS=$goos GOARCH=$goarch go build -trimpath -buildvcs=false \
    -ldflags="-s -X main.version=$version" -o "$pkg/$node_os-${goarch/amd64/x64}/$exe" ./cmd/agentbus
done
(cd "$pkg" && npm pkg set "version=${version#v}")
npm pack --silent --pack-destination npm-dist "$pkg" >/dev/null

# The Release's archives hold the binaries just packed, not a second build. Their timestamps and
# owners are fixed so a re-run rebuilds the same bytes as the assets an earlier attempt uploaded.
for target in "${targets[@]}"; do
  goos=${target%/*}
  goarch=${target#*/}
  dir="$pkg/${goos/windows/win32}-${goarch/amd64/x64}"
  name="agentbus_${version#v}_${goos}_${goarch}"
  cp LICENSE "$dir/"
  if [ "$goos" = windows ]; then
    # Python, not zip: zip isn't on every machine that builds a release.
    python3 - "release-dist/$name.zip" "$dir" <<'PY'
import os, sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w", zipfile.ZIP_DEFLATED) as z:
    for f in sorted(os.listdir(sys.argv[2])):
        info = zipfile.ZipInfo(f, (1980, 1, 1, 0, 0, 0))
        info.external_attr = 0o755 << 16
        info.compress_type = zipfile.ZIP_DEFLATED
        with open(os.path.join(sys.argv[2], f), "rb") as src:
            z.writestr(info, src.read())
PY
  else
    tar -C "$dir" --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --mode=go-w -cf - LICENSE agentbus | gzip -n >"release-dist/$name.tar.gz"
  fi
done
(cd release-dist && sha256sum agentbus_* >checksums.txt)
# On every Release, so releases/latest/download/install.sh is always the latest release's script.
cp scripts/install.sh scripts/install.ps1 release-dist/

# The binary on the Release must be the one in the npm package for the same version.
check="$stage/check"
mkdir -p "$check/npm"
tar -xzf npm-dist/*.tgz -C "$check/npm"
for target in "${targets[@]}"; do
  goos=${target%/*}
  goarch=${target#*/}
  exe=agentbus
  [ "$goos" = windows ] && exe=agentbus.exe
  name="agentbus_${version#v}_${goos}_${goarch}"
  mkdir "$check/$name"
  if [ "$goos" = windows ]; then
    python3 -m zipfile -e "release-dist/$name.zip" "$check/$name"
  else
    tar -xzf "release-dist/$name.tar.gz" -C "$check/$name"
  fi
  cmp "$check/$name/$exe" "$check/npm/package/${goos/windows/win32}-${goarch/amd64/x64}/$exe"
done
(cd release-dist && sha256sum --quiet -c checksums.txt)
ls npm-dist release-dist
