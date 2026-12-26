#!/bin/sh
# Installs or upgrades the agentbus CLI from its GitHub Release, on Linux and WSL, as your own user:
#
#   curl -fsSL https://github.com/awojtas/agentbus/releases/latest/download/install.sh | sh
#
# AGENTBUS_VERSION picks a release (default: the latest), AGENTBUS_INSTALL_DIR the folder (default:
# ~/.local/bin). AGENTBUS_RELEASES_URL replaces https://github.com/awojtas/agentbus/releases, for a
# mirror or a test.
#
# The script runs from a pipe, so every command that could read stdin reads /dev/null instead.
set -eu

fail() {
	echo "agentbus install: $*" >&2
	exit 1
}

releases=${AGENTBUS_RELEASES_URL:-https://github.com/awojtas/agentbus/releases}
dir=${AGENTBUS_INSTALL_DIR:-$HOME/.local/bin}
version=${AGENTBUS_VERSION:-}
case $version in
"") base=$releases/latest/download ;;
v*) base=$releases/download/$version ;;
*) base=$releases/download/v$version ;;
esac

[ "$(uname -s)" = Linux ] || fail "this script is for Linux and WSL; on Windows run install.ps1, elsewhere use npm"
case $(uname -m) in
x86_64 | amd64) arch=amd64 ;;
aarch64 | arm64) arch=arm64 ;;
*) fail "no release for $(uname -m): the release ships amd64 and arm64" ;;
esac

if command -v curl >/dev/null 2>&1; then
	fetch() { curl -fsSL --retry 3 -o "$2" "$1" </dev/null; }
elif command -v wget >/dev/null 2>&1; then
	fetch() { wget -q -O "$2" "$1" </dev/null; }
else
	fail "needs curl or wget"
fi
if command -v sha256sum >/dev/null 2>&1; then
	sha256() { sha256sum "$1" </dev/null | cut -d' ' -f1; }
elif command -v shasum >/dev/null 2>&1; then
	sha256() { shasum -a 256 "$1" </dev/null | cut -d' ' -f1; }
else
	fail "needs sha256sum or shasum to check the download"
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

fetch "$base/checksums.txt" "$tmp/checksums.txt" || fail "couldn't download $base/checksums.txt"
# checksums.txt names each archive, version included, so the latest release's archive is found in it
# without asking GitHub's API, which limits callers without a token.
line=$(grep "  agentbus_[0-9.]*_linux_${arch}\.tar\.gz\$" "$tmp/checksums.txt" || true)
[ -n "$line" ] && [ "$(echo "$line" | wc -l)" -eq 1 ] || fail "$base/checksums.txt lists no single linux_$arch archive"
want=${line%% *}
archive=${line##* }
fetch "$base/$archive" "$tmp/$archive" || fail "couldn't download $base/$archive"
got=$(sha256 "$tmp/$archive")
[ "$got" = "$want" ] || fail "$archive's SHA-256 is $got, but checksums.txt says $want: refusing to install it"

mkdir "$tmp/x"
tar -xzf "$tmp/$archive" -C "$tmp/x" agentbus </dev/null || fail "couldn't extract $archive"
mkdir -p "$dir" || fail "couldn't create $dir"
bin=$dir/agentbus
old=
[ -x "$bin" ] && old=$("$bin" version </dev/null 2>/dev/null || echo "an unknown version")
# Copied beside the target, then renamed over it: a rename is atomic, and a running daemon keeps the
# file it started from.
cp "$tmp/x/agentbus" "$dir/.agentbus.new" && chmod 755 "$dir/.agentbus.new" &&
	mv -f "$dir/.agentbus.new" "$bin" || {
	rm -f "$dir/.agentbus.new"
	fail "couldn't write $bin"
}

new=$("$bin" version </dev/null) || fail "$bin doesn't run"
if [ -n "$old" ]; then
	echo "Installed $bin: $new, replacing $old."
	echo "A broker or daemon this machine runs restarts onto it within a minute; across machines,"
	echo "the broker goes first (https://github.com/awojtas/agentbus/blob/main/docs/upgrading.md)."
else
	echo "Installed $bin: $new. Next, run 'agentbus setup'."
fi
case ":$PATH:" in
*":$dir:"*) ;;
*)
	# bash reads only the first of these that exists.
	profile=.profile
	for f in .bash_login .bash_profile; do
		[ -e "${HOME:-}/$f" ] && profile=$f
	done
	echo "$dir isn't on your PATH. Add it, then open a new shell:"
	echo "  echo 'export PATH=\"$dir:\$PATH\"' >>~/$profile"
	;;
esac
