#!/bin/sh
# Reflex installer.
#
#   curl -fsSL https://raw.githubusercontent.com/zccz14/reflex/main/scripts/install.sh | sh
#
#   REFLEX_VERSION=v0.1.0     pin a release tag (defaults to rolling)
#   REFLEX_INSTALL_DIR=~/bin  choose where the binary lands
#
# Installs a single binary with SHA-256 verification. No sudo, no background service.
set -eu

REPO="${REFLEX_REPO:-zccz14/reflex}"
VERSION="${REFLEX_VERSION:-rolling}"

say() { printf 'reflex: %s\n' "$*"; }
die() { printf 'reflex: %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

case "$(uname -s)/$(uname -m)" in
  Linux/x86_64 | Linux/amd64) artifact=reflex-linux-x86_64 ;;
  Linux/aarch64 | Linux/arm64) artifact=reflex-linux-arm64 ;;
  Darwin/arm64) artifact=reflex-macos-arm64 ;;
  *) die "no prebuilt binary for $(uname -s)/$(uname -m); install from source: cargo install --git https://github.com/$REPO" ;;
esac

asset="$artifact.tar.gz"
dir="${REFLEX_INSTALL_DIR:-}"
if [ -z "$dir" ]; then
  if [ -w /usr/local/bin ]; then dir=/usr/local/bin; else dir="$HOME/.local/bin"; fi
fi

have curl || die "curl is required"
have tar || die "tar is required"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

url="https://github.com/$REPO/releases/download/$VERSION/$asset"
say "downloading $url"
curl -fsSL "$url" -o "$tmp/$asset" || die "download failed"
curl -fsSL "$url.sha256" -o "$tmp/$asset.sha256" \
  || die "no checksum published for $asset — refusing to install"

( cd "$tmp" && { have sha256sum && sha256sum -c "$asset.sha256" || shasum -a 256 -c "$asset.sha256"; } >/dev/null ) \
  || die "checksum mismatch: download is corrupt or modified"

tar -xzf "$tmp/$asset" -C "$tmp" "$artifact/reflex" || die "cannot unpack $asset"
mkdir -p "$dir"
cp "$tmp/$artifact/reflex" "$dir/.reflex.new.$$"
chmod 0755 "$dir/.reflex.new.$$"
mv -f "$dir/.reflex.new.$$" "$dir/reflex"

say "installed $dir/reflex ($("$dir/reflex" --version 2>/dev/null || echo unknown))"
case ":$PATH:" in
  *":$dir:"*) ;;
  *) say "add $dir to PATH:  export PATH=\"$dir:\$PATH\"" ;;
esac
