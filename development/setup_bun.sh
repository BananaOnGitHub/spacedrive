#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Install the Bun release that upstream CI pins, outside the repository and
# without editing shell configuration. Prints the directory to add to PATH.
#
#   export PATH="$(development/setup_bun.sh):$PATH"
set -euo pipefail

version=1.3.4
# SHA-256 of bun-linux-x64.zip, from the release's SHASUMS256.txt.
sha256=33c6996049e8d37e8b815959b14b05e5b6f496121352bf11bae7d047193c28bf

repo=$(cd "$(dirname "$0")/.." && pwd)
if ! grep -q "\"packageManager\": \"bun@$version\"" "$repo/package.json"; then
	echo "package.json no longer pins bun@$version; update this script" >&2
	exit 1
fi
if [ "$(uname -s)-$(uname -m)" != "Linux-x86_64" ]; then
	echo "this script only covers Linux x86-64" >&2
	exit 1
fi

dir=${SD_BUN_DIR:-${XDG_DATA_HOME:-$HOME/.local/share}/spacedrive-bun/$version}
if [ ! -x "$dir/bun" ]; then
	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	curl -fsSL -o "$tmp/bun.zip" \
		"https://github.com/oven-sh/bun/releases/download/bun-v$version/bun-linux-x64.zip"
	echo "$sha256  $tmp/bun.zip" | sha256sum -c - >&2
	unzip -q "$tmp/bun.zip" -d "$tmp"
	mkdir -p "$dir"
	install -m 755 "$tmp/bun-linux-x64/bun" "$dir/bun"
fi
[ "$("$dir/bun" --version)" = "$version" ]
echo "$dir"
