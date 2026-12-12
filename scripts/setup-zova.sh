#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
. "$root/scripts/zova.sh"
mkdir -p "$root/.local"
cd "$root/.local"
archive="zova-$revision.tar.gz"
if [ ! -f "$archive" ]; then
  curl -fL --retry 3 "https://codeload.github.com/ata-sesli/zova/tar.gz/$revision" -o "$archive.part"
  mv "$archive.part" "$archive"
fi
if command -v sha256sum >/dev/null 2>&1; then
  printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c -
else
  printf '%s  %s\n' "$checksum" "$archive" | shasum -a 256 -c -
fi
tar -xzf "$archive"
cd "zova-$revision"
zig build c-abi -Doptimize=ReleaseSafe --summary all
echo "Zova ready: $native"
