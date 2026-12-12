#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
. "$root/scripts/zova.sh"
export GOFLAGS="${GOFLAGS:-} -tags=zova_external"
if [ ! -f "$native/include/zova.h" ] || [ ! -f "$native/lib/libzova_c.a" ]; then
  echo "Missing Zova C ABI. Run: sh scripts/setup-zova.sh" >&2
  exit 1
fi

# Zig targets the build host by default. Match its deployment target at link time.
if [ "$(uname -s)" = Darwin ]; then
  CGO_LDFLAGS="-mmacosx-version-min=${MACOSX_DEPLOYMENT_TARGET:-$(sw_vers -productVersion)}${CGO_LDFLAGS:+ $CGO_LDFLAGS}"
fi
export CGO_ENABLED=1
export CGO_CFLAGS="\"-I$native/include\"${CGO_CFLAGS:+ $CGO_CFLAGS}"
export CGO_LDFLAGS="\"-L$native/lib\"${CGO_LDFLAGS:+ $CGO_LDFLAGS}"
cd "$root"
exec go "$@"
