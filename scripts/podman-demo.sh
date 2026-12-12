#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
image=localhost/jlite:local
name=jlite-local-demo

case "${1:-}" in
  build)
    exec podman build -f "$root/deploy/podman/Containerfile" -t "$image" "$root"
    ;;
  up)
    exec podman run -d --rm --name "$name" --network=none \
      --read-only --cap-drop=all --security-opt=no-new-privileges \
      --memory=256m --pids-limit=128 --tmpfs /run/jlite:rw,size=1m,mode=1777 \
      --volume "$name-data:/data" "$image" serve --node owner
    ;;
  status)
    exec podman exec "$name" jlite ctl status
    ;;
  ctl)
    shift
    exec podman exec "$name" jlite ctl "$@"
    ;;
  stop)
    exec podman stop --time 15 "$name"
    ;;
  *) echo "Usage: sh scripts/podman-demo.sh build|up|status|ctl command...|stop" >&2; exit 1 ;;
esac
