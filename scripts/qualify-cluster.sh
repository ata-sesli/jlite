#!/bin/sh
# Failure scenarios on the three-node Podman cluster of scripts/cluster.sh,
# for distributed qualification rather than routine checks. Each scenario
# starts from a fresh cluster, where node a owns project:alpha with standbys
# b and c, both nominated, and checks what clients and the successor see:
#
#   crash      a is killed; a standby takes over with every acknowledged
#              write, and a rejoins as a standby after it restarts.
#   partition  a's broker loses its routes; a acknowledges nothing, a
#              standby takes over, and after the partition heals a's
#              unconfirmed write appears nowhere.
#   netem      every broker link gets delay, jitter and loss; writes still
#              succeed and the owner is not replaced.
#   stall      a's disk writes are throttled until its commits hang while it
#              stays on the broker; a standby takes over.
#
# Usage: sh scripts/qualify-cluster.sh [crash|partition|netem|stall ...]
# Without arguments it runs all four. Needs jq, and the binaries from
# `sh scripts/cluster.sh build`. The netem scenario builds a small image
# with tc once. A failed scenario leaves the cluster up for inspection.
#
# The cluster reports no events to this script, so it waits by polling
# `jlite ctl` once a second, with a deadline.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cluster="sh $root/scripts/cluster.sh"
netem_image=localhost/jlite-netem
# NETEM is the impairment added to every broker interface.
netem=${NETEM:-delay 40ms 10ms loss 2%}
# STALL_DEVICE is the disk holding the Podman volumes; by default the disk
# of the partition that holds them.
stall_device=${STALL_DEVICE:-}
deadline=${QUALIFY_DEADLINE:-90}

step() {
  printf '  %s\n' "$*"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# ctl runs jlite ctl on a node and prints its JSON response; it fails when
# the response holds an error.
ctl() {
  node=$1
  shift
  podman exec "jlite-$node" /cluster/bin/jlite ctl "$@"
}

# eventually runs a command once a second until it succeeds or the deadline
# passes.
eventually() {
  what=$1
  shift
  i=0
  until "$@" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -lt "$deadline" ] || fail "$what: no success in ${deadline}s"
    sleep 1
  done
}

revision() {
  ctl "$1" placement | jq -r '.placement.revision'
}

owner() {
  ctl "$1" placement 2>/dev/null | jq -r '.placement.owner // empty'
}

# replaced succeeds once node $1 sees an owner other than $2 that is not
# revoked.
replaced() {
  ctl "$1" placement 2>/dev/null |
    jq -e --arg old "$2" '.placement.owner != $old and (.placement.revoked // 0) == 0' >/dev/null
}

# put writes key=value on a node and prints the commit token.
put() {
  out=$(ctl "$1" put "req-$2" "$2" "$3") || return 1
  echo "$out" | jq -r '.write.CommitToken'
}

# first_put is put on a successor, retried while it finishes opening the
# namespace as owner.
first_put() {
  i=0
  until out=$(put "$@" 2>&1); do
    i=$((i + 1))
    [ "$i" -lt "$deadline" ] || fail "first write on $1: $out"
    sleep 1
  done
  echo "$out"
}

# expect checks that node $1 reads key $2 as $3, or as missing when $3 is
# empty.
expect() {
  out=$(ctl "$1" get "$2") || fail "$1 cannot read $2: $out"
  got=$(echo "$out" | jq -r 'if .read.Found then .read.Value | @base64d else "" end')
  [ "$got" = "$3" ] || fail "$1 reads $2 as '$got', want '$3'"
}

applied() {
  ctl "$1" wait-applied "$2"
}

nominate() {
  ctl a nominate-standby "$1" "$(revision a)" >/dev/null
}

# fresh replaces any cluster with a new one whose owner a has written one
# key, applied on both standbys, which are both nominated.
fresh() {
  $cluster reset >/dev/null
  $cluster up >/dev/null
  eventually "first write" put a k0 v0
  token=$(put a k1 v1)
  for n in b c; do
    eventually "standby $n applies" applied "$n" "$token"
  done
  eventually "nominate b" nominate b
  eventually "nominate c" nominate c
}

# successor waits until b sees a new owner and prints it.
successor() {
  eventually "failover" replaced b "$1"
  owner b
}

# rejoin brings the retired owner a back as a standby of $1 and checks that
# it applies the token $2.
rejoin() {
  eventually "add a as standby" sh -c "podman exec jlite-$1 /cluster/bin/jlite ctl add-standby a \
    \$(podman exec jlite-$1 /cluster/bin/jlite ctl placement | jq -r .placement.revision)"
  eventually "a applies the successor's history" applied a "$2"
}

crash() {
  fresh
  step "kill a"
  $cluster kill a >/dev/null
  next=$(successor a)
  step "$next took over"
  expect "$next" k1 v1
  token=$(first_put "$next" k2 v2)
  step "restart a and rejoin it as a standby"
  $cluster start a >/dev/null
  rejoin "$next" "$token"
  expect a k2 v2
}

partition() {
  fresh
  step "isolate a's broker from the other two"
  $cluster isolate a
  if timeout 60 podman exec jlite-a /cluster/bin/jlite ctl put req-stale stale s >/dev/null 2>&1; then
    fail "isolated owner acknowledged a write"
  fi
  next=$(successor a)
  step "$next took over; a acknowledged nothing"
  token=$(first_put "$next" k2 v2)
  expect "$next" stale ""
  step "heal and rejoin a as a standby"
  $cluster heal a
  rejoin "$next" "$token"
  expect a stale ""
  expect a k2 v2
}

netem_build() {
  podman image exists "$netem_image" && return
  printf 'FROM docker.io/library/debian:bookworm-slim\nRUN apt-get update -qq && apt-get install -y -qq --no-install-recommends iproute2 >/dev/null && rm -rf /var/lib/apt/lists/*\n' |
    podman build -q -t "$netem_image" -f - >/dev/null
}

# shape runs `tc qdisc $1 dev DEV root $2` for every interface of every
# broker, from a helper container in each broker's network namespace.
shape() {
  for n in a b c; do
    podman run --rm --network "container:jlite-nats-$n" --cap-add NET_ADMIN "$netem_image" sh -c "
      for dev in \$(ip -o link | cut -d: -f2 | cut -d@ -f1 | grep -v lo); do tc qdisc $1 dev \$dev root $2; done"
  done
}

netem() {
  netem_build
  fresh
  before=$(revision a)
  step "add '$netem' to every broker link"
  shape add "netem $netem"
  start=$(date +%s)
  for i in $(seq 50); do
    token=$(put a "n$i" "v$i") || fail "write n$i failed"
  done
  step "50 writes in $(($(date +%s) - start))s"
  for n in b c; do
    eventually "standby $n applies" applied "$n" "$token"
  done
  sleep 15
  [ "$(owner b)" = a ] && [ "$(revision a)" = "$before" ] || fail "owner replaced under delay and loss"
  shape del ""
}

stall() {
  device=$stall_device
  if [ -z "$device" ]; then
    part=$(df --output=source "$HOME/.local/share/containers/storage/volumes" | tail -1)
    device=/dev/$(lsblk -no pkname "$part")
  fi
  fresh
  step "throttle a's writes to $device"
  podman update --device-write-bps "$device:1kb" --device-write-iops "$device:1" jlite-a >/dev/null
  timeout 120 podman exec jlite-a /cluster/bin/jlite ctl put req-stuck stuck s >/dev/null 2>&1 &
  stuck=$!
  next=$(successor a)
  step "$next took over from the stalled owner"
  token=$(first_put "$next" k2 v2)
  podman update --device-write-bps "$device:10gb" --device-write-iops "$device:1000000" jlite-a >/dev/null
  if wait "$stuck"; then
    fail "stalled owner acknowledged a write after its replacement"
  fi
  expect "$next" stuck ""
  step "rejoin a as a standby"
  rejoin "$next" "$token"
  expect a k2 v2
}

command -v jq >/dev/null || fail "jq is required"
scenarios=${*:-crash partition netem stall}
for s in $scenarios; do
  case "$s" in
    crash | partition | netem | stall) ;;
    *) fail "unknown scenario $s: use crash, partition, netem or stall" ;;
  esac
done
for s in $scenarios; do
  echo "== $s"
  "$s"
  echo "PASS $s"
done
$cluster down
