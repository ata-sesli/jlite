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
#   transaction
#              a is killed inside a transaction with project:beta, which c
#              owns: after both could commit, with the transaction
#              undecided, and as an undecided coordinator nobody replaces.
#              Both namespaces take the same outcome and accept writes, and
#              a rejoins although its copy held the transaction.
#
# Usage: sh scripts/qualify-cluster.sh [crash|partition|netem|stall|transaction ...]
# Without arguments it runs all five. Needs jq, and the binaries from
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

# ctl runs jlite ctl on a node for the namespace $ns and prints its JSON
# response; it fails when the response holds an error.
ns=project:alpha
ctl() {
  node=$1
  shift
  podman exec "jlite-$node" /cluster/bin/jlite ctl --namespace "$ns" "$@"
}

# beta runs a command for project:beta.
beta() {
  ns=project:beta
  if "$@"; then status=0; else status=$?; fi
  ns=project:alpha
  return $status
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

add_a() {
  # An earlier attempt can store the change and still report an error.
  ctl "$1" placement | jq -e '.placement.replicas | index("a")' >/dev/null && return
  ctl "$1" add-standby a "$(revision "$1")"
}

# rejoin brings the retired owner a back as a standby of $1 and checks that
# it applies the token $2.
rejoin() {
  eventually "add a as standby" add_a "$1"
  eventually "a applies the successor's history" applied a "$2"
}

crash() {
  fresh
  step "kill a"
  $cluster kill a >/dev/null
  next=$(successor a)
  step "$next took over"
  expect "$next" k1 v1
  token=$(put "$next" k2 v2) || fail "first write on the successor $next failed"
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
  # The successor creates three streams in turn while the brokers miss a,
  # and each can need up to 9s to elect a leader. A request ID covers the
  # retries. A longer wait means a node hangs on an unanswered request.
  start=$(date +%s)
  eventually "first write on the successor $next" put "$next" k2 v2
  took=$(($(date +%s) - start))
  step "$next accepted its first write after ${took}s"
  [ "$took" -le 45 ] || fail "first write on the successor $next took ${took}s"
  token=$(put "$next" k3 v3) || fail "second write on the successor $next failed"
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
  token=$(put "$next" k2 v2) || fail "first write on the successor $next failed"
  podman update --device-write-bps "$device:10gb" --device-write-iops "$device:1000000" jlite-a >/dev/null
  if wait "$stuck"; then
    fail "stalled owner acknowledged a write after its replacement"
  fi
  expect "$next" stuck ""
  step "rejoin a as a standby"
  rejoin "$next" "$token"
  expect a k2 v2
}

withdraw() {
  ctl a withdraw-standby "$1" "$(revision a)"
}

# held succeeds once a transaction holds alpha on a.
held() {
  ctl a put "probe-$(date +%s%N)" probe p 2>&1 | grep -q "outstanding distributed transaction"
}

# decided succeeds once node $1 reads the decision $2 for transaction $tx,
# and completed once every participant resolved it.
decided() {
  ctl "$1" transaction "$tx" | jq -e --arg want "$2" '.transaction.decision == $want' >/dev/null
}

completed() {
  ctl "$1" transaction "$tx" | jq -e '.transaction.complete' >/dev/null
}

# interrupt starts a transaction on node $1 that writes key tx in both
# namespaces, and kills a after it voted and before the decision: c is
# paused, so beta's vote is missing until a is dead.
interrupt() {
  podman pause jlite-c >/dev/null
  tx=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
  value=$(printf %s "$tx" | base64 -w0)
  printf '{"id":"%s","writes":[
    {"namespace":"project:alpha","mutations":[{"operation":"put","key":"tx","value":"%s"}]},
    {"namespace":"project:beta","mutations":[{"operation":"put","key":"tx","value":"%s"}]}]}' "$tx" "$value" "$value" |
    podman exec -i "jlite-$1" /cluster/bin/jlite ctl transact - >/dev/null 2>&1 &
  eventually "a holds the transaction" held
  # Nothing reports a vote; it follows the hold within milliseconds.
  sleep 2
  $cluster kill a >/dev/null
  podman unpause jlite-c >/dev/null
}

# settled checks that the transaction ended with $2 on alpha's owner $1 and
# beta's owner c, leaving the value $3, and that both accept writes.
settled() {
  decided c "$2" || fail "transaction $tx is not decided as $2"
  eventually "first alpha write after the transaction" put "$1" k3 v3
  eventually "first beta write after the transaction" beta put c k3 v3
  expect "$1" tx "$3"
  beta expect c tx "$3"
}

transaction() {
  export BETA_OWNER=c
  for stage in committed undecided unreplaced; do
    fresh
    eventually "provision transactions" ctl a provision-transactions
    eventually "first beta write" beta put c k0 v0
    # A vote waits for every nominated standby, and c is about to pause.
    eventually "withdraw c" withdraw c
    case "$stage" in
      committed)
        step "kill a after its vote, with coordinator b"
        interrupt b
        eventually "commit" decided b commit
        next=$(successor a)
        step "$next took over with the prepared transaction"
        settled "$next" commit "$tx"
        ;;
      undecided)
        step "kill a after its vote, as the coordinator"
        interrupt a
        next=$(successor a)
        eventually "abort" decided b abort
        step "$next took over and the transaction aborted"
        settled "$next" abort ""
        ;;
      unreplaced)
        eventually "withdraw b" withdraw b
        step "kill a after its vote, as a coordinator without a successor"
        interrupt a
        eventually "abort" decided c abort
        eventually "beta write without a" beta put c k2 v2
        step "c aborted the transaction and beta accepts writes; restart a"
        $cluster start a >/dev/null
        settled a abort ""
        eventually "completion" completed a
        continue
        ;;
    esac
    eventually "completion" completed "$next"
    token=$(put "$next" k4 v4) || fail "write on the successor $next failed"
    step "restart a, whose copy holds the transaction, and rejoin it"
    $cluster start a >/dev/null
    rejoin "$next" "$token"
    expect a k4 v4
  done
  unset BETA_OWNER
}

command -v jq >/dev/null || fail "jq is required"
scenarios=${*:-crash partition netem stall transaction}
for s in $scenarios; do
  case "$s" in
    crash | partition | netem | stall | transaction) ;;
    *) fail "unknown scenario $s: use crash, partition, netem, stall or transaction" ;;
  esac
done
for s in $scenarios; do
  echo "== $s"
  "$s"
  echo "PASS $s"
done
$cluster down
