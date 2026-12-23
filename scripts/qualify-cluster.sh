#!/bin/sh
# Failure scenarios on the three-node Podman cluster of scripts/cluster.sh,
# for distributed qualification rather than routine checks. Each scenario
# starts from a fresh cluster, where node a owns project:alpha with standbys
# b and c, both nominated, and checks what clients and the successor see:
#
#   crash      a is killed while a client sends writes that span main and
#              stores; a standby takes over with every acknowledged write,
#              each of them whole, and a rejoins as a standby after it
#              restarts.
#   partition  a loses its network to the other two; a acknowledges nothing, a
#              standby takes over, and after the partition heals a's
#              unconfirmed write appears nowhere.
#   netem      every link between the nodes gets delay, jitter and loss; writes still
#              succeed and the owner is not replaced.
#   stall      a's disk writes are throttled until its commits hang while it
#              still answers the others; a standby takes over. The limit
#              also slows a's NATS server. Runs only when named: other
#              programs that write to the same filesystem hang with a.
#   transaction
#              a is killed inside a transaction that writes alpha's main and
#              every store, and project:beta, which c owns: after both could
#              commit, with the transaction undecided, and as an undecided
#              coordinator nobody replaces. Both namespaces take the same
#              outcome, in every member, and accept writes, and a rejoins
#              although its copy held the transaction.
#
# Usage: sh scripts/qualify-cluster.sh [crash|partition|netem|stall|transaction ...]
# Without arguments it runs all but stall. Needs jq, and the binary from
# `sh scripts/cluster.sh build`. The netem scenario builds a small image
# with tc once. A failed scenario leaves the cluster up for inspection.
#
# The cluster reports no events to this script, so it waits by polling
# `jlite ctl` once a second, with a deadline.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cluster="sh $root/scripts/cluster.sh"
netem_image=localhost/jlite-netem
# NETEM is the impairment added to every interface of every node.
netem=${NETEM:-delay 40ms 10ms loss 2%}
# STALL_DEVICE is the disk holding the Podman volumes; by default the disk
# of the partition that holds them.
stall_device=${STALL_DEVICE:-}
deadline=${QUALIFY_DEADLINE:-90}
# Standbys replace a missing owner sooner than in cluster.sh's default.
export FAILOVER_AFTER="${FAILOVER_AFTER:-3s}"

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
# revoked, and sets heir to it.
replaced() {
  heir=$(ctl "$1" placement 2>/dev/null |
    jq -er --arg old "$2" '.placement | select(.owner != $old and (.revoked // 0) == 0) | .owner')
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

# successor waits until b sees a new owner and prints it. The name comes from
# the answer that showed it: another request can fail.
successor() {
  eventually "failover" replaced b "$1"
  echo "$heir"
}

# opened waits until successor $1 completes its first request, named $2: the
# rest of the arguments. The successor creates three streams in turn while the
# cluster misses a's server, and each can need up to 9s to elect a leader. A
# longer wait means a node hangs on an unanswered request.
opened() {
  heir=$1
  first=$2
  shift 2
  start=$(date +%s)
  eventually "$first on the successor $heir" "$@"
  took=$(($(date +%s) - start))
  step "$heir completed its $first after ${took}s"
  [ "$took" -le 45 ] || fail "$first on the successor $heir took ${took}s"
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

# span_mutations prints mutations that put key $1 in main and in every store
# of alpha.
span_mutations() {
  value=$(printf %s "$1" | base64 -w0)
  object=$(printf %s "$1" | sha256sum | cut -d' ' -f1)
  printf '{"operation":"put","key":"%s","value":"%s"},
    {"operation":"object_put","key":"%s","value":"%s"},
    {"operation":"vector_put","collection":"docs","key":"%s","vector":[1,2]},
    {"operation":"graph_node_put","graph":"links","key":"%s","kind":"doc"}' \
    "$1" "$value" "$object" "$value" "$1" "$1"
}

# span writes key $2 on node $1 to main and to every store of alpha, in one
# request.
span() {
  printf '{"request_id":"%s","namespace":"project:alpha","mutations":[%s]}' "$2" "$(span_mutations "$2")" |
    podman exec -i "jlite-$1" /cluster/bin/jlite ctl --namespace "$ns" write -
}

span_setup() {
  printf '{"request_id":"setup","namespace":"project:alpha","mutations":[
    {"operation":"vector_collection_create","collection":"docs","dimensions":2,"metric":"l2"},
    {"operation":"graph_create","graph":"links"}]}' |
    podman exec -i "jlite-$1" /cluster/bin/jlite ctl --namespace "$ns" write -
}

# spans sends spanning writes s1, s2, ... on node $1 until one fails, and
# keeps the number of the last acknowledged one in file $2.
spans() {
  i=1
  while span "$1" "s$i" >/dev/null 2>&1; do
    echo "$i" >"$2"
    i=$((i + 1))
  done
}

# holders prints how many of the four members hold key $2 on node $1.
holders() {
  object=$(printf %s "$2" | sha256sum | cut -d' ' -f1)
  count=0
  for q in "\"Key\":\"$2\"" "\"Object\":\"$object\"" "\"Collection\":\"docs\",\"Key\":\"$2\"" "\"Graph\":\"links\",\"Key\":\"$2\""; do
    out=$(printf '{"Namespace":"project:alpha",%s}' "$q" |
      podman exec -i "jlite-$1" /cluster/bin/jlite ctl --namespace "$ns" read -) || fail "$1 cannot read $q: $out"
    if [ "$(echo "$out" | jq -r .read.Found)" = true ]; then
      count=$((count + 1))
    fi
  done
  echo "$count"
}

crash() {
  fresh
  eventually "create the collection and the graph" span_setup a
  sent=$(mktemp)
  step "kill a while a client sends writes that span main and stores"
  spans a "$sent" &
  client=$!
  sleep 3
  $cluster kill a >/dev/null
  wait "$client"
  acked=$(cat "$sent")
  rm -f "$sent"
  [ -n "$acked" ] || fail "a acknowledged no spanning write"
  next=$(successor a)
  step "$next took over after $acked acknowledged spanning writes"
  opened "$next" "first read" ctl "$next" get k1
  expect "$next" k1 v1
  for i in $(seq "$acked"); do
    [ "$(holders "$next" "s$i")" = 4 ] || fail "$next lacks a part of spanning write s$i"
  done
  # The write in flight has an unknown outcome, but never a part.
  case "$(holders "$next" "s$((acked + 1))")" in
    0) step "the write in flight is absent" ;;
    4) step "the write in flight is there, whole" ;;
    *) fail "$next holds a part of spanning write s$((acked + 1))" ;;
  esac
  token=$(put "$next" k2 v2) || fail "first write on the successor $next failed"
  step "restart a and rejoin it as a standby"
  $cluster start a >/dev/null
  rejoin "$next" "$token"
  expect a k2 v2
  [ "$(holders a s1)" = 4 ] || fail "a lacks a part of spanning write s1"
}

partition() {
  fresh
  step "isolate a from the other two"
  $cluster isolate a
  timeout 60 podman exec jlite-a /cluster/bin/jlite ctl put req-stale stale s >/dev/null 2>&1 &
  stale=$!
  next=$(successor a)
  step "$next took over"
  # A request ID covers the retries.
  opened "$next" "first write" put "$next" k2 v2
  if wait "$stale"; then
    fail "isolated owner acknowledged a write"
  fi
  step "a acknowledged nothing"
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
# node, from a helper container in each node's network namespace.
shape() {
  for n in a b c; do
    podman run --rm --network "container:jlite-$n" --cap-add NET_ADMIN "$netem_image" sh -c "
      for dev in \$(ip -o link | cut -d: -f2 | cut -d@ -f1 | grep -v lo); do tc qdisc $1 dev \$dev root $2; done"
  done
}

netem() {
  netem_build
  fresh
  before=$(revision a)
  step "add '$netem' to every link between the nodes"
  shape add "netem $netem"
  start=$(date +%s)
  for i in $(seq 20); do
    token=$(put a "n$i" "v$i") || fail "write n$i failed"
  done
  step "20 writes in $(($(date +%s) - start))s"
  for n in b c; do
    eventually "standby $n applies" applied "$n" "$token"
  done
  sleep 5 # longer than FAILOVER_AFTER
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
  opened "$next" "first write" put "$next" k2 v2
  token=$(put "$next" k3 v3) || fail "second write on the successor $next failed"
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

# decided succeeds once node $1 reads the decision $2 for transaction $tx,
# and completed once every participant resolved it.
decided() {
  ctl "$1" transaction "$tx" | jq -e --arg want "$2" '.transaction.decision == $want' >/dev/null
}

completed() {
  ctl "$1" transaction "$tx" | jq -e '.transaction.complete' >/dev/null
}

# voted succeeds once a recorded its vote, the first in a fresh cluster. It
# reads a metric: a write in progress would make alpha vote no.
voted() {
  ctl a metrics | jq -e '.metrics.Transactions.Prepare.Count > 0' >/dev/null
}

# logged succeeds once node $1 can read the transactions' stream, which does
# not hold this one.
logged() {
  ctl "$1" transaction 0123456789abcdef0123456789abcdef 2>&1 | grep -q "not found"
}

# interrupt starts a transaction on node $1 that writes key tx in both
# namespaces and its own ID as a key in every member of alpha, and kills a
# after it voted and before the decision: c is paused, so beta's vote is
# missing until a is dead. That also freezes c's NATS server, so the streams
# it led need another leader first: a record sent to it would get no reply.
interrupt() {
  podman pause jlite-c >/dev/null
  eventually "alpha write without c" put a "paused" v
  eventually "transactions without c" logged "$1"
  tx=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
  value=$(printf %s "$tx" | base64 -w0)
  printf '{"id":"%s","writes":[
    {"namespace":"project:alpha","mutations":[{"operation":"put","key":"tx","value":"%s"},%s]},
    {"namespace":"project:beta","mutations":[{"operation":"put","key":"tx","value":"%s"}]}]}' "$tx" "$value" "$(span_mutations "$tx")" "$value" |
    podman exec -i "jlite-$1" /cluster/bin/jlite ctl transact - >/dev/null 2>&1 &
  eventually "a votes" voted
  $cluster kill a >/dev/null
  podman unpause jlite-c >/dev/null
}

# settled checks that the transaction ended with $2 on alpha's owner $1 and
# beta's owner c, leaving the value $3 and $4 members of alpha with its key,
# and that every member accepts writes.
settled() {
  decided c "$2" || fail "transaction $tx is not decided as $2"
  eventually "first alpha write after the transaction" put "$1" k3 v3
  eventually "first spanning write after the transaction" span "$1" after
  eventually "first beta write after the transaction" beta put c k3 v3
  expect "$1" tx "$3"
  beta expect c tx "$3"
  count=$(holders "$1" "$tx")
  [ "$count" = "$4" ] || fail "$count members of alpha on $1 hold the transaction's key, want $4"
}

transaction() {
  export BETA_OWNER=c
  soon=$FAILOVER_AFTER
  for stage in committed undecided unreplaced; do
    # Replacing a before the commit is recorded aborts the transaction, and
    # after a's death the streams first need new leaders.
    FAILOVER_AFTER=$soon
    [ "$stage" != committed ] || FAILOVER_AFTER=20s
    fresh
    eventually "provision transactions" ctl a provision-transactions
    eventually "first beta write" beta put c k0 v0
    eventually "create the collection and the graph" span_setup a
    # A vote waits for every nominated standby, and c is about to pause.
    eventually "withdraw c" withdraw c
    case "$stage" in
      committed)
        step "kill a after its vote, with coordinator b"
        interrupt b
        eventually "commit" decided b commit
        next=$(successor a)
        step "$next took over with the prepared transaction"
        settled "$next" commit "$tx" 4
        ;;
      undecided)
        step "kill a after its vote, as the coordinator"
        interrupt a
        next=$(successor a)
        eventually "abort" decided b abort
        step "$next took over and the transaction aborted"
        settled "$next" abort "" 0
        ;;
      unreplaced)
        eventually "withdraw b" withdraw b
        step "kill a after its vote, as a coordinator without a successor"
        interrupt a
        eventually "abort" decided c abort
        eventually "beta write without a" beta put c k2 v2
        step "c aborted the transaction and beta accepts writes; restart a"
        $cluster start a >/dev/null
        settled a abort "" 0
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
  FAILOVER_AFTER=$soon
  unset BETA_OWNER
}

command -v jq >/dev/null || fail "jq is required"
scenarios=${*:-crash partition netem transaction}
for s in $scenarios; do
  case "$s" in
    crash | partition | netem | stall | transaction) ;;
    *) fail "unknown scenario $s: use crash, partition, netem, stall or transaction" ;;
  esac
done
for s in $scenarios; do
  echo "== $s"
  begin=$(date +%s)
  "$s"
  echo "PASS $s in $(($(date +%s) - begin))s"
done
$cluster down
