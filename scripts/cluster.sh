#!/bin/sh
# A three-node jlite cluster in rootless Podman on one host, for distributed
# qualification rather than routine checks. Each node a, b and c is one
# container: jlite with its embedded NATS server. Every container has its own
# network identity, volume and CPU, memory and disk limits.
#
# The nodes reach each other only over the network jlite-core, so taking a
# container off it cuts that node off. Each also has a network of its own,
# jlite-site-X, which keeps its metrics port published meanwhile. The binary
# and configuration are mounted from .local/cluster with an SELinux relabel
# (:z).
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
state="$root/.local/cluster"
image=${JLITE_CLUSTER_IMAGE:-docker.io/library/debian:bookworm-slim}
nodes="a b c"
node_cpus=${NODE_CPUS:-1.5}
node_memory=${NODE_MEMORY:-1536m}
failover_after=${FAILOVER_AFTER:-10s}
# NODE_CPUSET="2 3 4" pins a, b and c to those CPUs. NODE_LIMITS adds
# podman run flags to every node, e.g. "--device-write-bps /dev/sda:50mb".
node_cpuset=${NODE_CPUSET:-}
node_limits=${NODE_LIMITS:-}
# BETA_OWNER=c adds the namespace project:beta, owned by that node with a
# standby on b, for transactions across namespaces. It takes effect when the
# configuration is written: on the first up, or the first after a reset.
beta_owner=${BETA_OWNER:-}

die() {
  echo "$*" >&2
  exit 1
}

secret() {
  od -An -tx1 -N16 /dev/urandom | tr -d ' \n'
}

# configure writes the cluster file, the nodes' shared password and a private
# CA with a certificate per node once; reset removes them. jlite requires TLS
# between nodes outside loopback, and each end checks the other's certificate.
configure() {
  mkdir -p "$state"
  [ -f "$state/cluster.json" ] && return
  printf '%s\n' "$(secret)" >"$state/password"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
    -subj /CN=jlite-lab-ca -keyout "$state/ca-key.pem" -out "$state/ca.pem" 2>/dev/null
  for n in $nodes; do
    printf 'subjectAltName=DNS:jlite-%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$n" >"$state/$n.ext"
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=jlite-$n" \
      -keyout "$state/$n-key.pem" -out "$state/$n.csr" 2>/dev/null
    openssl x509 -req -in "$state/$n.csr" -CA "$state/ca.pem" -CAkey "$state/ca-key.pem" \
      -CAcreateserial -days 3650 -extfile "$state/$n.ext" -out "$state/$n.pem" 2>/dev/null
    rm -f "$state/$n.csr" "$state/$n.ext"
  done
  beta=
  [ -z "$beta_owner" ] || beta=",
    {\"namespace\": \"project:beta\", \"owner\": \"$beta_owner\", \"replicas\": [\"b\"]}"
  cat >"$state/cluster.json" <<EOF
{
  "cluster_id": "lab",
  "nodes": ["a", "b", "c"],
  "addresses": {"a": "jlite-a:6222", "b": "jlite-b:6222", "c": "jlite-c:6222"},
  "namespaces": [{"namespace": "project:alpha", "owner": "a", "replicas": ["b", "c"],
    "stores": [{"role": "object", "name": "default"}, {"role": "vector", "name": "default"}, {"role": "graph", "name": "default"}],
    "policy": {"write": "applied", "required_standbys": 1, "timeout_ms": 15000}}$beta]
}
EOF
  chmod 600 "$state/password" "$state"/*-key.pem
}

start_node() {
  i=0
  pin=
  for n in $nodes; do
    i=$((i + 1))
    if [ "$n" = "$1" ] && [ -n "$node_cpuset" ]; then
      pin="--cpuset-cpus $(echo "$node_cpuset" | cut -d' ' -f"$i")"
    fi
  done
  port=$((9100 + $(echo "$nodes" | tr -d ' ' | sed "s/$1.*//" | wc -c)))
  # shellcheck disable=SC2086 # pin and node_limits are flag lists.
  podman run -d --name "jlite-$1" --network jlite-core --network "jlite-site-$1" \
    --cpus "$node_cpus" --memory "$node_memory" --pids-limit 512 $pin $node_limits \
    --cap-drop all --security-opt no-new-privileges \
    --publish "127.0.0.1:$port:9100" \
    --env "JLITE_CLUSTER_PASSWORD=$(cat "$state/password")" \
    --volume "jlite-$1:/data" --volume "$state:/cluster:ro,z" --tmpfs /run/jlite:rw,size=1m \
    "$image" /cluster/bin/jlite serve --config /cluster/cluster.json --node "$1" --data /data \
    --tls-cert "/cluster/$1.pem" --tls-key "/cluster/$1-key.pem" --tls-ca /cluster/ca.pem --max-store 68719476736 \
    --metrics-addr 0.0.0.0:9100 --failover-after "$failover_after" >/dev/null
}

# down removes the containers and networks and keeps the volumes. $1 is how
# many seconds each node has to stop.
down() {
  for n in $nodes; do
    podman rm -f --time "$1" "jlite-$n" >/dev/null 2>&1 || true
  done
  for n in $nodes; do
    podman network rm -f "jlite-site-$n" >/dev/null 2>&1 || true
  done
  podman network rm -f jlite-core >/dev/null 2>&1 || true
}

container() {
  case "$1" in
    a | b | c) echo "jlite-$1" ;;
    *) die "unknown node $1: use a, b or c" ;;
  esac
}

case "${1:-}" in
  build)
    # Run where Go and a C compiler are set up, such as the development container.
    cd "$root"
    go build -o "$state/bin/jlite" ./cmd/jlite
    ;;
  up)
    [ -x "$state/bin/jlite" ] || die "build the binary first: sh scripts/cluster.sh build"
    configure
    podman network create --ignore jlite-core >/dev/null
    for n in $nodes; do
      podman network create --ignore "jlite-site-$n" >/dev/null
      start_node "$n"
    done
    echo "cluster up; metrics on 127.0.0.1:9101-9103"
    ;;
  status)
    podman ps -a --filter name=jlite- --format '{{.Names}}\t{{.Status}}'
    for n in $nodes; do
      echo "== $n"
      podman exec "jlite-$n" /cluster/bin/jlite ctl status 2>&1 || true
    done
    ;;
  ctl)
    [ $# -ge 3 ] || die "usage: sh scripts/cluster.sh ctl NODE command..."
    node=$2
    shift 2
    exec podman exec "$(container "$node")" /cluster/bin/jlite ctl "$@"
    ;;
  kill)
    exec podman kill --signal KILL "$(container "$2")"
    ;;
  stop)
    exec podman stop --time 15 "$(container "$2")"
    ;;
  start)
    exec podman start "$(container "$2")"
    ;;
  isolate)
    exec podman network disconnect jlite-core "$(container "$2")"
    ;;
  heal)
    podman network connect jlite-core "$(container "$2")" 2>/dev/null || true
    ;;
  logs)
    exec podman logs "$(container "$2")"
    ;;
  down)
    down 15
    ;;
  reset)
    # The volumes go too, so nothing needs a clean stop.
    down 0
    for n in $nodes; do
      podman volume rm -f "jlite-$n" >/dev/null 2>&1 || true
    done
    rm -f "$state"/cluster.json "$state"/password "$state"/*.pem "$state"/ca.srl
    ;;
  *)
    die "usage: sh scripts/cluster.sh build|up|status|ctl NODE command...|kill|stop|start|isolate|heal|logs NODE|down|reset"
    ;;
esac
