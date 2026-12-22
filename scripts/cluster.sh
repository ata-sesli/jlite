#!/bin/sh
# A three-node jlite cluster in rootless Podman on one host, for distributed
# qualification rather than routine checks. Each node a, b and c runs in its
# own container next to its own NATS JetStream server; the three servers
# form one JetStream cluster. Every container has its own network identity,
# volume and CPU, memory and disk limits.
#
# Nodes talk to each other only through NATS. Node X and server nats-X share
# the network jlite-site-X; the servers route over jlite-core. So isolating
# server nats-X from jlite-core cuts site X off, and cutting node X off its
# site network separates it from every broker. The binaries and
# configuration are mounted from .local/cluster with an SELinux relabel (:z).
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
state="$root/.local/cluster"
image=${JLITE_CLUSTER_IMAGE:-docker.io/library/debian:bookworm-slim}
nodes="a b c"
node_cpus=${NODE_CPUS:-1}
node_memory=${NODE_MEMORY:-1g}
broker_cpus=${BROKER_CPUS:-0.5}
broker_memory=${BROKER_MEMORY:-512m}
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

# configure writes the cluster file, credentials, a private CA with a
# certificate per server, and the server configurations once; reset removes
# them. jlite requires TLS to a broker outside loopback.
configure() {
  mkdir -p "$state"
  [ -f "$state/cluster.json" ] && return
  for n in $nodes admin; do
    printf '%s\n' "$(secret)" >"$state/password-$n"
  done
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
    -subj /CN=jlite-lab-ca -keyout "$state/ca-key.pem" -out "$state/ca.pem" 2>/dev/null
  for n in $nodes; do
    printf 'subjectAltName=DNS:jlite-nats-%s\nextendedKeyUsage=serverAuth\n' "$n" >"$state/nats-$n.ext"
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=jlite-nats-$n" \
      -keyout "$state/nats-$n-key.pem" -out "$state/nats-$n.csr" 2>/dev/null
    openssl x509 -req -in "$state/nats-$n.csr" -CA "$state/ca.pem" -CAkey "$state/ca-key.pem" \
      -CAcreateserial -days 3650 -extfile "$state/nats-$n.ext" -out "$state/nats-$n.pem" 2>/dev/null
    rm -f "$state/nats-$n.csr" "$state/nats-$n.ext"
  done
  beta=
  [ -z "$beta_owner" ] || beta=",
    {\"namespace\": \"project:beta\", \"owner\": \"$beta_owner\", \"replicas\": [\"b\"]}"
  cat >"$state/cluster.json" <<EOF
{
  "cluster_id": "lab",
  "nodes": ["a", "b", "c"],
  "namespaces": [{"namespace": "project:alpha", "owner": "a", "replicas": ["b", "c"],
    "stores": [{"role": "object", "name": "default"}, {"role": "vector", "name": "default"}, {"role": "graph", "name": "default"}],
    "policy": {"write": "applied", "required_standbys": 1, "timeout_ms": 15000}}$beta]
}
EOF
  for n in $nodes; do
    cat >"$state/nats-$n.conf" <<EOF
server_name: nats-$n
listen: 0.0.0.0:4222
tls {
  cert_file: /cluster/nats-$n.pem
  key_file: /cluster/nats-$n-key.pem
}
jetstream {
  store_dir: /data
  sync_interval: always
  max_memory_store: 64MB
  max_file_store: 64GB
}
cluster {
  name: jlite
  listen: 0.0.0.0:6222
  routes: [nats-route://jlite-nats-a:6222, nats-route://jlite-nats-b:6222, nats-route://jlite-nats-c:6222]
}
authorization {
  users: [
    {user: a, password: "$(cat "$state/password-a")"}
    {user: b, password: "$(cat "$state/password-b")"}
    {user: c, password: "$(cat "$state/password-c")"}
    {user: admin, password: "$(cat "$state/password-admin")"}
  ]
}
EOF
  done
  chmod 600 "$state"/password-* "$state"/nats-*.conf "$state"/*-key.pem
}

start_broker() {
  podman run -d --name "jlite-nats-$1" --network jlite-core --network "jlite-site-$1" \
    --cpus "$broker_cpus" --memory "$broker_memory" --pids-limit 256 \
    --cap-drop all --security-opt no-new-privileges \
    --volume "jlite-nats-$1:/data" --volume "$state:/cluster:ro,z" \
    "$image" /cluster/bin/nats-server -c "/cluster/nats-$1.conf" >/dev/null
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
  podman run -d --name "jlite-$1" --network "jlite-site-$1" \
    --cpus "$node_cpus" --memory "$node_memory" --pids-limit 512 $pin $node_limits \
    --cap-drop all --security-opt no-new-privileges \
    --publish "127.0.0.1:$port:9100" \
    --env "JLITE_NATS_URL=tls://jlite-nats-$1:4222" --env SSL_CERT_FILE=/cluster/ca.pem --env "JLITE_NATS_USER=$1" \
    --env "JLITE_NATS_PASSWORD=$(cat "$state/password-$1")" \
    --volume "jlite-$1:/data" --volume "$state:/cluster:ro,z" --tmpfs /run/jlite:rw,size=1m \
    "$image" /cluster/bin/jlite serve --config /cluster/cluster.json --node "$1" --data /data \
    --metrics-addr 0.0.0.0:9100 --failover-after "$failover_after" >/dev/null
}

# provision creates the three-replica control stream. The servers report no
# readiness event to this script, so it retries until their JetStream
# cluster has a leader.
provision() {
  for _ in $(seq 30); do
    if podman run --rm --network jlite-core --volume "$state:/cluster:ro,z" \
      --env JLITE_NATS_URL=tls://jlite-nats-a:4222 --env SSL_CERT_FILE=/cluster/ca.pem --env JLITE_NATS_USER=admin \
      --env "JLITE_NATS_PASSWORD=$(cat "$state/password-admin")" \
      "$image" /cluster/bin/jlite provision-control --config /cluster/cluster.json --node a 2>"$state/provision.err"; then
      return
    fi
    sleep 2
  done
  cat "$state/provision.err" >&2
  die "control stream not provisioned"
}

# down removes the containers and networks and keeps the volumes.
down() {
  for n in $nodes; do
    podman rm -f --time 15 "jlite-$n" "jlite-nats-$n" >/dev/null 2>&1 || true
  done
  for n in $nodes; do
    podman network rm -f "jlite-site-$n" >/dev/null 2>&1 || true
  done
  podman network rm -f jlite-core >/dev/null 2>&1 || true
}

container() {
  case "$1" in
    a | b | c) echo "jlite-$1" ;;
    nats-a | nats-b | nats-c) echo "jlite-$1" ;;
    *) die "unknown member $1: use a, b, c, nats-a, nats-b or nats-c" ;;
  esac
}

case "${1:-}" in
  build)
    # Run where Go and Zova are set up, such as the development container.
    sh "$root/scripts/go.sh" build -o "$state/bin/jlite" ./cmd/jlite
    # NATS is pure Go; a static build runs in any image.
    (cd "$root" && CGO_ENABLED=0 go build -o "$state/bin/nats-server" github.com/nats-io/nats-server/v2)
    ;;
  up)
    [ -x "$state/bin/jlite" ] && [ -x "$state/bin/nats-server" ] || die "build the binaries first: sh scripts/cluster.sh build"
    configure
    podman network create --ignore jlite-core >/dev/null
    for n in $nodes; do
      podman network create --ignore "jlite-site-$n" >/dev/null
      start_broker "$n"
    done
    provision
    for n in $nodes; do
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
    exec podman network disconnect jlite-core "$(container "nats-$2")"
    ;;
  cut)
    exec podman network disconnect "jlite-site-$2" "$(container "$2")"
    ;;
  heal)
    podman network connect jlite-core "$(container "nats-$2")" 2>/dev/null || true
    podman network connect "jlite-site-$2" "$(container "$2")" 2>/dev/null || true
    ;;
  logs)
    exec podman logs "$(container "$2")"
    ;;
  down)
    down
    ;;
  reset)
    down
    for n in $nodes; do
      podman volume rm -f "jlite-$n" "jlite-nats-$n" >/dev/null 2>&1 || true
    done
    rm -f "$state"/cluster.json "$state"/password-* "$state"/nats-*.conf "$state"/*.pem "$state"/ca.srl "$state"/provision.err
    ;;
  *)
    die "usage: sh scripts/cluster.sh build|up|status|ctl NODE command...|kill|stop|start MEMBER|isolate|cut|heal NODE|logs MEMBER|down|reset"
    ;;
esac
