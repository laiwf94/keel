#!/usr/bin/env bash
# End-to-end test of TLS everywhere on the docker compose cluster. It checks its own results and
# exits non-zero if any check fails.
#
#   1. Creates a CA, issues each node a certificate from it, and starts three nodes with mutual
#      TLS between peers and HTTPS for clients (docker-compose.tls.yml).
#   2. Under a write load that records every acknowledged write, moves the cluster to a second CA
#      with no restart: every node trusts both CAs, then serves a certificate from the second,
#      then trusts only the second. Each step waits for every node to reload its files.
#   3. Under the same load, rotates the cluster secret with two rolling restarts: each node in
#      turn adds the new secret as its next secret, then each in turn makes it the current secret.
#      Every restarted node rejoins over TLS from the second CA only.
#   4. Stops the load: every write must have succeeded, none may have failed or ended with an
#      unknown outcome, and all must read back. A client that trusts only the first CA is refused.
#   5. Builds a one-node cluster under another cluster name, with the same certificates and secret,
#      and starts n3 on a copy of its data directory. The other nodes refuse it at the handshake
#      while they keep committing. With n3's cluster id pinned, it refuses to start at all. On its
#      own data directory again, n3 rejoins and catches up.
#
# Set KEEL_DEMO_BUILD=0 to use a keel:local image that is already built.
set -euo pipefail
cd "$(dirname "$0")/.."

jar=build/libs/keel-0.1.0.jar
work=$(mktemp -d)
chmod 755 "$work"
foreign=keel-foreign-$$
load_pid=""

secret_one=$(openssl rand -hex 24)
secret_two=$(openssl rand -hex 24)
export KEEL_CLUSTER_SECRET=$secret_one
export KEEL1_SECRET=$secret_one KEEL2_SECRET=$secret_one KEEL3_SECRET=$secret_one
export KEEL1_NEXT_SECRET="" KEEL2_NEXT_SECRET="" KEEL3_NEXT_SECRET=""
export KEEL1_CLUSTER_ID="" KEEL2_CLUSTER_ID="" KEEL3_CLUSTER_ID=""
export KEEL_ADMIN_TOKEN=${KEEL_ADMIN_TOKEN:-$(openssl rand -hex 24)}
export KEEL_TLS_DIR=$work/tls
export KEEL_ENDPOINTS=https://localhost:8081,https://localhost:8082,https://localhost:8083
# The command-line client trusts both CAs for the whole run, as a client would during a move.
export KEEL_TLS_CA=$work/clients-ca.crt

compose() { docker compose -f docker-compose.yml -f docker-compose.tls.yml "$@"; }

cleanup() {
  [[ -n $load_pid ]] && kill "$load_pid" 2>/dev/null || true
  docker rm -f "$foreign" >/dev/null 2>&1 || true
  compose down -v >/dev/null 2>&1 || true
  docker volume rm "$foreign" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
keel() { java -jar "$jar" "$@"; }
# GET a path from a node over HTTPS; further arguments go to curl.
get() { curl -s -m 2 --cacert "$KEEL_TLS_CA" "${@:3}" "https://localhost:$1$2"; }

wait_for() {
  local what=$1 tries=$2
  shift 2
  for _ in $(seq 1 "$tries"); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  fail "timed out waiting for $what"
}

# Fields from a node's /v1/status: id role term leader commit_index applied_index cluster_id, with
# "-" for no known leader.
status() {
  local s leader
  s=$(get "$1" /v1/status) || return 1
  [[ $s == '{"id"'* ]] || return 1
  leader=$(sed -E 's/.*"leader":("([^"]*)"|null).*/\2/' <<<"$s")
  printf '%s %s %s %s %s %s %s\n' \
    "$(sed -E 's/^\{"id":"([^"]*)".*/\1/' <<<"$s")" \
    "$(sed -E 's/.*"role":"([^"]*)".*/\1/' <<<"$s")" \
    "$(sed -E 's/.*"term":([0-9]+).*/\1/' <<<"$s")" \
    "${leader:--}" \
    "$(sed -E 's/.*"commit_index":([0-9]+).*/\1/' <<<"$s")" \
    "$(sed -E 's/.*"applied_index":([0-9]+).*/\1/' <<<"$s")" \
    "$(sed -E 's/.*"cluster_id":("([^"]*)"|null).*/\2/' <<<"$s")"
}

show() {
  printf '%-4s %-14s %-5s %-7s %-8s %s\n' node role term leader applied cluster_id
  for p in 8081 8082 8083; do
    if read -r id role term leader _ applied cluster < <(status "$p"); then
      printf '%-4s %-14s %-5s %-7s %-8s %s\n' "$id" "$role" "$term" "$leader" "$applied" "$cluster"
    else
      printf '%-4s %s\n' "n${p: -1}" "(down)"
    fi
  done
}

# Prints "id term port" of the node on the given ports that is leader, if any.
leader() {
  for p in "$@"; do
    if read -r id role term _ _ _ _ < <(status "$p") && [[ $role == leader ]]; then
      echo "$id $term $p"
      return 0
    fi
  done
  return 1
}

# A counter from a node's /metrics, 0 if absent.
metric() {
  get "$1" /metrics | awk -v m="$2" '$1 == m { v = $2 } END { printf "%d\n", v + 0 }'
}

# The issuer of the certificate a node's client port presents.
issuer() {
  openssl s_client -connect "localhost:$1" -servername localhost </dev/null 2>/dev/null |
    openssl x509 -noout -issuer | sed 's/.*CN *= *//'
}

# True once the node on port $1 follows a leader and has applied the index $2.
caught_up_to() {
  read -r _ role _ leader _ applied _ < <(status "$1") || return 1
  [[ ($role == follower || $role == leader) && $leader != - && $applied -ge $2 ]]
}

wait_caught_up() {
  local port=$1 commit
  wait_for "a leader" 60 leader 8081 8082 8083 >/dev/null
  read -r _ _ _ _ commit _ _ < <(status "$(leader 8081 8082 8083 | cut -d' ' -f3)")
  wait_for "the node on $port to catch up" 120 caught_up_to "$port" "$commit"
}

new_ca() {
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/$1.key" 2>/dev/null
  openssl req -x509 -new -key "$work/$1.key" -subj "/CN=keel demo $1" -days 2 \
    -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
    -out "$work/$1.crt" 2>/dev/null
}

# Issues node $2 a certificate from CA $1 and installs it with its key. Each file is written
# beside the old one and renamed over it, so the node never reads a half-written file; a check
# that sees the new key with the old certificate fails and the next one succeeds.
issue() {
  local ca=$1 node=$2 dir=$KEEL_TLS_DIR/$2
  mkdir -p "$dir"
  chmod 755 "$dir"
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$dir/.node.key" 2>/dev/null
  printf 'subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:keel%s-peer\nextendedKeyUsage=serverAuth,clientAuth\n' \
    "${node#n}" >"$work/ext"
  openssl req -new -key "$dir/.node.key" -subj "/CN=$node" 2>/dev/null |
    openssl x509 -req -CA "$work/$ca.crt" -CAkey "$work/$ca.key" -days 2 \
      -set_serial "0x$(openssl rand -hex 8)" -extfile "$work/ext" -out "$dir/.node.crt" 2>/dev/null
  # The nodes run as a non-root user that must read the key; a real deployment would chown it.
  chmod 644 "$dir/.node.key" "$dir/.node.crt"
  mv "$dir/.node.key" "$dir/node.key"
  mv "$dir/.node.crt" "$dir/node.crt"
}

# Installs the CA file a node trusts: the concatenation of the named CAs.
trust() {
  local node=$1 dir=$KEEL_TLS_DIR/$1
  shift
  mkdir -p "$dir"
  chmod 755 "$dir"
  local c
  for c in "$@"; do cat "$work/$c.crt"; done >"$dir/.ca.crt"
  chmod 644 "$dir/.ca.crt"
  mv "$dir/.ca.crt" "$dir/ca.crt"
}

# Runs one step of the CA move on every node and waits for each to load it.
on_every_node() {
  local before=() p i=0
  for p in 8081 8082 8083; do before+=("$(metric "$p" keel_tls_reloads_total)"); done
  for n in n1 n2 n3; do "$@" "$n"; done
  for p in 8081 8082 8083; do
    wait_for "n${p: -1} to reload its TLS files" 40 \
      bash -c "[[ \$(curl -s -m 2 --cacert '$KEEL_TLS_CA' https://localhost:$p/metrics |
        awk '\$1 == \"keel_tls_reloads_total\" { print \$2 + 0 }') -gt ${before[$i]} ]]"
    i=$((i + 1))
  done
}

load_totals() {
  sed -nE 's/^load done: acked=([0-9]+) unknown=([0-9]+) errors=([0-9]+)$/\1 \2 \3/p' "$1"
}

say "creating CA one and a certificate for each node"
new_ca one
new_ca two
cat "$work/one.crt" "$work/two.crt" >"$KEEL_TLS_CA"
for n in n1 n2 n3; do
  trust "$n" one
  issue one "$n"
done

say "starting three nodes with TLS on every connection"
if [[ ${KEEL_DEMO_BUILD:-1} != 0 ]]; then
  ./gradlew -q jar
  # One build for all three nodes, which share the keel:local image.
  compose build keel1 >"$work/build.log" 2>&1 || { cat "$work/build.log"; fail "the image did not build"; }
fi
compose up -d --wait >"$work/up.log" 2>&1 || { cat "$work/up.log"; fail "cluster did not start"; }
wait_for "a leader" 60 leader 8081 8082 8083 >/dev/null
show
for p in 8081 8082 8083; do
  [[ $(issuer "$p") == "keel demo one" ]] || fail "n${p: -1} does not serve its CA one certificate"
done
plain=$(curl -s -o /dev/null -w '%{http_code}' -m 2 "http://localhost:8081/v1/status" || true)
[[ $plain == 000 ]] || fail "the client port answered plain HTTP with $plain"
echo "every node serves HTTPS with a certificate from CA one; plain HTTP is refused"

say "write load: 4 clients until both rotations are done, every acknowledged write recorded"
keel load --duration 10m --clients 4 --prefix rotate --stop-file "$work/stop" \
  --out "$work/acked.log" >"$work/load.out" 2>&1 &
load_pid=$!
sleep 4

say "moving to CA two without a restart"
both() { trust "$1" one two; }
on_every_node both
echo "1/3 every node trusts CA one and CA two"
from_two() { issue two "$1"; }
on_every_node from_two
for p in 8081 8082 8083; do
  [[ $(issuer "$p") == "keel demo two" ]] || fail "n${p: -1} still serves its CA one certificate"
done
echo "2/3 every node serves a certificate from CA two"
only_two() { trust "$1" two; }
on_every_node only_two
echo "3/3 every node trusts only CA two"
for p in 8081 8082 8083; do
  printf 'n%s: reloads=%s failures=%s expires_in=%ss\n' "${p: -1}" \
    "$(metric "$p" keel_tls_reloads_total)" "$(metric "$p" keel_tls_reload_failures_total)" \
    "$(metric "$p" keel_tls_cert_expiry_seconds)"
done
tail -n 1 "$work/load.out"

# Recreates one node with its current settings: docker compose stops it with SIGTERM, so a leader
# hands off first, and starts it again on the same data directory.
restart() {
  local n=$1 port=808${1#n}
  compose up -d --no-deps --wait "keel${n#n}" >"$work/restart.log" 2>&1 ||
    { cat "$work/restart.log"; fail "$n did not restart"; }
  wait_caught_up "$port"
}

say "rotating the cluster secret, round 1: each node in turn adds the new secret as its next"
for i in 1 2 3; do
  export "KEEL${i}_NEXT_SECRET=$secret_two"
  restart "n$i"
  echo "n$i restarted with the next secret and caught up"
done
show

say "rotating the cluster secret, round 2: each node in turn makes the new secret current"
for i in 1 2 3; do
  export "KEEL${i}_SECRET=$secret_two" "KEEL${i}_NEXT_SECRET="
  restart "n$i"
  if [[ $i == 1 ]]; then
    # n1 now offers only the new secret, so n2 and n3 accept it with their next secret.
    next_used() {
      [[ $(($(metric 8082 keel_peer_next_secret_handshakes_total) +
        $(metric 8083 keel_peer_next_secret_handshakes_total))) -gt 0 ]]
    }
    wait_for "n2 and n3 to accept n1 with their next secret" 60 next_used
  fi
  echo "n$i restarted with only the new secret and caught up"
done
show
tail -n 1 "$work/load.out"

touch "$work/stop"
wait "$load_pid"
load_pid=""
tail -n 1 "$work/load.out"
read -r acked unknown errors < <(load_totals "$work/load.out") || fail "the load did not finish"
[[ $acked -gt 100 ]] || fail "only $acked writes were acknowledged"
[[ $unknown -eq 0 && $errors -eq 0 ]] ||
  fail "$errors writes failed and $unknown had an unknown outcome during the rotations"
echo "every write succeeded: acked=$acked unknown=0 errors=0"

say "reading back all $acked writes with linearizable reads"
keel verify --in "$work/acked.log" | tee "$work/verify.out"
grep -q "lost=0" "$work/verify.out" || fail "acknowledged writes were lost"

if keel status --endpoints https://localhost:8081 --tls-ca "$work/one.crt" --retry-for 1s \
  >"$work/old-ca.out" 2>&1; then
  fail "a client that trusts only CA one was served"
fi
echo "a client that trusts only CA one is refused: $(tail -n 1 "$work/old-ca.out")"

say "cluster identity: a data directory from another cluster"
read -r _ _ _ _ _ _ cluster_id < <(status 8081)
echo "this cluster: $cluster_id"
docker volume create "$foreign" >/dev/null
docker run -d --name "$foreign" -v "$foreign:/data" -v "$KEEL_TLS_DIR/n3:/tls:ro" \
  -e KEEL_ID=n3 -e KEEL_MEMBERS=n3@127.0.0.1:7000@127.0.0.1:8080 -e KEEL_CLUSTER_NAME=other \
  -e KEEL_SECRET="$secret_two" -e KEEL_DATA=/data \
  -e KEEL_TLS_CERT=/tls/node.crt -e KEEL_TLS_KEY=/tls/node.key -e KEEL_TLS_CA=/tls/ca.crt \
  keel:local >/dev/null
fkeel() {
  docker exec "$foreign" java -XX:TieredStopAtLevel=1 -jar /app/keel.jar "$@" \
    --endpoints https://127.0.0.1:8080 --tls-ca /tls/ca.crt --retry-for 30s
}
fkeel put written-in-other from-the-other-cluster >/dev/null
other_id=$(fkeel status | sed -E 's/.*"cluster_id":"([^"]*)".*/\1/')
docker stop "$foreign" >/dev/null
docker rm "$foreign" >/dev/null
echo "another cluster, same secret and CA, cluster name \"other\": $other_id"
[[ -n $other_id && $other_id != "$cluster_id" ]] || fail "the clusters got the same id"

cat >"$work/foreign.yml" <<EOF
services:
  keel3:
    volumes: ["$foreign:/data"]
volumes:
  $foreign: {external: true}
EOF
mismatches() {
  echo $(($(metric 8081 keel_peer_cluster_mismatch_total) +
    $(metric 8082 keel_peer_cluster_mismatch_total)))
}
refused_before=$(mismatches)
say "starting n3 on the copied data directory"
compose -f "$work/foreign.yml" up -d --no-deps --wait keel3 >"$work/foreign.log" 2>&1 ||
  { cat "$work/foreign.log"; fail "n3 did not start on the copied directory"; }
refused() { [[ $(mismatches) -gt $refused_before ]]; }
wait_for "n1 and n2 to refuse n3" 60 refused
echo "n1 and n2 refused n3 $(($(mismatches) - refused_before)) times at the handshake"
keel put identity-check kept --endpoints https://localhost:8081,https://localhost:8082 >/dev/null
echo "a write through n1 and n2: acknowledged"
show
read -r _ _ _ n3_leader _ _ n3_cluster < <(status 8083)
[[ $n3_cluster == "$other_id" ]] || fail "n3 reports cluster $n3_cluster, not $other_id"
[[ $n3_leader == - ]] || fail "n3 follows $n3_leader"
code=$(get 8083 "/v1/kv/identity-check?consistency=stale" -o /dev/null -w '%{http_code}')
[[ $code == 404 ]] || fail "the write reached the node from the other cluster (HTTP $code)"
echo "n3 keeps the other cluster's id, follows no leader and got none of this cluster's writes"

say "starting n3 on the copied data directory with its cluster id pinned"
export KEEL3_CLUSTER_ID=$cluster_id
compose -f "$work/foreign.yml" up -d --no-deps keel3 >"$work/pinned.log" 2>&1 ||
  { cat "$work/pinned.log"; fail "could not create n3"; }
exited() { [[ $(docker inspect -f '{{.State.Status}}' keel-keel3-1) == exited ]]; }
wait_for "n3 to exit" 60 exited
code=$(docker inspect -f '{{.State.ExitCode}}' keel-keel3-1)
[[ $code != 0 ]] || fail "n3 exited with 0"
echo "n3 exited with code $code: $(compose logs --no-log-prefix keel3 2>&1 | tail -n 1)"

say "starting n3 on its own data directory again, with its cluster id pinned"
compose up -d --no-deps --wait keel3 >"$work/restore.log" 2>&1 ||
  { cat "$work/restore.log"; fail "n3 did not restart on its own directory"; }
wait_caught_up 8083
value=$(get 8083 "/v1/kv/identity-check?consistency=stale")
[[ $value == kept ]] || fail "n3 did not catch up with the write it missed"
show

say "PASS: certificates, CA and cluster secret rotated under load with no failed write and none lost; a node from another cluster was refused at the handshake and at startup"
