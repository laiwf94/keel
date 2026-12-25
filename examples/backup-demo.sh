#!/usr/bin/env bash
# Backup and restore demo on the docker compose cluster. It checks its own results and exits
# non-zero if any check fails.
#
#   1. Starts three nodes and loads them: 4 clients write unique keys and record every write the
#      cluster acknowledges, with its version, which is the log index of the write.
#   2. Takes a backup with "docker compose run admin backup" while the writes go on, then checks it
#      with check-backup. The backup lands in the keel-backups volume, outside the cluster's
#      project.
#   3. Destroys the cluster: "docker compose down -v" removes the three nodes and their volumes.
#   4. Restores the backup into r1 of a new cluster (docker-compose.restore.yml), starts r1, and
#      grows it to three voters by joining r2 and r3.
#   5. Reads back every acknowledged write from the restored cluster. It must hold exactly the
#      writes at or below the backup's index, at those versions and values, and none above it, on
#      every node, plus a write acknowledged before the backup started. It must then take writes.
#
# BUILD=0 uses an existing keel:local image instead of building one.
set -euo pipefail
cd "$(dirname "$0")/.."

jar=build/libs/keel-0.1.0.jar
export KEEL_CLUSTER_SECRET=${KEEL_CLUSTER_SECRET:-$(openssl rand -hex 24)}
export KEEL_RESTORED_SECRET=${KEEL_RESTORED_SECRET:-$(openssl rand -hex 24)}
export KEEL_ADMIN_TOKEN=${KEEL_ADMIN_TOKEN:-$(openssl rand -hex 24)}
export KEEL_RESTORED_CLUSTER_ID=keel-restored-1
old_endpoints=http://localhost:8081,http://localhost:8082,http://localhost:8083
new_endpoints=http://localhost:8181,http://localhost:8182,http://localhost:8183
export KEEL_ENDPOINTS=$old_endpoints
work=$(mktemp -d)
load_pid=""

old() { docker compose --progress quiet "$@"; }
new() { docker compose --progress quiet -f docker-compose.restore.yml "$@"; }

cleanup() {
  [[ -n $load_pid ]] && kill "$load_pid" 2>/dev/null || true
  old --profile admin down -v >/dev/null 2>&1 || true
  new --profile restore down -v >/dev/null 2>&1 || true
  docker volume rm keel-backups >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

say() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
keel() { java -jar "$jar" "$@"; }

wait_for() {
  local what=$1 tries=$2
  shift 2
  for _ in $(seq 1 "$tries"); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  fail "timed out waiting for $what"
}

# A field of a JSON object on one line, taken from its first occurrence, which in /v1/status is the
# node's own and not a member's.
field() { sed -nE "s/^[^\[]*\"$1\":\"?([^\",]*)\"?[,}].*/\1/p" <<<"$2"; }

# One line per node: id role term leader applied cluster, from each node's own /v1/status.
show() {
  printf '%-4s %-9s %-5s %-7s %-8s %s\n' node role term leader applied cluster
  local s
  for p in "$@"; do
    if s=$(curl -sf -m 2 "http://localhost:$p/v1/status"); then
      printf '%-4s %-9s %-5s %-7s %-8s %s\n' "$(field id "$s")" "$(field role "$s")" \
        "$(field term "$s")" "$(field leader "$s")" "$(field applied_index "$s")" \
        "$(field cluster_id "$s")"
    else
      printf 'localhost:%s (down)\n' "$p"
    fi
  done
}

has_leader() { keel status --timeout 1s --retry-for 1s 2>/dev/null | grep -q '"leader":"'; }
voters() { keel members 2>/dev/null | grep -o '"voter":true' | wc -l; }
three_voters() { [[ $(voters) -eq 3 ]]; }

say "building the client and starting three nodes"
./gradlew -q jar
if [[ ${BUILD:-1} != 0 ]]; then
  docker compose build keel1 >"$work/build.log" 2>&1 || { cat "$work/build.log"; fail "the image did not build"; }
fi
docker volume rm keel-backups >/dev/null 2>&1 || true
docker volume create keel-backups >/dev/null
old up -d --no-build --wait >"$work/up.log" 2>&1 || { cat "$work/up.log"; fail "cluster did not start"; }
wait_for "a leader" 60 has_leader
show 8081 8082 8083
old_id=$(field cluster_id "$(keel status)")

say "loading the cluster: 4 clients write unique keys, every acknowledged write recorded"
keel load --duration 60s --clients 4 --prefix demo --out "$work/acked.log" \
  --stop-file "$work/stop" >"$work/load.out" 2>&1 &
load_pid=$!
sleep 8
before=$(keel put demo-before-backup "$old_id")
before=${before#version }
echo "acknowledged before the backup started: demo-before-backup at version $before"

say "taking a backup with the admin container while the writes go on"
backup=keel-$(date -u +%Y%m%dT%H%M%SZ).backup
old run --rm admin backup "/backups/$backup" | tee "$work/backup.txt"
index=$(sed -nE 's/.* at index ([0-9]+) term .*/\1/p' "$work/backup.txt")
sha=$(sed -nE 's/.* sha256 ([0-9a-f]{64})$/\1/p' "$work/backup.txt")
[[ -n $index && -n $sha ]] || fail "the backup did not report its index and checksum"
sleep 3
touch "$work/stop"
wait "$load_pid"
load_pid=""
tail -n 1 "$work/load.out"
read -r acked unknown errors < <(sed -nE \
  's/^load done: acked=([0-9]+) unknown=([0-9]+) errors=([0-9]+)$/\1 \2 \3/p' "$work/load.out")
[[ ${acked:-0} -gt 1000 ]] || fail "only ${acked:-0} writes were acknowledged"
[[ $before -le $index ]] || fail "the backup's index $index is below a write acknowledged before it, $before"
awk -F'\t' -v i="$index" '$2 <= i' "$work/acked.log" >"$work/in-backup.log"
awk -F'\t' -v i="$index" '$2 > i' "$work/acked.log" >"$work/after-backup.log"
in_backup=$(wc -l <"$work/in-backup.log" | tr -d ' ')
after_backup=$(wc -l <"$work/after-backup.log" | tr -d ' ')
echo "of $acked acknowledged writes, $in_backup are at or below index $index and $after_backup came after it"
[[ $in_backup -gt 500 && $after_backup -gt 100 ]] || fail "the backup should fall in the middle of the load"

say "checking the backup and its checksum with the admin container"
old run --rm admin check-backup "/backups/$backup" --sha256 "$sha" --max-age 10m | tee "$work/check.txt"
keys=$(sed -nE 's/^holds ([0-9]+) keys.*/\1/p' "$work/check.txt")
[[ -n $keys ]] || fail "check-backup did not count the keys"
# Every write the load started completed, so every key at or below the index is either one of the
# acknowledged ones or demo-before-backup. A write with an unknown outcome may add one more.
if [[ $unknown -eq 0 && $errors -eq 0 ]]; then
  [[ $keys -eq $((in_backup + 1)) ]] || fail "the backup holds $keys keys, not $in_backup + 1"
else
  [[ $keys -ge $((in_backup + 1)) ]] || fail "the backup holds $keys keys, fewer than $in_backup + 1"
fi

say "destroying the cluster: docker compose down -v removes the nodes and their volumes"
old down -v >"$work/down.log" 2>&1
if curl -s -m 1 -o /dev/null http://localhost:8081/healthz; then fail "n1 still answers"; fi
if docker volume ls -q | grep -qE '^keel_keel[123]$'; then fail "a node's volume is still there"; fi
echo "no keel_keel1..3 volumes remain; the keel-backups volume holds $(old run --rm admin \
  check-backup "/backups/$backup" --sha256 "$sha" | sed -nE 's/^holds ([0-9]+) keys.*/\1 keys/p')"

say "restoring the backup into r1 of a new cluster"
KEEL_BACKUP=$backup new run --rm restore | tee "$work/restore.txt"
grep -q "^restored $keys keys into /data/r1 for cluster $KEEL_RESTORED_CLUSTER_ID " "$work/restore.txt" ||
  fail "the restore did not write $keys keys"

say "starting r1, a cluster of one that carries on from index $index"
new up -d --wait r1 >"$work/r1.log" 2>&1 || { cat "$work/r1.log"; fail "r1 did not start"; }
export KEEL_ENDPOINTS=http://localhost:8181
wait_for "r1 to lead" 60 has_leader
show 8181
now=$(keel scan --keys-only | wc -l | tr -d ' ')
echo "backup: $keys keys, r1: $now keys"
[[ $now -eq $keys ]] || fail "r1 holds $now keys, not the backup's $keys"

say "joining r2 and r3 through r1"
new up -d --wait r2 r3 >"$work/join.log" 2>&1 || { cat "$work/join.log"; fail "r2 and r3 did not start"; }
wait_for "three voters" 120 three_voters
keel members
export KEEL_ENDPOINTS=$new_endpoints
caught_up() {
  for p in 8181 8182 8183; do
    [[ $(keel scan --keys-only --consistency stale --endpoints "http://localhost:$p" 2>/dev/null |
      wc -l) -eq $keys ]] || return 1
  done
}
wait_for "r2 and r3 to catch up" 120 caught_up
show 8181 8182 8183
for p in 8181 8182 8183; do
  s=$(keel status --endpoints "http://localhost:$p")
  [[ $(field cluster_id "$s") == "$KEEL_RESTORED_CLUSTER_ID" ]] || fail "localhost:$p: $s"
done
[[ $old_id != "$KEEL_RESTORED_CLUSTER_ID" ]] || fail "the old cluster had the new id"
echo "every node holds the backup's $keys keys under cluster id $KEEL_RESTORED_CLUSTER_ID (was $old_id)"

say "reading back the $in_backup acknowledged writes at or below index $index"
keel verify --in "$work/in-backup.log" | tee "$work/verify.txt"
grep -qE "^verify: checked=$in_backup present=$in_backup lost=0$" "$work/verify.txt" ||
  fail "the restored cluster lost acknowledged writes"
got=$(keel get demo-before-backup)
[[ $got == "$old_id" ]] || fail "demo-before-backup is \"$got\""
echo "demo-before-backup, acknowledged before the backup started, is present"
# Keys in the restored cluster that no acknowledged write accounts for: at most the writes whose
# outcome the load never learned.
awk -F'\t' '{ print $1 }' "$work/in-backup.log" | sort >"$work/acked.keys"
keel scan --keys-only --prefix demo- | grep -vx demo-before-backup | sort >"$work/restored.keys"
missing=$(comm -13 "$work/acked.keys" "$work/restored.keys" | wc -l | tr -d ' ')
code=0
keel verify --in "$work/after-backup.log" >"$work/after.txt" || code=$?
present=$(sed -nE 's/^verify: checked=[0-9]+ present=([0-9]+) .*/\1/p' "$work/after.txt")
echo "of the $after_backup writes acknowledged after index $index, $present are present"
[[ $code == 1 && $present == 0 ]] || fail "writes after the backup's index are in the restored cluster"
[[ $missing -le $unknown ]] ||
  fail "the restored cluster holds $missing keys that no acknowledged write explains"

say "writing to the restored cluster"
keel put restored-at "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
wait_for "the write to reach every node" 60 bash -c "
  for p in 8181 8182 8183; do
    curl -sf -m 2 \"localhost:\$p/v1/kv/restored-at?consistency=stale\" >/dev/null || exit 1
  done"
show 8181 8182 8183

say "PASS: a backup taken under load restored into a new three-node cluster with exactly the $in_backup acknowledged writes at or below index $index, on every node, and none after it"
