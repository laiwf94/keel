#!/usr/bin/env bash
# Runs the backup, verify and restore runbook in docs/OPERATIONS.md against a real cluster, and
# fails if any of its commands fails or if the cluster it restores is not what the runbook says.
#
#   1. Builds the jar and starts a three-node cluster on 127.0.0.1 (n1 with --bootstrap, n2 and n3
#      with --join), then writes to it for a few seconds and records every acknowledged write.
#   2. Runs every ```sh block of docs/OPERATIONS.md in order, in this shell, from a scratch
#      directory. A line "<!-- runbook-test: NAME -->" in the runbook calls the function NAME
#      below at that point; lose_old_cluster kills the three nodes and deletes their data, so the
#      restore cannot lean on them.
#   3. Checks the restored cluster: three voters r1 to r3 under the new cluster id, as many keys as
#      the backup holds, every write acknowledged before the backup, and the write made after it.
#   4. Produces each failure listed under "When a check fails" and checks its message.
#
# Needs java 21, curl and openssl, and ports 7001-7003, 8081-8083, 7101-7103 and 8181-8183 free.
# KEEP=1 keeps the scratch directory. On failure the end of every node's log is printed.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
runbook=$repo/docs/OPERATIONS.md
jar=$repo/build/libs/keel-0.1.0.jar
work=$(mktemp -d)
logs=$work/logs
declare -A pids=()

say() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
  local code=$?
  for id in "${!pids[@]}"; do kill -9 "${pids[$id]}" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [[ $code != 0 ]]; then
    for f in "$logs"/*.log; do
      [[ -f $f ]] || continue
      printf '\n-- last lines of %s\n' "$(basename "$f")" >&2
      tail -n 20 "$f" >&2
    done
  fi
  if [[ ${KEEP:-} == 1 ]]; then echo "kept $work"; else rm -rf "$work"; fi
  exit "$code"
}
trap cleanup EXIT

# The value of --NAME among the arguments, or nothing.
flag() {
  local name=$1
  shift
  while [[ $# -gt 0 ]]; do
    if [[ $1 == "--$name" && $# -gt 1 ]]; then
      echo "$2"
      return 0
    fi
    shift
  done
  return 0
}

# The runbook's keel: java -jar on the built jar. "keel server" starts the node in the background
# with its output in logs/ID.log and returns once it answers /healthz, as a service manager would.
keel() {
  if [[ ${1:-} != server ]]; then
    java -jar "$jar" "$@"
    return
  fi
  local id http
  id=$(flag id "$@")
  http=$(flag http-bind "$@")
  [[ -n $id && -n $http ]] || fail "keel server needs --id and --http-bind here: $*"
  [[ -z ${pids[$id]:-} ]] || fail "$id is already running"
  java -jar "$jar" "$@" >"$logs/$id.log" 2>&1 &
  pids[$id]=$!
  for _ in $(seq 300); do
    if curl -sf -m 1 -o /dev/null "http://$http/healthz"; then
      echo "(started $id, pid ${pids[$id]}, log logs/$id.log)"
      return 0
    fi
    kill -0 "${pids[$id]}" 2>/dev/null || fail "$id exited at startup: $(tail -n 5 "$logs/$id.log")"
    sleep 0.1
  done
  fail "$id did not answer /healthz on $http within 30 s"
}

# Number of voters in "keel members" output.
voters() { grep -o '"voter":true' <<<"$1" | wc -l; }

wait_voters() {
  local want=$1 out=""
  for _ in $(seq 120); do
    out=$(keel members 2>/dev/null || true)
    [[ $(voters "$out") -eq $want ]] && return 0
    sleep 0.5
  done
  fail "expected $want voters, last saw: $out"
}

lose_old_cluster() {
  say "(runbook-test) losing the old cluster: SIGKILL n1, n2 and n3 and delete their data"
  for id in n1 n2 n3; do
    kill -9 "${pids[$id]}"
    wait "${pids[$id]}" 2>/dev/null || true
    unset "pids[$id]"
  done
  rm -rf data/n1 data/n2 data/n3
  if curl -s -m 1 -o /dev/null http://127.0.0.1:8081/healthz; then
    fail "n1 still answers"
  fi
}

# Runs a command that must fail with exit code $1 and print $2 on stderr.
must_fail() {
  local want=$1 message=$2 code=0
  shift 2
  keel "$@" >"$work/out.txt" 2>"$work/err.txt" || code=$?
  [[ $code == "$want" ]] || fail "keel $* exited $code, not $want: $(cat "$work/err.txt")"
  grep -qF -- "$message" "$work/err.txt" ||
    fail "keel $* did not say '$message': $(cat "$work/err.txt")"
  printf 'exit %s: %s\n' "$code" "$(grep -m 1 "^keel:" "$work/err.txt")"
}

for port in 7001 7002 7003 8081 8082 8083 7101 7102 7103 8181 8182 8183; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    fail "port $port is in use"
  fi
done

say "building the jar"
(cd "$repo" && ./gradlew -q jar)
[[ -f $jar ]] || fail "no $jar"

# The runbook's commands and its hooks, as one script. Each block is echoed before it runs.
script=$work/runbook.sh
awk -v q="'" '
  /^```sh[ \t]*$/ {
    if (inblock) exit 2
    inblock = 1
    n++
    buf = ""
    next
  }
  /^```[ \t]*$/ && inblock {
    inblock = 0
    printf "printf %s\\n== runbook block %d\\n%s\n", q, n, q
    printf "cat <<%sRUNBOOK_BLOCK%s\n%sRUNBOOK_BLOCK\n%s", q, q, buf, buf
    next
  }
  inblock { buf = buf $0 "\n"; next }
  /^<!-- runbook-test: [a-z_]+ -->$/ { print $3 }
  END { if (inblock) exit 3 }
' "$runbook" >"$script" || fail "docs/OPERATIONS.md has an unclosed sh block"
blocks=$(grep -c "^printf '.n== runbook block" "$script")
[[ $blocks -ge 8 ]] || fail "only $blocks sh blocks found in docs/OPERATIONS.md"
for hook in $(awk '/^<!-- runbook-test: [a-z_]+ -->$/ { print $3 }' "$runbook"); do
  declare -F "$hook" >/dev/null || fail "the runbook calls $hook, which this script does not define"
done

cd "$work"
mkdir -p logs secrets data
openssl rand -hex 24 >secrets/admin-token
openssl rand -hex 24 >secrets/cluster-secret
export KEEL_ADMIN_TOKEN
KEEL_ADMIN_TOKEN=$(cat secrets/admin-token)

say "starting the cluster to back up: n1 with --bootstrap, n2 and n3 with --join"
keel server --id n1 --bootstrap --data data/n1 --peer-bind 127.0.0.1:7001 \
  --http-bind 127.0.0.1:8081 --secret-file secrets/cluster-secret
keel server --id n2 --join http://127.0.0.1:8081 --data data/n2 --peer-bind 127.0.0.1:7002 \
  --http-bind 127.0.0.1:8082 --secret-file secrets/cluster-secret
keel server --id n3 --join http://127.0.0.1:8081 --data data/n3 --peer-bind 127.0.0.1:7003 \
  --http-bind 127.0.0.1:8083 --secret-file secrets/cluster-secret
export KEEL_ENDPOINTS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
wait_voters 3
old_id=$(keel status | sed -nE 's/.*"cluster_id":"([^"]*)".*/\1/p')
[[ -n $old_id ]] || fail "no cluster id"

say "writing for 3 s with 4 clients, recording every acknowledged write"
keel load --duration 3s --clients 4 --prefix runbook --out "$work/acked.log" | tee "$work/load.txt"
acked=$(sed -nE 's/^load done: acked=([0-9]+) .*/\1/p' "$work/load.txt")
[[ ${acked:-0} -gt 100 ]] || fail "only ${acked:-0} writes acknowledged"

say "running the $blocks sh blocks of docs/OPERATIONS.md"
# shellcheck disable=SC1090
source "$script"

say "(runbook-test) checking the restored cluster"
export KEEL_ENDPOINTS=http://127.0.0.1:8181,http://127.0.0.1:8182,http://127.0.0.1:8183
members=$(keel members)
[[ $(voters "$members") -eq 3 ]] || fail "the restored cluster does not have three voters: $members"
for id in r1 r2 r3; do
  grep -q "\"id\":\"$id\"" <<<"$members" || fail "$id is not a member: $members"
done
grep -q '"id":"n[123]"' <<<"$members" && fail "an old member is in the restored cluster: $members"
for port in 8181 8182 8183; do
  s=$(keel status --endpoints "http://127.0.0.1:$port")
  grep -q '"cluster_id":"keel-restored-1"' <<<"$s" || fail "127.0.0.1:$port: $s"
done
[[ $old_id != keel-restored-1 ]] || fail "the old cluster had the new id"
in_backup=$(sed -nE 's/^holds ([0-9]+) keys.*/\1/p' "$backup.check")
now=$(keel scan --keys-only | wc -l)
[[ $now -eq $((in_backup + 1)) ]] ||
  fail "the restored cluster has $now keys, not the backup's $in_backup plus restored-at"
keel get restored-at >/dev/null
keel verify --in "$work/acked.log" | tee "$work/verify.txt"
grep -qE "^verify: checked=$acked present=$acked lost=0$" "$work/verify.txt" ||
  fail "the restored cluster lost acknowledged writes"
cmp "$backup" "offsite/$(basename "$backup")"

say "(runbook-test) every failure under 'When a check fails' gives its message"
size=$(wc -c <"$backup")
head -c $((size / 2)) "$backup" >backups/cut.backup
must_fail 1 "refusing backups/cut.backup: truncated input" check-backup backups/cut.backup
cp "$backup" backups/flipped.backup
printf '\x00' | dd of=backups/flipped.backup bs=1 seek=$((size - 40)) conv=notrunc status=none
cmp -s "$backup" backups/flipped.backup && printf '\xff' |
  dd of=backups/flipped.backup bs=1 seek=$((size - 40)) conv=notrunc status=none
must_fail 1 "refusing backups/flipped.backup: " check-backup backups/flipped.backup
other=$(printf '%064d' 0)
must_fail 1 "refusing $backup: its SHA-256 is $sha, not the expected $other" \
  check-backup "$backup" --sha256 "$other"
sleep 2
must_fail 1 "ago, more than --max-age 1s" check-backup "$backup" --max-age 1s
must_fail 1 "$backup already exists; a backup never replaces a file" backup "$backup"
must_fail 1 "data/r1 is not empty; a restore writes a new data directory and replaces nothing" \
  restore "$backup" --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1
must_fail 1 "the restored cluster needs a new id, not the backed-up cluster's $old_id" \
  restore "$backup" --id r4 --members r4@127.0.0.1:7104@127.0.0.1:8184 --data data/r4 \
  --cluster-id "$old_id"
[[ ! -e data/r4 ]] || fail "a refused restore left data/r4 behind"
must_fail 2 "usage: keel" check-backup

say "PASS: the runbook backed up, checked and restored $acked acknowledged writes into a new three-node cluster"
