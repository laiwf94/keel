#!/usr/bin/env bash
# Runs the rolling upgrade procedure in docs/UPGRADES.md against a real cluster of the previous
# release under load, and fails if any of its commands fails or if the cluster is not in the state
# the guide says after each step.
#
#   1. Builds this release's jar and the previous release's (scripts/previous-jar.sh), starts n1
#      (--bootstrap), n2 and n3 (--join) on the previous release, and four clients that write
#      unique keys through the whole guide and record every acknowledged write.
#   2. Runs every ```sh block of docs/UPGRADES.md in order, in this shell, from a scratch
#      directory. A line "<!-- upgrade-test: NAME ARGS -->" in the guide calls the function NAME
#      below with ARGS at that point: restart and start stand in for the service manager that
#      stops a node and starts it again on a release, and the expect_ functions check the state
#      the guide describes at that point.
#   3. Stops the clients: no write may have failed, and every acknowledged write must read back.
#   4. Produces each failure listed under "When something goes wrong" and checks its message.
#
# Needs java 21, curl and git, and ports 7001-7004 and 8081-8084 free. KEEP=1 keeps the scratch
# directory. On failure the end of every node's log is printed.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
guide=$repo/docs/UPGRADES.md
jar=$repo/build/libs/keel-0.1.0.jar
work=$(mktemp -d)
logs=$work/logs
declare -A pids=() modes=() releases=()
load_pid=

say() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
  local code=$?
  [[ -n $load_pid ]] && kill -9 "$load_pid" 2>/dev/null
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

num() { grep -o "\"$1\":[0-9]*" <<<"$2" | head -n 1 | cut -d: -f2; }
http_of() { echo "127.0.0.1:808${1#n}"; }
peer_of() { echo "127.0.0.1:700${1#n}"; }
status_of() { curl -sf -m 2 "http://$(http_of "$1")/v1/status"; }
metrics_of() { curl -sf -m 2 "http://$(http_of "$1")/metrics"; }

# The guide's keel: this release's command line.
keel() { java -jar "$jar" "$@"; }

# start ID previous|new [FLAGS...]: starts the node on that release in the background, with its
# output appended to logs/ID.log, and returns once it answers /healthz. The node's first start
# decides --bootstrap or --join, and every later start gives it again, as a service unit would.
# FLAGS are added to this start only.
start() {
  local id=$1 which=$2
  shift 2
  [[ -z ${pids[$id]:-} ]] || fail "$id is already running"
  local j=$jar
  [[ $which == previous ]] && j=$previous_jar
  [[ $which == previous || $which == new ]] || fail "no release $which"
  printf '\n-- starting %s on the %s release %s\n' "$id" "$which" "$*" >>"$logs/$id.log"
  # shellcheck disable=SC2086 # the mode is two words at most, neither with a space
  java -Xmx256m -jar "$j" server --id "$id" --data "data/$id" --peer-bind "$(peer_of "$id")" \
    --http-bind "$(http_of "$id")" --secret-file secrets/cluster-secret ${modes[$id]} "$@" \
    >>"$logs/$id.log" 2>&1 &
  pids[$id]=$!
  releases[$id]=$which
  for _ in $(seq 300); do
    if curl -sf -m 1 -o /dev/null "http://$(http_of "$id")/healthz"; then
      echo "(started $id on the $which release${*:+ with $*})"
      return 0
    fi
    kill -0 "${pids[$id]}" 2>/dev/null || fail "$id exited at startup: $(tail -n 5 "$logs/$id.log")"
    sleep 0.1
  done
  fail "$id did not answer /healthz within 30 s"
}

# stop ID: SIGTERM, as a service manager stops a node, and wait for it to exit.
stop() {
  local id=$1
  [[ -n ${pids[$id]:-} ]] || fail "$id is not running"
  kill -TERM "${pids[$id]}"
  for _ in $(seq 300); do
    kill -0 "${pids[$id]}" 2>/dev/null || break
    sleep 0.1
  done
  kill -0 "${pids[$id]}" 2>/dev/null && fail "$id did not exit within 30 s of SIGTERM"
  wait "${pids[$id]}" 2>/dev/null || true
  unset "pids[$id]"
  echo "(stopped $id)"
}

# restart ID previous|new [FLAGS...]: stop, then start on that release. Starting this release on a
# directory of the previous one must upgrade its state file on open.
restart() {
  local id=$1
  stop "$id"
  start "$@"
  if [[ $2 == new ]]; then
    head -c 4 "data/$id/state" | grep -q KSTA || fail "$id's state file was not upgraded on open"
  fi
  caught_up "$id"
  progress
}

leader() {
  local s
  for id in n1 n2 n3; do
    s=$(status_of "$id" 2>/dev/null) || continue
    if grep -q '"role":"leader"' <<<"$s"; then
      echo "$id"
      return 0
    fi
  done
  return 1
}

# Waits until ID has applied everything the leader had committed when the wait began.
caught_up() {
  local id=$1 l commit="" s=""
  for _ in $(seq 300); do
    if l=$(leader) && commit=$(num commit_index "$(status_of "$l")") && [[ -n $commit ]]; then
      break
    fi
    sleep 0.1
  done
  [[ -n $commit ]] || fail "no leader to catch up with"
  for _ in $(seq 300); do
    s=$(status_of "$id" 2>/dev/null) || true
    [[ $(num applied_index "$s") -ge $commit ]] && return 0
    sleep 0.1
  done
  fail "$id did not apply up to $commit within 30 s: $s"
}

# Waits until the clients have had more writes acknowledged, so the cluster is taking writes.
progress() {
  local before after
  before=$(wc -l <"$work/acked.log")
  for _ in $(seq 100); do
    sleep 0.1
    after=$(wc -l <"$work/acked.log")
    [[ $after -gt $((before + 20)) ]] && return 0
  done
  fail "no writes acknowledged in 10 s ($before before, $after now)"
}

# expect_protocol ID V PEER...: ID's connection to each PEER negotiated protocol version V.
expect_protocol() {
  local id=$1 want=$2 m="" ok
  shift 2
  for _ in $(seq 200); do
    m=$(metrics_of "$id" 2>/dev/null) || true
    ok=1
    for peer in "$@"; do
      grep -qx "keel_peer_protocol_version{peer=\"$peer\"} $want" <<<"$m" || ok=0
    done
    [[ $ok == 1 ]] && return 0
    sleep 0.1
  done
  fail "$id does not speak protocol version $want to $*: $(grep keel_peer_protocol_version <<<"$m")"
}

# expect_feature V: every node of this release reports cluster feature version V, once the leader
# has had time for three checks of its feature gate.
expect_feature() {
  local want=$1 id got
  sleep 1.6
  for _ in $(seq 100); do
    got=1
    for id in n1 n2 n3; do
      [[ ${releases[$id]} == new ]] || continue
      [[ $(num feature_version "$(status_of "$id")") == "$want" ]] || got=0
    done
    [[ $got == 1 ]] && return 0
    sleep 0.1
  done
  for id in n1 n2 n3; do
    [[ ${releases[$id]} == new ]] && echo "$id: $(status_of "$id")" >&2
  done
  fail "the cluster feature version is not $want"
}

# expect_voters ID...: the members are exactly these ids, all voters.
expect_voters() {
  local m="" want=$#
  for _ in $(seq 120); do
    m=$(keel members 2>/dev/null) || true
    if [[ $(grep -o '"voter":true' <<<"$m" | wc -l) -eq $want &&
      $(grep -o '"id":' <<<"$m" | wc -l) -eq $want ]]; then
      for id in "$@"; do grep -q "\"id\":\"$id\"" <<<"$m" || continue 2; done
      return 0
    fi
    sleep 0.5
  done
  fail "the members are not $*, all voters: $m"
}

# expect_leader ID
expect_leader() {
  for _ in $(seq 100); do
    [[ $(leader || true) == "$1" ]] && return 0
    sleep 0.1
  done
  fail "$1 is not the leader; $(leader || echo nobody) is"
}

# Runs a node start that must fail: keel server on RELEASE with ARGS must exit non-zero and print
# MESSAGE.
must_fail_start() {
  local release=$1 message=$2 j=$jar code=0
  shift 2
  [[ $release == previous ]] && j=$previous_jar
  timeout 60 java -jar "$j" server "$@" >"$work/out.txt" 2>&1 || code=$?
  [[ $code != 0 && $code != 124 ]] || fail "keel server $* exited $code: $(tail -n 5 "$work/out.txt")"
  grep -qF -- "$message" "$work/out.txt" ||
    fail "keel server $* did not say '$message': $(tail -n 5 "$work/out.txt")"
  printf 'exit %s: %s\n' "$code" "$message"
}

# Starts ID, a new server, on RELEASE with --join and ARGS; the cluster must turn it away with
# MESSAGE, which it logs as join_refused, and leave it out of the members.
must_refuse_join() {
  local id=$1 release=$2 message=$3 j=$jar pid
  shift 3
  [[ $release == previous ]] && j=$previous_jar
  java -jar "$j" server --id "$id" --data "data/$id" --peer-bind "$(peer_of "$id")" \
    --http-bind "$(http_of "$id")" --secret-file secrets/cluster-secret \
    --join http://127.0.0.1:8081 "$@" >"$work/out.txt" 2>&1 &
  pid=$!
  for _ in $(seq 300); do
    grep -q join_refused "$work/out.txt" && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  grep join_refused "$work/out.txt" | grep -qF -- "$message" ||
    fail "$id on the $release release was not refused with '$message': $(tail -n 5 "$work/out.txt")"
  keel members | grep -q "\"id\":\"$id\"" && fail "$id was added: $(keel members)"
  printf 'join_refused: %s\n' "$message"
}

for port in 7001 7002 7003 7004 8081 8082 8083 8084; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    fail "port $port is in use"
  fi
done

say "building this release's jar"
(cd "$repo" && ./gradlew -q jar)
[[ -f $jar ]] || fail "no $jar"
previous_jar=$("$repo/scripts/previous-jar.sh") || fail "no jar of the previous release"
cmp -s "$jar" "$previous_jar" && fail "the previous release's jar is this release's"
echo "previous release: $previous_jar"

# The guide's commands and its hooks, as one script. Each block is echoed before it runs.
script=$work/guide.sh
hook='^<!-- upgrade-test: [a-z_]+( [a-z0-9-]+)* -->$'
awk -v q="'" -v hook="$hook" '
  /^```sh[ \t]*$/ {
    if (inblock) exit 2
    inblock = 1
    n++
    buf = ""
    next
  }
  /^```[ \t]*$/ && inblock {
    inblock = 0
    printf "printf %s\\n== guide block %d\\n%s\n", q, n, q
    printf "cat <<%sGUIDE_BLOCK%s\n%sGUIDE_BLOCK\n%s", q, q, buf, buf
    next
  }
  inblock { buf = buf $0 "\n"; next }
  $0 ~ hook {
    line = $0
    sub(/^<!-- upgrade-test: /, "", line)
    sub(/ -->$/, "", line)
    print line
  }
  END { if (inblock) exit 3 }
' "$guide" >"$script" || fail "docs/UPGRADES.md has an unclosed sh block"
blocks=$(grep -c "^printf '.n== guide block" "$script")
[[ $blocks -ge 8 ]] || fail "only $blocks sh blocks found in docs/UPGRADES.md"
hooks=$(grep -cE "$hook" "$guide")
[[ $hooks -ge 10 ]] || fail "only $hooks upgrade-test hooks found in docs/UPGRADES.md"
for name in $(grep -E "$hook" "$guide" | awk '{ print $3 }'); do
  declare -F "$name" >/dev/null || fail "the guide calls $name, which this script does not define"
done
if grep '<!-- upgrade-test' "$guide" | grep -vE "$hook" >&2; then
  fail "docs/UPGRADES.md has an upgrade-test hook this script cannot read"
fi

cd "$work"
mkdir -p logs secrets data backups
secret() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
secret >secrets/cluster-secret
secret >secrets/admin-token
export KEEL_ADMIN_TOKEN
KEEL_ADMIN_TOKEN=$(cat secrets/admin-token)
export KEEL_ENDPOINTS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083

say "starting the previous release: n1 with --bootstrap, n2 and n3 with --join"
modes[n1]=--bootstrap
modes[n2]="--join http://127.0.0.1:8081"
modes[n3]="--join http://127.0.0.1:8081"
start n1 previous
start n2 previous
start n3 previous
expect_voters n1 n2 n3
expect_leader n1
status_of n1 | grep -q '"feature_version"' && fail "the previous release reports a feature version"

say "writing with 4 clients until the guide is done"
touch acked.log
java -jar "$jar" load --duration 30m --clients 4 --prefix guide --out acked.log --stop-file load.stop \
  >load.txt 2>&1 &
load_pid=$!
progress

say "running the $blocks sh blocks of docs/UPGRADES.md"
# shellcheck disable=SC1090
source "$script"

say "(upgrade-test) every node runs this release and the cluster is at feature version 2"
for id in n1 n2 n3; do
  [[ ${releases[$id]} == new ]] || fail "$id runs the ${releases[$id]} release after the guide"
done
expect_voters n1 n2 n3
expect_feature 2

say "(upgrade-test) stopping the clients and checking every write"
touch load.stop
wait "$load_pid" || fail "keel load failed: $(tail -n 3 load.txt)"
load_pid=
tail -n 1 load.txt
read -r acked unknown errors < <(sed -nE \
  's/^load done: acked=([0-9]+) unknown=([0-9]+) errors=([0-9]+)$/\1 \2 \3/p' load.txt)
[[ -n ${acked:-} ]] || fail "no summary from keel load: $(tail -n 3 load.txt)"
[[ $errors == 0 ]] || fail "$errors writes failed during the upgrade"
[[ $acked -gt 1000 ]] || fail "only $acked writes acknowledged"
keel verify --in acked.log | tee verify.txt
grep -qx "verify: checked=$acked present=$acked lost=0" verify.txt ||
  fail "acknowledged writes were lost"
for id in n1 n2 n3; do caught_up "$id"; done
keys=()
for id in n1 n2 n3; do
  keys+=("$(keel scan --keys-only --consistency stale --prefix guide- \
    --endpoints "http://$(http_of "$id")" | wc -l)")
done
[[ ${keys[0]} == "${keys[1]}" && ${keys[1]} == "${keys[2]}" ]] ||
  fail "the nodes hold different keys: n1 ${keys[0]}, n2 ${keys[1]}, n3 ${keys[2]}"

say "(upgrade-test) every failure under 'When something goes wrong' gives its message"
# n3 is stopped for these, so no second node with its id ever runs. The first two run on copies of
# its directory, since a refused start must leave the directory as it was.
stop n3
cp -r data/n3 data/copy-old
cp -r data/n3 data/copy-new
must_fail_start previous "data/copy-old/state is truncated" --id n3 --data data/copy-old \
  --peer-bind 127.0.0.1:7003 --http-bind 127.0.0.1:8083 --secret-file secrets/cluster-secret \
  --join http://127.0.0.1:8081
# The state file of a release newer than this one: format version 2.
printf '\x00\x00\x00\x02' | dd of=data/copy-new/state bs=1 seek=4 conv=notrunc status=none
must_fail_start new \
  "data/copy-new/state is in state format version 2, which a newer keel wrote; this release reads versions up to 1" \
  --id n3 --data data/copy-new --peer-bind 127.0.0.1:7003 --http-bind 127.0.0.1:8083 \
  --secret-file secrets/cluster-secret --join http://127.0.0.1:8081
cmp -s data/n3/state data/copy-old/state || fail "a refused start changed data/copy-old/state"
# A hold added once the cluster is past it: n3 itself, restarted with --max-feature-version 1.
must_fail_start new \
  "the cluster is at feature version 2 and this release supports versions up to 1" \
  --id n3 --data data/n3 --peer-bind 127.0.0.1:7003 --http-bind 127.0.0.1:8083 \
  --secret-file secrets/cluster-secret --join http://127.0.0.1:8081 --max-feature-version 1
start n3 new
caught_up n3
# A server of the previous release may not join once the cluster is past feature version 1.
must_refuse_join n4 previous \
  "the cluster is at feature version 2 and n4 supports versions up to 1; start it with a release that supports version 2"
expect_voters n1 n2 n3

say "PASS: the guide upgraded three nodes, rolled one back and upgraded it again under load; $acked acknowledged writes, $unknown with an unknown outcome, none failed or lost"
