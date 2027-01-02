#!/usr/bin/env bash
# Rolling upgrade drill: a three-node cluster of the previous release is upgraded to this one, one
# node at a time, while clients write to it, and must lose no acknowledged write.
#
#   1. Builds this release's jar, and the previous release's from git (PREVIOUS_REF, by default the
#      last commit of week 7, the release before versioned wire and disk formats), unless
#      PREVIOUS_JAR names a jar to use instead; see scripts/previous-jar.sh, which keeps a built jar
#      in build/upgrade-drill/.
#   2. Starts n1 (--bootstrap), n2 and n3 (--join) on the previous release, and four clients that
#      write unique keys through the whole drill and record every acknowledged write.
#   3. Stops n3 with SIGTERM and starts this release on its data directory, so the cluster runs
#      mixed: it must upgrade the state file on open, catch up, and speak protocol version 3 to
#      both old peers. Leadership then moves to n3, so the new release leads old followers, and
#      the cluster feature version must stay at 1 while any node is old.
#   4. Upgrades n2, so n2 and n3 speak the newest protocol version to each other and 3 to n1.
#   5. Rolls n3 back to the previous release, as docs/UPGRADES.md describes: leadership moves to
#      n2, n3 is removed and stopped, the previous release must refuse its upgraded directory in
#      place and leave it as it was, and n3 joins again empty on the previous release. It must
#      catch up and become a voter, speak protocol version 3 to n2, and then lead n1 and n2 while
#      the feature version stays at 1. Then n3 is upgraded again in place.
#   6. Moves leadership away from n1 and upgrades it. Once every node runs this release,
#      connections between them must negotiate the newest protocol version and the leader must
#      raise the cluster feature version to this release's.
#   7. Stops the clients. No write may have failed, every acknowledged write must read back with
#      its value, and every node must hold the same keys.
#
# Needs java 21, curl and git, and ports 7201-7203 and 8281-8283 free. KEEP=1 keeps the scratch
# directory. On failure the end of every node's log is printed.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
jar=$repo/build/libs/keel-0.1.0.jar
work=$(mktemp -d)
logs=$work/logs
declare -A pids=() modes=()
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
http_of() { echo "127.0.0.1:828${1#n}"; }
peer_of() { echo "127.0.0.1:720${1#n}"; }

# This release's keel command line, against the whole cluster unless --endpoints says otherwise.
keel() { java -jar "$jar" "$@"; }

status_of() { curl -sf -m 2 "http://$(http_of "$1")/v1/status"; }
metrics_of() { curl -sf -m 2 "http://$(http_of "$1")/metrics"; }

# start ID previous|new [ARGS...]: runs the node in the background with its output appended to
# logs/ID.log and returns once it answers /healthz. The first start's ARGS (--bootstrap or --join)
# are kept and given again on every later start, as a service unit would.
start() {
  local id=$1 which=$2
  shift 2
  [[ -z ${pids[$id]:-} ]] || fail "$id is already running"
  if [[ $# -gt 0 ]]; then modes[$id]="$*"; fi
  # shellcheck disable=SC2086 # the mode is two words at most, neither with a space
  set -- ${modes[$id]}
  printf '\n-- starting %s on the %s release\n' "$id" "$which" >>"$logs/$id.log"
  local j=$jar
  [[ $which == previous ]] && j=$previous_jar
  java -Xmx256m -jar "$j" server --id "$id" --data "data/$id" --peer-bind "$(peer_of "$id")" \
    --http-bind "$(http_of "$id")" --secret-file secrets/cluster-secret "$@" \
    >>"$logs/$id.log" 2>&1 &
  pids[$id]=$!
  for _ in $(seq 300); do
    if curl -sf -m 1 -o /dev/null "http://$(http_of "$id")/healthz"; then
      echo "started $id on the $which release, pid ${pids[$id]}"
      return 0
    fi
    kill -0 "${pids[$id]}" 2>/dev/null || fail "$id exited at startup: $(tail -n 5 "$logs/$id.log")"
    sleep 0.1
  done
  fail "$id did not answer /healthz within 30 s"
}

# Stops a node as a service manager would: SIGTERM, and wait for it to exit.
stop() {
  local id=$1
  kill -TERM "${pids[$id]}"
  for _ in $(seq 300); do
    kill -0 "${pids[$id]}" 2>/dev/null || break
    sleep 0.1
  done
  kill -0 "${pids[$id]}" 2>/dev/null && fail "$id did not exit within 30 s of SIGTERM"
  wait "${pids[$id]}" 2>/dev/null || true
  unset "pids[$id]"
  echo "stopped $id"
}

leader() {
  local s id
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
  local id=$1 l commit s
  for _ in $(seq 300); do
    if l=$(leader) && commit=$(num commit_index "$(status_of "$l")") && [[ -n $commit ]]; then
      break
    fi
    sleep 0.1
  done
  [[ -n ${commit:-} ]] || fail "no leader to catch up with"
  for _ in $(seq 300); do
    s=$(status_of "$id" 2>/dev/null) || true
    if [[ $(num applied_index "$s") -ge $commit ]]; then
      echo "$id applied index $(num applied_index "$s"), the leader had committed $commit"
      return 0
    fi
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
    if [[ $after -gt $((before + 20)) ]]; then
      echo "writes go on: $((after - before)) more acknowledged"
      return 0
    fi
  done
  fail "no writes acknowledged in 10 s ($before before, $after now)"
}

transfer_to() {
  local to=$1
  keel transfer --to "$to" >/dev/null || fail "keel transfer --to $to failed"
  for _ in $(seq 100); do
    [[ $(leader || true) == "$to" ]] && echo "leader is now $to" && return 0
    sleep 0.1
  done
  fail "$to did not become leader"
}

# Waits until ID's /metrics shows protocol version V on its connection to each named peer.
protocol() {
  local id=$1 want=$2 m ok
  shift 2
  for _ in $(seq 200); do
    m=$(metrics_of "$id" 2>/dev/null) || true
    ok=1
    for peer in "$@"; do
      grep -qx "keel_peer_protocol_version{peer=\"$peer\"} $want" <<<"$m" || ok=0
    done
    if [[ $ok == 1 ]]; then
      echo "$id speaks protocol version $want to $*"
      return 0
    fi
    sleep 0.1
  done
  fail "$id does not speak protocol version $want to $*: $(grep keel_peer_protocol_version <<<"$m")"
}

feature_version() { num feature_version "$(status_of "$1")"; }

# expect_voters ID...: the members are exactly these ids, all voters.
expect_voters() {
  local m="" want=$# id
  for _ in $(seq 120); do
    m=$(keel members 2>/dev/null) || true
    if [[ $(grep -o '"voter":true' <<<"$m" | wc -l) -eq $want &&
      $(grep -o '"id":' <<<"$m" | wc -l) -eq $want ]]; then
      for id in "$@"; do grep -q "\"id\":\"$id\"" <<<"$m" || continue 2; done
      echo "members: $* (all voters)"
      return 0
    fi
    sleep 0.5
  done
  fail "the members are not $*, all voters: $m"
}

# Rolls a node back to the previous release the only way docs/UPGRADES.md allows: remove it, check
# that the previous release refuses its directory in place without touching it, delete the
# directory and join the node again empty on the previous release.
roll_back() {
  local id=$1 code=0 o others=()
  say "rolling $id back to the previous release"
  for o in n1 n2 n3; do [[ $o == "$id" ]] || others+=("$o"); done
  [[ $(leader || true) == "$id" ]] && fail "$id leads; hand leadership away before rolling it back"
  keel members remove "$id" >/dev/null || fail "keel members remove $id failed"
  expect_voters "${others[@]}"
  stop "$id"
  progress
  cp -r "data/$id" "data/$id.upgraded"
  # shellcheck disable=SC2086 # the mode is two words at most, neither with a space
  timeout 60 java -jar "$previous_jar" server --id "$id" --data "data/$id" \
    --peer-bind "$(peer_of "$id")" --http-bind "$(http_of "$id")" \
    --secret-file secrets/cluster-secret ${modes[$id]} >in-place.txt 2>&1 || code=$?
  [[ $code != 0 && $code != 124 ]] ||
    fail "the previous release on $id's upgraded directory exited $code: $(tail -n 5 in-place.txt)"
  grep -qF "data/$id/state is truncated" in-place.txt ||
    fail "the previous release did not refuse $id's directory: $(tail -n 5 in-place.txt)"
  diff -r "data/$id" "data/$id.upgraded" >/dev/null ||
    fail "the refused start changed $id's directory"
  echo "the previous release refuses $id's upgraded directory in place (exit $code) and leaves it as it was"
  rm -rf "data/$id" "data/$id.upgraded"
  start "$id" previous
  expect_voters n1 n2 n3
  caught_up "$id"
  head -c 4 "data/$id/state" | grep -q KSTA && fail "$id wrote a versioned state file on the previous release"
  status_of "$id" | grep -q '"feature_version"' && fail "$id is not on the previous release"
  progress
}

# Upgrades one node: stop it, start this release on its data directory, check that the state file
# was upgraded on open, and wait for it to catch up and for writes to go on.
upgrade() {
  local id=$1
  say "upgrading $id"
  head -c 4 "data/$id/state" | grep -q KSTA && fail "$id's state file has a format version already"
  stop "$id"
  start "$id" new
  head -c 4 "data/$id/state" | grep -q KSTA || fail "$id's state file was not upgraded on open"
  echo "$id's state file was upgraded to a versioned one on open"
  caught_up "$id"
  progress
}

for port in 7201 7202 7203 8281 8282 8283; do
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

cd "$work"
mkdir -p logs secrets data
secret() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
secret >secrets/cluster-secret
export KEEL_ADMIN_TOKEN
KEEL_ADMIN_TOKEN=$(secret)
export KEEL_ENDPOINTS=http://127.0.0.1:8281,http://127.0.0.1:8282,http://127.0.0.1:8283

say "starting the previous release: n1 with --bootstrap, n2 and n3 with --join"
start n1 previous --bootstrap
start n2 previous --join http://127.0.0.1:8281
start n3 previous --join http://127.0.0.1:8281
for _ in $(seq 120); do
  [[ $(keel members 2>/dev/null | grep -o '"voter":true' | wc -l) -eq 3 ]] && break
  sleep 0.5
done
[[ $(keel members | grep -o '"voter":true' | wc -l) -eq 3 ]] || fail "no three voters: $(keel members)"
status_of n1 | grep -q '"feature_version"' && fail "the previous release reports a feature version"

say "writing with 4 clients until the drill ends"
touch acked.log
# java itself, not the keel function, so that $! is the process the cleanup kills.
java -jar "$jar" load --duration 30m --clients 4 --prefix drill --out acked.log --stop-file load.stop \
  >load.txt 2>&1 &
load_pid=$!
progress

upgrade n3
say "mixed: n3 on this release, n1 and n2 on the previous one"
protocol n3 3 "$(leader)"
[[ $(feature_version n3) == 1 ]] || fail "feature version $(feature_version n3) with old members"
transfer_to n3
protocol n3 3 n1 n2
progress
# Three checks of the feature gate pass with old followers; the cluster must stay at 1.
sleep 1.6
[[ $(feature_version n3) == 1 ]] || fail "a new leader raised the feature version over old followers"
echo "the new leader keeps feature version 1 over old followers"

upgrade n2
protocol n3 5 n2
protocol n3 3 n1
[[ $(feature_version n3) == 1 ]] || fail "feature version raised while n1 is old"

# n3, the first node upgraded and the leader, goes back to the previous release and forward again.
transfer_to n2
roll_back n3
protocol n2 3 n3
protocol n2 3 n1
[[ $(feature_version n2) == 1 ]] || fail "feature version $(feature_version n2) after the rollback"
transfer_to n3
say "n3, rolled back to the previous release, leads old n1 and new n2"
progress
sleep 1.6
[[ $(feature_version n2) == 1 ]] || fail "feature version raised under a leader of the previous release"
echo "the cluster stays at feature version 1 under the rolled-back leader"
transfer_to n2
upgrade n3
protocol n2 5 n3
protocol n2 3 n1
[[ $(feature_version n3) == 1 ]] || fail "feature version raised while n1 is old"

[[ $(leader || true) == n1 ]] && transfer_to n2
upgrade n1
say "every node on this release"
l=$(leader)
others=()
for id in n1 n2 n3; do [[ $id == "$l" ]] || others+=("$id"); done
protocol "$l" 5 "${others[@]}"
for _ in $(seq 100); do
  [[ $(feature_version n1) == 2 && $(feature_version n2) == 2 && $(feature_version n3) == 2 ]] && break
  sleep 0.1
done
for id in n1 n2 n3; do
  [[ $(feature_version "$id") == 2 ]] || fail "$id has feature version $(feature_version "$id"), not 2"
done
echo "the leader raised the cluster feature version to 2"
progress

say "stopping the clients and checking every write"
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
  keys+=("$(keel scan --keys-only --consistency stale --prefix drill- \
    --endpoints "http://$(http_of "$id")" | wc -l)")
done
[[ ${keys[0]} == "${keys[1]}" && ${keys[1]} == "${keys[2]}" ]] ||
  fail "the nodes hold different keys: n1 ${keys[0]}, n2 ${keys[1]}, n3 ${keys[2]}"
[[ ${keys[0]} -ge $acked && ${keys[0]} -le $((acked + unknown)) ]] ||
  fail "${keys[0]} keys for $acked acknowledged and $unknown unknown writes"

say "PASS: upgraded three nodes one at a time under load and rolled one back and forward again; $acked acknowledged writes, $unknown with an unknown outcome, none failed or lost, ${keys[0]} keys on every node"
