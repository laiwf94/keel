#!/usr/bin/env bash
# Benchmarks keel clusters of three and five nodes on one Linux machine, with every node and the
# benchmark client pinned to fixed CPU sets, and records ops/s and p50, p99 and p999 latency.
#
#   bench/linux/run.sh            a three-node and a five-node cluster
#   bench/linux/run.sh 5          only five nodes; any list of sizes from 1 to 9 works
#   bench/linux/run.sh --compare  then compare the medians with bench/baseline.json, print each
#                                 number's change, and exit 1 if any is more than THRESHOLD
#                                 percent worse (fewer ops/s or a higher latency)
#   bench/linux/run.sh --save-baseline
#                                 then write the medians over the rounds to bench/baseline.json
#
# Each cluster size runs ROUNDS times. Every round starts fresh JVMs on an empty data directory,
# waits for a leader, runs the workloads one after another with one benchmark process, and stops
# the nodes. The results go to bench/results/linux-<time>.txt (the tables) and .json (the same
# numbers with the machine, the commit and the CPU sets each process actually ran on).
#
# CPU sets. The CPUs this script may use are its own affinity list (taskset -p), so it honours a
# cgroup or an outer taskset. The benchmark client gets the last CLIENT_CPUS of them; the nodes
# share out the rest in blocks of NODE_CPUS, in member order. When there are fewer CPUs than the
# nodes need, the blocks wrap around and the nodes share CPUs; the output says so, because such a
# run measures CPU contention as much as keel.
#
# CPU quotas. NODE_CPU_QUOTA caps every node at that many CPUs of time (0.5 is half a CPU),
# counted over 10 ms periods, each node in a cgroup of its own on top of its CPU set. A node then
# cannot borrow CPU time its neighbours leave idle, so a run on one machine behaves like nodes on
# separate small machines: the way to measure what follower reads add when there are fewer CPUs
# than nodes. It needs a writable cgroup v1 cpu hierarchy (/sys/fs/cgroup/cpu) or cgroup v2 with
# the cpu controller at /sys/fs/cgroup, which in practice means running as root. The JVM sizes
# itself to its quota: below 2 CPUs it uses the Serial collector, the same for every node. Every
# round prints the CPU time each node used and, with a quota, the time the quota held it back.
#
# Settings, from the environment:
#   CLIENTS      concurrent clients, each sending its next request when the last one is answered (16)
#   WORKLOADS    write,read-linearizable,read-lease (all three)
#   DURATION     measured time per workload (15s)        WARMUP     discarded time before it (3s)
#   VALUE_SIZE   bytes per value (100)                   KEYS       distinct keys (1000)
#   ROUNDS       runs per cluster size (1)
#   CLIENT_CPUS  CPUs for the benchmark client (a quarter of the CPUs, at least 1)
#   NODE_CPUS    CPUs per node (what is left divided by the number of nodes, at least 1)
#   NODE_CPU_QUOTA  CPUs of time per node, through a cgroup (none: no cap)
#   HEAP         each node's -Xms and -Xmx (512m)
#   DATA_DIR     where the nodes' data directories go (a new directory under $TMPDIR)
#   PORT_BASE    node i listens on PORT_BASE+i for peers and PORT_BASE+100+i for clients (17300)
#   TARGET       which nodes the clients send to (first):
#                  first   every client starts at n1, as a client given the endpoint list would
#                  leader  every client starts at the node that won the election, so all reads are
#                          served by the leader: the leader-only case
#                  all     client i starts at node i modulo the size (keel bench --spread), so
#                          followers serve their share of linearizable reads through ReadIndex;
#                          writes and lease reads sent to a follower are redirected to the leader
#   BASELINE     the baseline --compare and --save-baseline use (bench/baseline.json)
#   THRESHOLD    the change in percent that --compare tolerates (5)
#
# A baseline holds the machine and the settings it was measured with, and --compare refuses a run
# whose machine or settings differ: run it with the same CLIENTS, DURATION, WARMUP and so on, on
# the same kind of machine. Compare with ROUNDS=3 or more, since single rounds vary by more than 5%.
set -euo pipefail
cd "$(dirname "$0")/../.."

die() {
  echo "bench/linux/run.sh: $*" >&2
  exit 2
}

[[ $(uname -s) == Linux ]] || die "this benchmark needs Linux; use bench/run.sh elsewhere"
command -v taskset >/dev/null || die "taskset is missing (util-linux)"
command -v java >/dev/null || die "java is missing; a JDK 21 is needed"

mode=run
sizes=()
for arg in "$@"; do
  case $arg in
    --compare) mode=compare ;;
    --save-baseline) mode=save ;;
    -*) die "unknown option '$arg'" ;;
    *) sizes+=("$arg") ;;
  esac
done
baseline=${BASELINE:-bench/baseline.json}
threshold=${THRESHOLD:-5}
[[ $threshold =~ ^[0-9]+(\.[0-9]+)?$ ]] || die "THRESHOLD must be a number of percent, not '$threshold'"
if [[ $mode == compare && ! -f $baseline ]]; then
  die "no baseline at $baseline; make one with --save-baseline"
fi
[[ ${#sizes[@]} -gt 0 ]] || sizes=(3 5)
for n in "${sizes[@]}"; do
  [[ $n =~ ^[1-9]$ ]] || die "cluster sizes must be 1 to 9, not '$n'"
done

clients=${CLIENTS:-16}
workloads=${WORKLOADS:-write,read-linearizable,read-lease}
duration=${DURATION:-15s}
warmup=${WARMUP:-3s}
value_size=${VALUE_SIZE:-100}
keys=${KEYS:-1000}
rounds=${ROUNDS:-1}
heap=${HEAP:-512m}
port_base=${PORT_BASE:-17300}
target=${TARGET:-first}
case $target in
  first | leader | all) ;;
  *) die "TARGET must be first, leader or all, not '$target'" ;;
esac
quota=${NODE_CPU_QUOTA:-none}
quota_us=0
# The quota is counted over 10 ms periods. A node that spends its quota early in a period waits
# for the next, so the kernel's default of 100 ms would add up to 100 ms to a request's latency.
period_us=10000
if [[ $quota != none ]]; then
  [[ $quota =~ ^[0-9]+(\.[0-9]+)?$ ]] || die "NODE_CPU_QUOTA must be a number of CPUs, not '$quota'"
  # cgroups give a quota of CPU time in microseconds per period.
  quota_us=$(awk -v q="$quota" -v p="$period_us" 'BEGIN { printf "%d", q * p }')
  ((quota_us >= 1000)) || die "NODE_CPU_QUOTA must be at least 0.1 CPUs, not '$quota'"
  ((quota_us <= 1024 * period_us)) || die "NODE_CPU_QUOTA must be at most 1024 CPUs, not '$quota'"
  quota=$(awk -v q="$quota" 'BEGIN { printf "%g", q }') # 0.50 and 0.5 are the same setting
fi
for v in clients value_size keys rounds port_base; do
  [[ ${!v} =~ ^[0-9]+$ ]] || die "${v^^} must be a whole number, not '${!v}'"
done
[[ $rounds -ge 1 ]] || die "ROUNDS must be at least 1"

# Expands an affinity list such as "0-3,6,8-9" into one CPU number per line.
expand_cpus() {
  local part lo hi c
  local IFS=,
  for part in $1; do
    if [[ $part == *-* ]]; then
      lo=${part%-*}
      hi=${part#*-}
      for ((c = lo; c <= hi; c++)); do echo "$c"; done
    else
      echo "$part"
    fi
  done
}

# Joins CPU numbers given as arguments into a list for taskset -c.
join_cpus() {
  local IFS=,
  echo "$*"
}

# The affinity list of a running process, as the kernel reports it.
affinity_of() {
  taskset -pc "$1" | sed 's/.*: *//'
}

mapfile -t cpus < <(expand_cpus "$(affinity_of $$)")
ncpu=${#cpus[@]}
client_cpus=${CLIENT_CPUS:-$(((ncpu / 4) > 0 ? ncpu / 4 : 1))}
[[ $client_cpus =~ ^[1-9][0-9]*$ ]] || die "CLIENT_CPUS must be a positive number"
((client_cpus <= ncpu)) || client_cpus=$ncpu
if ((client_cpus >= ncpu)); then
  # One CPU or a CLIENT_CPUS as large as the machine: the client shares with the nodes.
  client_set=("${cpus[@]: -client_cpus}")
  node_pool=("${cpus[@]}")
else
  client_set=("${cpus[@]:ncpu-client_cpus}")
  node_pool=("${cpus[@]:0:ncpu-client_cpus}")
fi

jar=build/libs/keel-0.1.0.jar
secret=$(od -An -tx1 -N24 /dev/urandom | tr -d ' \n')
stamp=$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p bench/results
out_txt=bench/results/linux-$stamp.txt
out_json=bench/results/linux-$stamp.json
data_root=${DATA_DIR:-}
own_data=0
if [[ -z $data_root ]]; then
  data_root=$(mktemp -d)
  own_data=1
fi
pids=()
groups=()

# Where the per-node cgroups go, and the kind of hierarchy: v1 has its own cpu mount, v2 one tree.
cg_root=""
cg_kind=""
if ((quota_us)); then
  if [[ -e /sys/fs/cgroup/cpu/cpu.cfs_quota_us ]]; then
    cg_root=/sys/fs/cgroup/cpu
    cg_kind=v1
  elif [[ -e /sys/fs/cgroup/cgroup.controllers ]]; then
    grep -qw cpu /sys/fs/cgroup/cgroup.controllers ||
      die "NODE_CPU_QUOTA needs the cgroup v2 cpu controller, which this kernel does not offer"
    cg_root=/sys/fs/cgroup
    cg_kind=v2
  else
    die "NODE_CPU_QUOTA needs a cgroup cpu hierarchy at /sys/fs/cgroup/cpu (v1) or /sys/fs/cgroup (v2)"
  fi
  [[ -w $cg_root ]] || die "NODE_CPU_QUOTA needs to create cgroups in $cg_root; run as root"
  if [[ $cg_kind == v2 ]] && ! grep -qw cpu "$cg_root/cgroup.subtree_control"; then
    echo +cpu >"$cg_root/cgroup.subtree_control" ||
      die "could not enable the cpu controller in $cg_root/cgroup.subtree_control"
  fi
fi

# Milliseconds of CPU a process has used, user and system, from /proc.
cpu_ms_of() {
  local fields
  read -r -a fields < <(sed 's/^.*) //' "/proc/$1/stat")
  # After the command, field 12 is utime and 13 stime, in clock ticks.
  awk -v u="${fields[11]}" -v s="${fields[12]}" -v hz="$(getconf CLK_TCK)" 'BEGIN { printf "%d", (u + s) * 1000 / hz }'
}

# Milliseconds as seconds with one decimal, for the table.
seconds() {
  awk -v ms="$1" 'BEGIN { printf "%.1f", ms / 1000 }'
}

# Makes a cgroup that caps its processes at the quota and prints its path.
make_group() {
  local g=$cg_root/keel-bench-$$-$1
  mkdir "$g" || die "could not create the cgroup $g"
  if [[ $cg_kind == v1 ]]; then
    echo "$period_us" >"$g/cpu.cfs_period_us"
    echo "$quota_us" >"$g/cpu.cfs_quota_us"
  else
    echo "$quota_us $period_us" >"$g/cpu.max"
  fi
  echo "$g"
}

# The quota a cgroup actually has, in CPUs, as the kernel reports it.
quota_of() {
  local q p
  if [[ $cg_kind == v1 ]]; then
    q=$(cat "$1/cpu.cfs_quota_us")
    p=$(cat "$1/cpu.cfs_period_us")
  else
    read -r q p <"$1/cpu.max"
  fi
  awk -v q="$q" -v p="$p" 'BEGIN { printf "%g", q / p }'
}

# How long a cgroup's processes were held back by the quota, in milliseconds.
throttled_ms_of() {
  local t
  if [[ $cg_kind == v1 ]]; then
    t=$(sed -n 's/^throttled_time //p' "$1/cpu.stat") # nanoseconds
    awk -v t="${t:-0}" 'BEGIN { printf "%d", t / 1e6 }'
  else
    t=$(sed -n 's/^throttled_usec //p' "$1/cpu.stat")
    awk -v t="${t:-0}" 'BEGIN { printf "%d", t / 1e3 }'
  fi
}

stop_nodes() {
  local p g
  for p in ${pids[@]+"${pids[@]}"}; do kill "$p" 2>/dev/null || true; done
  for p in ${pids[@]+"${pids[@]}"}; do wait "$p" 2>/dev/null || true; done
  pids=()
  for g in ${groups[@]+"${groups[@]}"}; do rmdir "$g" 2>/dev/null || true; done
  groups=()
}

cleanup() {
  stop_nodes
  if ((own_data)); then
    rm -rf "$data_root"
  else
    rm -rf "$data_root"/keel-bench-*
  fi
}
trap cleanup EXIT

# Removes characters that would need escaping in JSON; the fields are names from the machine.
json_text() {
  tr -d '"\\\000-\037' <<<"$1"
}

# Build the jar unless it is newer than every input, so a run as another user (root, for
# NODE_CPU_QUOTA) can use the jar its own user built.
if [[ ! -f $jar || -n $(find src build.gradle.kts settings.gradle.kts gradle.lockfile -newer "$jar" -print -quit) ]]; then
  ./gradlew -q jar
fi

cpu_model=$(sed -n 's/^model name[[:space:]]*: *//p' /proc/cpuinfo | head -1)
[[ -n $cpu_model ]] || cpu_model=$(uname -m)
kernel=$(uname -r)
java_version=$(java -version 2>&1 | grep -v '^Picked up' | head -1)
commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
if [[ -n $(git status --porcelain -- src build.gradle.kts 2>/dev/null) ]]; then
  commit="$commit+changes"
fi

{
  echo "keel Linux benchmark, $(date -u '+%Y-%m-%d %H:%M UTC'), commit $commit"
  echo "machine: $cpu_model, $ncpu CPUs usable ($(join_cpus "${cpus[@]}")), kernel $kernel"
  echo "java: $java_version, node heap $heap"
  echo "clients: $clients  value size: $value_size bytes  keys: $keys  warmup: $warmup  measured: $duration  rounds: $rounds  target: $target"
  if ((quota_us)); then
    echo "node CPU quota: $quota CPUs each, through cgroup $cg_kind"
  fi
} | tee "$out_txt"

runs_json=()
failed=0

for n in "${sizes[@]}"; do
  node_cpus=${NODE_CPUS:-$((${#node_pool[@]} / n > 0 ? ${#node_pool[@]} / n : 1))}
  [[ $node_cpus =~ ^[1-9][0-9]*$ ]] || die "NODE_CPUS must be a positive number"
  shared=no
  if ((n * node_cpus > ${#node_pool[@]})) || ((client_cpus >= ncpu)); then
    shared=yes
  fi
  members=""
  for ((i = 1; i <= n; i++)); do
    members+="${members:+,}n$i@127.0.0.1:$((port_base + i))@127.0.0.1:$((port_base + 100 + i))"
  done
  endpoints=""
  for ((i = 1; i <= n; i++)); do
    endpoints+="${endpoints:+,}http://127.0.0.1:$((port_base + 100 + i))"
  done

  for ((round = 1; round <= rounds; round++)); do
    dir=$data_root/keel-bench-$n-$round
    rm -rf "$dir"
    mkdir -p "$dir"
    sets=()
    for ((i = 1; i <= n; i++)); do
      block=()
      for ((c = 0; c < node_cpus; c++)); do
        block+=("${node_pool[$((((i - 1) * node_cpus + c) % ${#node_pool[@]}))]}")
      done
      set_i=$(join_cpus "${block[@]}")
      sets+=("$set_i")
      node_cmd=(taskset -c "$set_i" java "-Xms$heap" "-Xmx$heap" -jar "$jar" server --id "n$i"
        --members "$members" --secret "$secret"
        --peer-bind "127.0.0.1:$((port_base + i))" --http-bind "127.0.0.1:$((port_base + 100 + i))"
        --data "$dir/n$i" --log-level warn)
      if ((quota_us)); then
        group=$(make_group "n$i")
        groups+=("$group")
        # The shell joins the cgroup before exec, so the JVM starts inside it and sees its quota.
        sh -c 'echo $$ >"$1/cgroup.procs" && shift && exec "$@"' sh "$group" "${node_cmd[@]}" \
          >"$dir/n$i.log" 2>&1 &
      else
        "${node_cmd[@]}" >"$dir/n$i.log" 2>&1 &
      fi
      pids+=($!)
    done

    # Wait until a node reports a leader and every member is in its configuration.
    ready=0
    for _ in $(seq 1 150); do
      status=$(java -jar "$jar" status --endpoints "$endpoints" --retry-for 1s 2>/dev/null || true)
      if grep -q '"leader":"n' <<<"$status" && [[ $(grep -o '"n[0-9]"' <<<"$status" | sort -u | wc -l) -ge $n ]]; then
        ready=1
        break
      fi
      sleep 0.2
    done
    if ((!ready)); then
      echo "no leader among $n nodes after 30 s; the last lines of each node's log:" >&2
      for ((i = 1; i <= n; i++)); do tail -5 "$dir/n$i.log" >&2 || true; done
      exit 1
    fi

    # The endpoint list this round's clients get. With TARGET=leader the elected node goes first.
    round_endpoints=$endpoints
    spread=()
    leader=$(grep -o '"leader":"n[0-9]"' <<<"$status" | head -1 | sed 's/.*"n/n/; s/"$//')
    case $target in
      leader)
        [[ -n $leader ]] || die "no leader in the status: $status"
        li=${leader#n}
        round_endpoints="http://127.0.0.1:$((port_base + 100 + li))"
        for ((i = 1; i <= n; i++)); do
          ((i == li)) || round_endpoints+=",http://127.0.0.1:$((port_base + 100 + i))"
        done
        ;;
      all) spread=(--spread) ;;
    esac

    # Read the CPU sets back from the kernel, so the record shows where each process really ran.
    actual=()
    for p in "${pids[@]}"; do actual+=("$(affinity_of "$p")"); done
    quotas=()
    for ((i = 1; i <= n; i++)); do
      if ((quota_us)); then
        grep -qx "${pids[$((i - 1))]}" "${groups[$((i - 1))]}/cgroup.procs" ||
          die "n$i is not in its cgroup ${groups[$((i - 1))]}"
        quotas+=("$(quota_of "${groups[$((i - 1))]}")")
      else
        quotas+=(none)
      fi
    done

    result=$dir/result.json
    {
      echo
      echo "== $n nodes, round $round of $rounds, CPU sets shared: $shared"
      for ((i = 1; i <= n; i++)); do
        if ((quota_us)); then
          echo "n$i on CPUs ${actual[$((i - 1))]}, capped at ${quotas[$((i - 1))]} CPUs"
        else
          echo "n$i on CPUs ${actual[$((i - 1))]}"
        fi
      done
      echo "client on CPUs $(join_cpus "${client_set[@]}"), leader $leader, target $target"
      taskset -c "$(join_cpus "${client_set[@]}")" java -jar "$jar" bench --endpoints "$round_endpoints" \
        ${spread[@]+"${spread[@]}"} --clients "$clients" --keys "$keys" --value-size "$value_size" \
        --workloads "$workloads" --warmup "$warmup" --duration "$duration" --json "$result" 2>&1 |
        grep -v '^Picked up'
    } | tee -a "$out_txt"
    [[ -s $result ]] || {
      echo "the benchmark wrote no results" >&2
      exit 1
    }
    if grep -Eq '"errors":[1-9]' "$result"; then
      failed=1
    fi

    # The CPU time each node used and, with a quota, the time the quota held it back. The JSON
    # has whole milliseconds and the quota as text, since keel's JSON reader takes only integers.
    node_json=""
    used=()
    throttled=()
    for ((i = 1; i <= n; i++)); do
      cpu_ms=$(cpu_ms_of "${pids[$((i - 1))]}")
      used+=("n$i $(seconds "$cpu_ms")s")
      extra=",\"cpu_ms\":$cpu_ms"
      if ((quota_us)); then
        held_ms=$(throttled_ms_of "${groups[$((i - 1))]}")
        throttled+=("n$i $(seconds "$held_ms")s")
        extra+=",\"cpu_quota\":\"${quotas[$((i - 1))]}\",\"throttled_ms\":$held_ms"
      fi
      node_json+="${node_json:+,}{\"id\":\"n$i\",\"cpus\":\"${actual[$((i - 1))]}\"$extra}"
    done
    echo "CPU time used: ${used[*]}" | tee -a "$out_txt"
    if ((quota_us)); then
      echo "time held back by the quota: ${throttled[*]}" | tee -a "$out_txt"
    fi
    runs_json+=("{\"nodes\":$n,\"round\":$round,\"leader\":\"$leader\",\"shared_cpus\":$([[ $shared == yes ]] && echo true || echo false),\"node_cpus\":[$node_json],\"client_cpus\":\"$(join_cpus "${client_set[@]}")\",\"results\":$(cat "$result")}")
    stop_nodes
    rm -rf "$dir"
  done
done

{
  printf '{"date":"%s","commit":"%s","cpu_model":"%s","cpus":%d,"kernel":"%s","java":"%s",' \
    "$stamp" "$(json_text "$commit")" "$(json_text "$cpu_model")" "$ncpu" "$(json_text "$kernel")" \
    "$(json_text "$java_version")"
  printf '"heap":"%s","clients":%d,"value_size":%d,"keys":%d,"warmup":"%s","duration":"%s","target":"%s",' \
    "$(json_text "$heap")" "$clients" "$value_size" "$keys" "$(json_text "$warmup")" "$(json_text "$duration")" \
    "$target"
  printf '"node_cpu_quota":"%s","runs":[' "$quota"
  join_runs() {
    local IFS=,
    echo "$*"
  }
  join_runs "${runs_json[@]}"
  echo ']}'
} >"$out_json"

echo
echo "results: $out_txt and $out_json"
if ((failed)); then
  echo "some requests failed; a run with failed requests is not a valid measurement" >&2
  exit 1
fi
case $mode in
  save)
    java -jar "$jar" bench-baseline "$out_json" --out "$baseline" \
      --note "Medians over $rounds rounds of bench/linux/run.sh at commit $commit on $cpu_model" \
      2>&1 | grep -v '^Picked up'
    ;;
  compare)
    echo
    echo "== compared with $baseline, threshold $threshold%" | tee -a "$out_txt"
    code=0
    java -jar "$jar" bench-compare "$baseline" "$out_json" --threshold "$threshold" \
      >"$data_root/keel-bench-compare.txt" 2>&1 || code=$?
    grep -v '^Picked up' "$data_root/keel-bench-compare.txt" | tee -a "$out_txt"
    exit "$code"
    ;;
esac
