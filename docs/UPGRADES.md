# Upgrades: compatibility rules and the rolling upgrade procedure

A keel cluster is upgraded one node at a time while it serves clients. This guide covers what stays compatible between releases, what can be undone at each step, and the procedure, including how to roll a node back.

Every command in a `sh` block below runs in CI. `scripts/upgrade-guide-test.sh` starts a three-node cluster of the previous release, keeps four clients writing to it, and runs the blocks in order in one shell session. It also does the restarts the guide describes and checks the cluster's state after each step. At the end no write may have failed, every acknowledged write must read back, and each failure under [When something goes wrong](#when-something-goes-wrong) must give the message listed there. The output under each block comes from such a run. Rehearse the whole procedure with:

```
scripts/upgrade-guide-test.sh
```

## What is supported

- **From the previous release only.** A release runs beside the one before it and no other. To skip a release, upgrade through each release in between, finishing each upgrade before starting the next one.
- **One node at a time.** Wait until the node you restarted has caught up before you stop the next one. A three-node cluster keeps a quorum with one node down, a five-node cluster with two. One node at a time is the only order that is tested.
- **The previous release** in this guide and in its tests is the week-7 release (commit `e959b1d`), the last release before versioned wire and disk formats. `scripts/previous-jar.sh` builds its jar from git.

What this release and the previous one speak and write:

| | Previous release | This release |
|---|---|---|
| Peer protocol versions | 3 | 3 to 5 |
| `state` file format | 0 (no version field) | reads 0 and 1, writes 1 |
| Log segment format (`wal/*.seg`) | 1 | 1 |
| Snapshot file format | 1 | 1 |
| Cluster feature versions | none (counts as 1) | 1 and 2 |

## Compatibility rules

Each release keeps these rules with the release before it. The tests named here fail when a change breaks one.

1. **Peer protocol.** Each release speaks its own peer protocol version and every version down to the newest of the previous release. The dialer offers its range in the handshake, and the listener picks the highest version both speak or refuses the connection. The offer and the choice are covered by the handshake's proofs, so no one in the middle can lower the version. A node speaks the negotiated version on that connection only, so during an upgrade one node may speak 5 to an upgraded peer and 3 to an old one. Golden files under `src/test/resources/golden` pin the bytes of both hellos and of every message in every version. `MessageCodecTest` fails when a message's bytes change or when a message has no golden file, so a format change needs a new protocol version.
2. **Log entries and snapshots.** Everything that a node writes to the log or to a snapshot is read by every other node, so anything new there is a feature with a cluster feature version (`raft/Feature.java`). It stays off until the cluster's feature version reaches it, and until then a node writes what the previous release wrote. Each node reports the highest feature version it supports. The leader raises the cluster's version through the log once every voter and learner reports at least that version, and never lowers it. See [Cluster feature versions](DESIGN.md#cluster-feature-versions).
3. **Disk files.** Every file in a data directory carries a format version (`storage/DiskFormat.java`). A release reads every format version the previous release wrote. When it opens a directory it rewrites any file in an older format into the current one, with the same atomic replacement as any other write, and it never writes an older format. It refuses a file in a newer format with a message naming the file and both versions, and leaves the file as it was. `DiskFormatTest` holds golden files of every file in every version under `src/test/resources/golden/disk`, and checks that each is read and upgraded byte for byte.
4. **Command line and client API.** Every `keel server` flag of the previous release keeps its meaning, so a node restarts on the new release with its old flags, as the steps below do. `/v1` endpoints, parameters and response fields are only added, never renamed or removed: from the previous release to this one, `/v1/status` gained `feature_version` and `max_feature_version` and nothing else changed. The new `keel` command line drives nodes of the previous release: this guide and `scripts/upgrade-drill.sh` use it for every step. The drill also rolls a node back as [Roll a node back](#roll-a-node-back) describes, without `--max-feature-version`, while a node still on the previous release holds the cluster at feature version 1.

## What can be undone

| Where the upgrade is | Going back to the previous release |
|---|---|
| The node has not been restarted on this release | Nothing to undo. |
| This release has opened the node's data directory | Not in place. This release rewrote the `state` file in format 1, and the previous release refuses the directory with `data/n3/state is truncated`. Roll the node back by removing it, deleting its data and joining it again on the previous release: [Roll a node back](#roll-a-node-back). This works only while the cluster's feature version is 1; after that the leader refuses the join. |
| The cluster's feature version is 2 | No node can go back. The log and the snapshots now hold entries the previous release does not understand. The only way back is a new cluster of the previous release restored from a backup taken before the upgrade, which loses every write made since that backup. |

Never copy a node's old data directory back to roll it back. The node would forget votes it cast and entries it acknowledged, and Raft's guarantees depend on a node never doing that. Join it again empty instead, as below.

Holding the cluster at feature version 1 keeps the rollback open for as long as you need. Start one upgraded node with `--max-feature-version 1`. The leader never raises the cluster past the least version any member reports, so the cluster stays at 1 while that node is a member with the flag. Restarting that node without the flag is the last step of the upgrade.

## Conventions

- `keel` stands for `java -jar keel-0.1.0.jar` of the new release, for example through `alias keel='java -jar /opt/keel/keel-0.1.0.jar'`. Its client commands work against nodes of either release.
- `keel server` runs under a service manager: a systemd unit, a container or a terminal of its own. To upgrade a node, stop it, install the new jar where the unit looks for it, and start it again with the same flags. Stop it with SIGTERM, which is what `systemctl stop` and `docker stop` send: a leader hands leadership to another voter before it exits. The test stops and starts nodes itself at the points marked below.
- The cluster is n1, n2 and n3, with client addresses 127.0.0.1:8081 to 8083 and peer addresses 127.0.0.1:7001 to 7003. n1 was started with `--bootstrap`, and n2 and n3 with `--join http://127.0.0.1:8081`. The commands run in the directory that holds `secrets/`, `backups/` and `data/`. Change the paths, ids and addresses to yours.
- The admin token is in `secrets/admin-token`. `keel backup`, `keel transfer` and `keel members remove` need it, and so does `keel server --join`.

## Before you start

Point the command line at the cluster, and check that it has a leader and every member votes:

```sh
export KEEL_ENDPOINTS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
export KEEL_ADMIN_TOKEN=$(cat secrets/admin-token)
keel status
keel members
```

```text
{"id":"n1","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"leader","term":1,"leader":"n1","commit_index":258,"applied_index":258,"last_index":259,"snapshot_index":0,"members":[...]}
{"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n2","peer":"127.0.0.1:7002","client":"127.0.0.1:8082","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
```

A node of the previous release shows no `feature_version` in its status. Don't start while a node is down or a voter is missing, since the upgrade takes one node away at a time.

## 1. Take a backup

A backup taken before the upgrade is the only way back once the cluster's feature version has been raised. Take it and check it as [docs/OPERATIONS.md](OPERATIONS.md) describes:

```sh
backup=backups/before-upgrade-$(date -u +%Y%m%dT%H%M%SZ).backup
keel backup "$backup" | tee "$backup.txt"
keel check-backup "$backup"
```

```text
backup of cluster 514de9c4183fe56b8a7536ded31eaf8a from n1 at index 1183 term 1, sha256 1d80bd617a24f111fab1e786826e2d8142f0fd54bf988d7826847a985abaf911
wrote 128792 bytes to backups/before-upgrade-20270101T025822Z.backup
backup of cluster 514de9c4183fe56b8a7536ded31eaf8a from n1 at index 1183 term 1, sha256 1d80bd617a24f111fab1e786826e2d8142f0fd54bf988d7826847a985abaf911
taken 2027-01-01T02:58:23.246Z, 0s ago; snapshot at index 0 (0 bytes) and 1183 log entries after it
members n1, n2, n3
holds 1174 keys; keel restore will take it
```

Keep the new release's jar and the previous one's side by side until the upgrade is finished.

## 2. Upgrade a follower and hold the feature version

Find the leader. Upgrade the followers first and the leader last, so leadership moves once, by choice:

```sh
keel status | grep -o '"leader":"[^"]*"'
```

```text
"leader":"n1"
```

The leader here is n1. Upgrade n3 first. Stop it, install the new jar, and start it with its usual flags plus `--max-feature-version 1`:

```
keel server --id n3 --data data/n3 --peer-bind 127.0.0.1:7003 --http-bind 127.0.0.1:8083 \
  --secret-file secrets/cluster-secret --join http://127.0.0.1:8081 --max-feature-version 1
```

<!-- upgrade-test: restart n3 new --max-feature-version 1 -->

On start it rewrites its `state` file in the current format, then catches up from the leader. Check that its applied index has reached the leader's commit index, that it speaks protocol version 3 to the old leader, and that the cluster is at feature version 1 with n3 holding it there:

```sh
keel status --endpoints http://127.0.0.1:8083
curl -s http://127.0.0.1:8083/metrics | grep -E '^keel_(peer_protocol_version|cluster_feature_version|max_feature_version)'
```

```text
{"id":"n3","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"follower","term":1,"leader":"n1","commit_index":4861,"applied_index":4861,"last_index":4863,"snapshot_index":0,"feature_version":1,"max_feature_version":1,"members":[...]}
keel_cluster_feature_version 1
keel_max_feature_version 1
keel_peer_protocol_version{peer="n1"} 3
```

<!-- upgrade-test: expect_protocol n3 3 n1 -->
<!-- upgrade-test: expect_feature 1 -->

`keel_peer_protocol_version` lists only the peers n3 has had to send to so far. A follower sends to the leader alone.

## 3. Upgrade the other followers

Upgrade n2 the same way, with its usual flags and without `--max-feature-version`. One node holding the version is enough.

<!-- upgrade-test: restart n2 new -->

```sh
keel status --endpoints http://127.0.0.1:8082
curl -s http://127.0.0.1:8082/metrics | grep -E '^keel_(peer_protocol_version|cluster_feature_version|max_feature_version)'
```

```text
{"id":"n2","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"follower","term":1,"leader":"n1","commit_index":10608,"applied_index":10608,"last_index":10612,"snapshot_index":10003,"feature_version":1,"max_feature_version":2,"members":[...]}
keel_cluster_feature_version 1
keel_max_feature_version 2
keel_peer_protocol_version{peer="n1"} 3
```

<!-- upgrade-test: expect_protocol n2 3 n1 -->
<!-- upgrade-test: expect_feature 1 -->

In a five-node cluster, repeat this for every follower, one at a time.

## 4. Upgrade the leader last

Hand leadership to an upgraded node, then upgrade the old leader like a follower:

```sh
keel transfer --to n3
```

```text
{"leader":"n3","term":2,"previous":"n1"}
```

<!-- upgrade-test: expect_leader n3 -->
<!-- upgrade-test: restart n1 new -->

Every node now runs this release. Connections between upgraded nodes negotiate version 5, and the cluster stays at feature version 1 because n3 holds it:

```sh
for port in 8081 8082 8083; do keel status --endpoints http://127.0.0.1:$port; done
curl -s http://127.0.0.1:8083/metrics | grep -E '^keel_(peer_protocol_version|cluster_feature_version|max_feature_version)'
```

```text
{"id":"n1","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"follower","term":2,"leader":"n3","commit_index":17384,"applied_index":17384,"last_index":17386,"snapshot_index":10000,"feature_version":1,"max_feature_version":2,"members":[...]}
{"id":"n2","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"follower","term":2,"leader":"n3","commit_index":18373,"applied_index":18373,"last_index":18376,"snapshot_index":10003,"feature_version":1,"max_feature_version":2,"members":[...]}
{"id":"n3","cluster_id":"514de9c4183fe56b8a7536ded31eaf8a","role":"leader","term":2,"leader":"n3","commit_index":19465,"applied_index":19465,"last_index":19466,"snapshot_index":10003,"feature_version":1,"max_feature_version":1,"members":[...]}
keel_cluster_feature_version 1
keel_max_feature_version 1
keel_peer_protocol_version{peer="n1"} 5
keel_peer_protocol_version{peer="n2"} 5
```

<!-- upgrade-test: expect_protocol n3 5 n1 n2 -->
<!-- upgrade-test: expect_feature 1 -->

Leave the cluster like this for as long as you want to be able to roll back: a day of normal traffic, say. It works as the previous release did, and none of this release's features that change the log are on yet.

## Roll a node back

This is for a node that misbehaves on the new release, while the cluster is still at feature version 1. The node goes back to the previous release with an empty data directory and copies the data from the others. Here n2 rolls back.

First make sure the node is not the leader, and hand leadership away with `keel transfer` if it is. Then remove it from the cluster, so the others stop counting it:

```sh
keel members remove n2
keel members
```

```text
{"index":23694,"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
{"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
```

<!-- upgrade-test: expect_voters n1 n3 -->

Stop n2, then delete its data directory:

<!-- upgrade-test: stop n2 -->

```sh
rm -rf data/n2
```

Start n2 on the previous release's jar with `--join`. It joins as a learner, copies the data from the leader and becomes a voter once it has caught up. A node first started with `--bootstrap` or `--members` must come back with `--join` too. Started with `--bootstrap` on an empty directory, it would found a new cluster of its own.

```
keel server --id n2 --data data/n2 --peer-bind 127.0.0.1:7002 --http-bind 127.0.0.1:8082 \
  --secret-file secrets/cluster-secret --join http://127.0.0.1:8081
```

<!-- upgrade-test: start n2 previous -->
<!-- upgrade-test: expect_voters n1 n2 n3 -->
<!-- upgrade-test: caught_up n2 -->

Check that it is a voter again and that the leader speaks version 3 to it:

```sh
keel members
curl -s http://127.0.0.1:8083/metrics | grep -E '^keel_peer_protocol_version'
```

```text
{"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n2","peer":"127.0.0.1:7002","client":"127.0.0.1:8082","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
keel_peer_protocol_version{peer="n1"} 5
keel_peer_protocol_version{peer="n2"} 3
```

<!-- upgrade-test: expect_protocol n3 3 n2 -->

The cluster now runs mixed again, and it can stay that way. To carry on with the upgrade, upgrade n2 once more as in step 3:

<!-- upgrade-test: restart n2 new -->
<!-- upgrade-test: expect_protocol n3 5 n2 -->
<!-- upgrade-test: expect_feature 1 -->

Once the cluster is past feature version 1, a node of the previous release can no longer join: the leader turns it away, with the last message under [When something goes wrong](#when-something-goes-wrong).

## 5. Finish: release the hold

Once you no longer need to roll back, restart the node that holds the feature version without `--max-feature-version`. If it leads, hand leadership away first:

```sh
keel transfer --to n1
```

```text
{"leader":"n1","term":3,"previous":"n3"}
```

<!-- upgrade-test: expect_leader n1 -->
<!-- upgrade-test: restart n3 new -->

Within a second the leader raises the cluster to this release's feature version, 2, and every node applies the raise:

```sh
for port in 8081 8082 8083; do keel status --endpoints http://127.0.0.1:$port | grep -o '"feature_version":[0-9]*'; done
```

```text
"feature_version":2
"feature_version":2
"feature_version":2
```

<!-- upgrade-test: expect_feature 2 -->

The upgrade is done. From here no node can go back to the previous release.

## When something goes wrong

A node that cannot run on its data or in its cluster stops at once and names the problem. `scripts/upgrade-guide-test.sh` produces each of these messages once the guide has run, and fails if one of them changes.

| Message | Cause and fix |
|---|---|
| `data/n3/state is truncated` | A node of the previous release was started on a directory this release has opened. The previous release cannot read format 1, and this is how it reports that. Start the node on this release, or roll it back as in [Roll a node back](#roll-a-node-back). |
| `data/n3/state is in state format version 2, which a newer keel wrote; this release reads versions up to 1. Start the node with the release that wrote it or a later one` | A release newer than this one has opened the directory, so this release cannot go back to it in place. The same message names `log segment` or `snapshot` for those files. Start the node on the newer release, or roll it back by joining it again. |
| `the cluster is at feature version 2 and this release supports versions up to 1; start the node with a release that supports version 2` | The node's release, or its `--max-feature-version`, is below the cluster's feature version. It stops before applying anything it cannot read, and the rest of the cluster carries on. Start it on a release that supports the cluster's version, without a lower `--max-feature-version`. A hold added after the raise comes too late, because the version never goes down. |
| `join_refused` with `the cluster is at feature version 2 and n4 supports versions up to 1; start it with a release that supports version 2` | A node joining with `--join` supports less than the cluster's feature version: a node of the previous release, or one started with a lower `--max-feature-version`. The leader does not add it, and it keeps running outside the cluster. Start it on this release instead. |

If a node does not catch up after a restart, the guide's checks show it first: its `applied_index` stays behind the leader's `commit_index`, and the leader's `/readyz` lists it as slow. Stop and don't upgrade the next node until it catches up. An upgraded node that cannot reach an old peer at all shows no `keel_peer_protocol_version` for that peer, and its log shows the failed handshakes. Check that both nodes have the same cluster secret, and that the old node is of the release right before this one.
