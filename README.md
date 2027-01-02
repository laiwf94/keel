# keel

keel is a replicated key-value store built on the Raft consensus algorithm, written in Java 21 with no runtime dependencies. A cluster of three or five nodes keeps serving linearizable reads and writes while a minority of them crash or are cut off, and a client that retries a write after a timeout gets it applied exactly once. It comes with a deterministic simulator that runs thousands of seeded fault schedules and checks every client history for linearizability.

## Starting a three-node cluster

You need Docker and a JDK 21.

```sh
export KEEL_CLUSTER_SECRET=$(openssl rand -hex 24)
docker compose build keel1              # one image, keel:local, for all three nodes
docker compose up -d --wait             # three nodes, HTTP on localhost:8081-8083
./gradlew jar                           # the command-line client
export KEEL_ENDPOINTS=http://localhost:8081,http://localhost:8082,http://localhost:8083
java -jar build/libs/keel-0.1.0.jar put greeting hello
java -jar build/libs/keel-0.1.0.jar get greeting
java -jar build/libs/keel-0.1.0.jar status
```

To run the live failure demo, which kills the leader mid-load and then partitions it away from its peers, run `examples/demo.sh`. It starts and removes its own cluster.

`examples/tls-demo.sh` runs the same cluster with TLS everywhere (`docker-compose.tls.yml`). Under load, it moves every node to a new CA and new certificates without a restart, then rotates the cluster secret with two rolling restarts, and fails unless every write succeeds and reads back. It then starts a node on a data directory copied from another cluster and shows the other nodes refuse it, and that with `--cluster-id` pinned it does not start at all. CI runs both on every push; examples/tls-demo-output.txt is a full run.

`examples/backup-demo.sh` takes the cluster through losing everything. While four clients write, it takes a backup with `docker compose run --rm admin backup`, which lands in the `keel-backups` volume outside the cluster's project, and checks it with `check-backup`. Then `docker compose down -v` destroys the three nodes and their volumes. `docker-compose.restore.yml` restores the backup into r1 of a new cluster with its own id and secret, starts it, and joins r2 and r3 through it. The demo fails unless every node of the new cluster holds exactly the acknowledged writes at or below the backup's index, with their values, and none of the thousands acknowledged after it. CI runs it on every push; examples/backup-demo-output.txt is a full run:

```text
== taking a backup with the admin container while the writes go on
backup of cluster d4bf3ec1cdbb861d932c5722f43afe98 from n1 at index 16621 term 1, sha256 6db09008e7f1524e58ee5e9fb6f2d3292ebb9492aef9c03d87643982edfda573
wrote 1307862 bytes to /backups/keel-20261225T030331Z.backup
load done: acked=30408 unknown=0 errors=0
of 30408 acknowledged writes, 16615 are at or below index 16621 and 13793 came after it
...
== reading back the 16615 acknowledged writes at or below index 16621
verify: checked=16615 present=16615 lost=0
demo-before-backup, acknowledged before the backup started, is present
of the 13793 writes acknowledged after index 16621, 0 are present
```

To run a node without Docker:

```sh
java -jar build/libs/keel-0.1.0.jar server --id n1 \
  --members n1@127.0.0.1:7001@127.0.0.1:8081,n2@127.0.0.1:7002@127.0.0.1:8082,n3@127.0.0.1:7003@127.0.0.1:8083 \
  --peer-bind 127.0.0.1:7001 --http-bind 127.0.0.1:8081 --data data/n1 --secret "$KEEL_CLUSTER_SECRET"
```

A cluster can also start from one node and grow without a shared member list. `--bootstrap` starts a node as a cluster of itself alone. Each further node starts with an empty data directory and `--join` with the client URL of any node (or several, comma-separated) and the cluster's admin token. It calls `POST /v1/join`, which adds it as a learner, and keeps calling until it has caught up and been promoted to voter. Each node advertises its bind addresses, or `--advertise-peer` and `--advertise-client` when it binds `0.0.0.0`. A real run on one machine:

```sh
export KEEL_SECRET=$(openssl rand -hex 24) KEEL_ADMIN_TOKEN=$(openssl rand -hex 24)
java -jar build/libs/keel-0.1.0.jar server --id n1 --bootstrap \
  --peer-bind 127.0.0.1:7001 --http-bind 127.0.0.1:8081 --data data/n1 &
java -jar build/libs/keel-0.1.0.jar server --id n2 --join http://127.0.0.1:8081 \
  --peer-bind 127.0.0.1:7002 --http-bind 127.0.0.1:8082 --data data/n2 &
java -jar build/libs/keel-0.1.0.jar server --id n3 --join http://127.0.0.1:8081 \
  --peer-bind 127.0.0.1:7003 --http-bind 127.0.0.1:8083 --data data/n3 &
# n2: {"event":"joining","endpoints":"http://127.0.0.1:8081","peer":"127.0.0.1:7002","client":"127.0.0.1:8082"}
# n2: {"event":"join_pending","answer":"{\"id\":\"n2\",\"voter\":false,\"waiting_for\":\"it to catch up and be promoted\",...}"}
# n2: {"event":"joined","via":"http://127.0.0.1:8081","attempts":2}
$ java -jar build/libs/keel-0.1.0.jar status --endpoints http://127.0.0.1:8082
{"id":"n2","cluster_id":"f69fdae712d33b568c36e06826b5920f","role":"follower","term":1,"leader":"n1","commit_index":5,"applied_index":5,"last_index":5,"snapshot_index":0,"feature_version":2,"max_feature_version":2,"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n2","peer":"127.0.0.1:7002","client":"127.0.0.1:8082","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
```

You can repeat a join safely. A restarted node that already votes does not ask again, and a node that was removed stays out. An id that another member holds at other addresses is refused with 409.

To encrypt traffic between nodes, give every node `--tls-cert node.crt --tls-key node.key --tls-ca ca.crt`: PEM files with the node's certificate chain, its unencrypted PKCS#8 private key (`openssl pkcs8 -topk8 -nocrypt` converts other formats) and the CA certificates it trusts. Peers then speak TLS 1.3 and each must present a valid certificate from that CA; the cluster secret is still checked inside the TLS session. The client API is then served over HTTPS (TLS 1.3) with the same certificate, which must name the host or IP address of the node's client address. All nodes of a cluster must use TLS, or none.

`--tls-scope` (or `KEEL_TLS_SCOPE`) narrows this: `peer` encrypts only node-to-node traffic and serves the client API over plain HTTP, for example behind a proxy that terminates TLS on the same host, and `client` serves HTTPS while peers keep plain TCP with the HMAC frame layer. The default is `all`. Every node must use the same scope. bench/RESULTS.md measures what each costs.

Certificates, keys and CA files can be replaced while a node runs. The node checks them every second (`--tls-reload-interval`, `0s` to turn polling off) and at once on `kill -HUP <pid>`. New connections use the new files as soon as the certificate and its key match; connections already open keep their session, so nothing is dropped. Files that cannot be used, such as a new certificate whose key has not been written yet, are logged and the old ones stay in use. `keel_tls_reloads_total`, `keel_tls_reload_failures_total` and `keel_tls_cert_expiry_seconds` on `/metrics` show how rotation is going. To move to a new CA, add it to every node's CA file, then give every node a certificate from it, then remove the old CA: at each step every pair of nodes trusts each other.

Clients then use `https://` endpoints. `--tls-ca` (or `KEEL_TLS_CA`) pins the CA: the command-line and Java clients trust only certificates from it, check the host name, and never follow a redirect from `https://` to `http://`. Without it they trust the JDK's default CAs.

```sh
export KEEL_ENDPOINTS=https://localhost:8081,https://localhost:8082,https://localhost:8083
java -jar build/libs/keel-0.1.0.jar status --tls-ca ca.crt
curl --cacert ca.crt https://localhost:8081/v1/kv/greeting
```

To change the cluster secret without downtime, restart the nodes one at a time with `--next-secret "$NEW"` (or `--next-secret-file`) added, then restart them one at a time again with `--secret "$NEW"` and no next secret. A node accepts peers that know either of its secrets, so the cluster keeps serving throughout; `keel_peer_next_secret_handshakes_total` on `/metrics` counts the connections that needed the next secret.

Each cluster has an id, so a data directory copied from another cluster cannot join it. The founding nodes generate it the first time they start, from `--cluster-name` (default `keel`), the member list and the secret, so they agree on it without talking, and each stores it in its data directory; a node started with `--join` takes it from the first peer that contacts it. `GET /v1/status` shows it as `cluster_id`. Nodes of different clusters refuse each other's connections, which `keel_peer_cluster_mismatch_total` on `/metrics` counts. Pass `--cluster-id <id>` to pin it: a node whose data directory belongs to another cluster then exits at startup with an error instead of running. Give each cluster its own `--cluster-name` if two of them share a member list and secret.

Every flag can also be set as an environment variable, for example `KEEL_ID` for `--id`. Each member is `id@peer-address@client-address`; the client address is what followers put in their redirects, so it must be reachable by clients.

## Talking to it over HTTP

The API is plain HTTP, or HTTPS when TLS is configured. A key's version is the log index of its last write and doubles as its ETag. These are real responses from a fresh compose cluster whose leader was n1.

```sh
$ curl -si -X PUT --data apple localhost:8082/v1/kv/fruit     # n2 is a follower
HTTP/1.1 307
Location: http://localhost:8081/v1/kv/fruit

$ curl -s -X PUT --data apple localhost:8081/v1/kv/fruit
{"version":2}

$ curl -s -X PUT -H 'If-Match: "1"' --data pear localhost:8081/v1/kv/fruit
{"error":"version conflict","current_version":2}

$ curl -s localhost:8081/v1/kv/fruit                          # linearizable (ReadIndex)
apple
$ curl -s 'localhost:8081/v1/kv/fruit?consistency=lease'       # leader lease, no round trip
apple
```

For exactly-once writes, register a session and number your requests. A retry with the same number returns the first result instead of applying again.

```sh
$ curl -s -X POST localhost:8081/v1/sessions
{"client_id":4}
$ curl -s -X PUT -H 'Keel-Client: 4' -H 'Keel-Seq: 1' --data 1 localhost:8081/v1/kv/counter
{"version":5}
$ curl -s -X PUT -H 'Keel-Client: 4' -H 'Keel-Seq: 1' --data 1 localhost:8081/v1/kv/counter
{"version":5}
```

A session can have up to 64 writes in flight. Send `Keel-Acked: N` with each one, where N is the number up to which you have every answer; the cluster then keeps the result of every write above N, applies them in whatever order they arrive, and answers each retry with its own first result. Without `Keel-Acked` a write means you have every answer below it, which is right when you send one at a time. Keep every number within 64 of N.

When more writes are waiting to commit on the leader than it allows (`--max-pending-writes`, 8,192 by default), it refuses the next ones at once with 503 and `Retry-After: 1` instead of queueing them, so latency stays flat under overload. A refused write was never proposed: send it again later under the same number. `keel_pending_writes` and `keel_writes_shed_total` on `/metrics` show the queue and what it shed. An end-to-end test holds this to account: three nodes in their own processes, and four pipelined clients that want 256 writes in flight against a limit of 128, get only 200s and 503s, and every write applies exactly once.

A node can also cap how fast each client may send. `--client-rate N` allows N requests a second from each client address (IPv6 addresses by their /64), and `--token-rate N` allows N a second for all the requests that carry the client token, and separately the admin token, whichever addresses they come from. Bursts are one second's worth unless `--client-burst` or `--token-burst` says otherwise. A request over either limit gets 429 with `Retry-After` in whole seconds and `Keel-Retry-After-Ms` with the exact wait, before anything is read or proposed, so it is always safe to send again; a request refused by its token's limit is not charged to its address. `/healthz`, `/readyz` and `/metrics` are never limited. Limits are per node, and are off unless set. `keel_http_rate_limited_total{scope}` counts the refusals, and `keel_rate_limit_keys{scope}` the addresses and tokens the node is tracking. An end-to-end test holds this to account: on three nodes in their own processes, a client offering 1,000 puts a second against a limit of 50 gets its 50 and 429s for the rest, while four other clients sending 25 puts a second each have every put accepted and keep their p99 within twice what it was without the noisy client, or 25 ms more if that is larger. On a 4-core machine their p99 went from 4 to 5 ms alone to 8 to 13 ms beside the limited client.

A node stops taking puts before its disk fills. Once more than `--disk-high-mark` of its data directory's volume is in use (95% by default) it answers every put, and every transaction with a put, with 507 Insufficient Storage, and it keeps doing so until the volume is back under `--disk-low-mark` (90% by default). Either mark may instead be the space left, such as `--disk-high-mark 2g --disk-low-mark 4g`; both must be of the same kind, and `--disk-high-mark off` turns the check off. A refused write was never proposed, so it is safe to send again once space is freed. Deletes, delete-only transactions, sessions and reads are still taken, so you can delete keys to make room while the node stays up. Each node checks its own volume: a follower that is past its mark refuses the puts sent to it and does not pass them on to the leader. `/readyz` reports the volume under `disk`, without making the node unready, since it still serves reads. `keel_storage_disk_above_high_mark` is 1 while puts are refused, `keel_storage_disk_refused_writes_total` counts them, and `keel_storage_disk_high_mark_free_bytes` and `keel_storage_disk_low_mark_free_bytes` give the two marks in bytes left, next to `keel_storage_disk_free_bytes`. The node logs `disk_high_watermark` when it stops taking puts and `disk_low_watermark` when it starts again. The node itself keeps running: in the end-to-end test a Java client writing steadily while the volume fills gets a definite refusal for every put until space is freed, and an acknowledgement for every other. Through it all the leader keeps its term and serves reads and deletes, and afterwards every acknowledged write is on every node, a follower restarted from its files included, and no refused one is anywhere.

The Java client in `io.github.laiwf94.keel.client.KeelClient` does all of this for you: it follows redirects, keeps a session, retries under the same sequence number, and waits as long as `Retry-After` asks when a node sheds load or rate-limits it. One client can be shared by many threads, and its writes go out together, up to 64 in flight on its session; `putAsync` and `deleteAsync` start a write without waiting for it. `responses()` counts every response the client has had by status, retries and redirects included, so you can see how often it was asked to wait. For HTTPS, pass `Optional.of(Tls.trusting(Path.of("ca.crt")))` as the last option to pin the cluster's CA.

`GET /v1/kv` reads keys in order, a page at a time: `?prefix=app/` for the keys that begin with `app/`, `?start=a&end=m` for the keys from `a` up to but not including `m`. Keys sort by their UTF-8 bytes. A page holds up to `limit` keys (1,000 by default, at most 10,000) and about 4 MiB of data; when more follow, send `next_page_token` back as `page_token` with the same range. Values are base64, `keys_only=true` leaves them out, and `consistency` works as it does for single keys.

```sh
$ curl -s 'localhost:8081/v1/kv?prefix=app/&limit=2'
{"kvs":[{"key":"app/name","value":"a2VlbA==","version":2},{"key":"app/port","value":"ODA4MQ==","version":3}],"more":true,"next_page_token":"YXBwL3BvcnQ"}
$ curl -s 'localhost:8081/v1/kv?prefix=app/&limit=2&page_token=YXBwL3BvcnQ'
{"kvs":[{"key":"app/tier","value":"d2Vi","version":4}],"more":false}
```

`PUT /v1/kv/{key}?ttl_ms=2000` writes a key that expires two seconds later; writing the key again without `ttl_ms` keeps it for good. Expiry follows the leader's clock as recorded in the log, so every node drops the key at the same point in the log, and the leader removes expired keys from memory in batches of 1,000 a few times a second.

```sh
$ curl -s -X PUT --data busy 'localhost:8081/v1/kv/locks/report?ttl_ms=2000'
{"version":2}
$ curl -s localhost:8081/v1/kv/locks/report
busy
$ sleep 2.5; curl -si localhost:8081/v1/kv/locks/report | head -1
HTTP/1.1 404 Not Found
```

`POST /v1/txn` writes several keys at once if every condition holds, and nothing otherwise. A condition compares a key's `version` (0 for a missing key) or its base64 `value` with `relation` `equal` (the default), `not_equal`, `less` or `greater`; `puts` take a base64 `value` and an optional `ttl_ms`. The answer is the log index at which every write applied, which becomes the version of each key put, or 412 with the position and key of the first condition that failed. `Keel-Client` and `Keel-Seq` work as they do for a single write.

Here n3 leads, and `curl -L` follows n1's redirect to it with the body:

```sh
$ curl -s -X PUT --data 8080 localhost:8083/v1/kv/app/port
{"version":2}
$ curl -s -X PUT --data blue localhost:8083/v1/kv/app/color
{"version":3}
$ curl -sL localhost:8081/v1/txn -d '{"compares":[{"key":"app/port","version":2}], "puts":[{"key":"app/port","value":"ODA4MQ=="},{"key":"app/build","value":"MTI=","ttl_ms":60000}], "deletes":[{"key":"app/color"}]}'
{"version":4}
$ curl -sL localhost:8081/v1/txn -d '{"compares":[{"key":"app/port","version":2}], "puts":[{"key":"app/port","value":"OTA5MA=="}]}'
{"error":"compare failed","failed_compare":0,"key":"app/port"}
$ curl -s 'localhost:8083/v1/kv?prefix=app/'
{"kvs":[{"key":"app/build","value":"MTI=","version":4},{"key":"app/port","value":"ODA4MQ==","version":4}],"more":false}
```

`GET /v1/watch` streams changes as they commit: `?key=` for one key or `?prefix=` for the keys under a prefix (`prefix=` alone for every key). Each line is one log entry: its index as `version`, and the puts (with base64 values) and deletes it made under the prefix, so a transaction's changes arrive together. Any node serves watches, followers included. A line with no events comes every five seconds when there is nothing to send; it says how far the node has looked. Without `from` the stream starts after the node's current index, which the `Keel-Applied-Index` header gives. To resume after a disconnect, pass `from` one past the last version you read. Each node keeps the last 65,536 changes (at most 16 MiB). Asking for an older version gets 410 with `oldest_version`, and a stream that falls that far behind ends with a `compacted` line; read the keys again and watch from the read's `Keel-Applied-Index` plus one. Keys that expire show up as deletes when the leader's sweep removes them.

Here n3 leads; the watch on n2, a follower, sees the put of `app/port`, the transaction and the delete, but not the write to `other`:

```sh
$ curl -sN 'localhost:8082/v1/watch?prefix=app/' &
$ curl -s -X PUT --data 8080 localhost:8083/v1/kv/app/port
{"version":2}
{"version":2,"events":[{"type":"put","key":"app/port","value":"ODA4MA=="}]}
$ curl -s -X PUT --data x localhost:8083/v1/kv/other
{"version":3}
$ curl -s localhost:8083/v1/txn -d '{"puts":[{"key":"app/port","value":"ODA4MQ=="},{"key":"app/tier","value":"d2Vi"}]}'
{"version":4}
{"version":4,"events":[{"type":"put","key":"app/port","value":"ODA4MQ=="},{"type":"put","key":"app/tier","value":"d2Vi"}]}
$ curl -s -X DELETE localhost:8083/v1/kv/app/tier
{"deleted_version":4}
{"version":5,"events":[{"type":"delete","key":"app/tier"}]}
{"version":5,"events":[]}
$ curl -sN 'localhost:8081/v1/watch?prefix=app/&from=3'   # resuming after version 2, on n1
{"version":4,"events":[{"type":"put","key":"app/port","value":"ODA4MQ=="},{"type":"put","key":"app/tier","value":"d2Vi"}]}
{"version":5,"events":[{"type":"delete","key":"app/tier"}]}
{"version":5,"events":[]}
```

The Java client covers all of this: `scan(Scan.prefix("app/"), token)` and `scanAll` for ranges, `put(key, value, ttl)` for keys that expire, `txn(Txn.create().ifVersion(...).put(...).delete(...))` for transactions, and `watchPrefix("app/", from)` for a watch that moves to another node and resumes after the last version it read when its node goes away. So does the command line:

```sh
$ keel scan --prefix app/
app/name	keel
app/port	8080
$ keel put locks/report busy --ttl 2s
version 4
$ keel txn if app/port version = 3 put app/port 8081 put-ttl app/build 12 1m
version 5
$ keel watch --prefix app/ --from 5
5 put app/port 8081
5 put app/build 12
```

`src/examples/java/.../examples/ConfigService.java` puts these together into a small configuration service on the public client. Each application's settings live under `config/<app>/keys/` with a revision counter at `config/<app>/rev`. A publish is one transaction that checks the revision it started from and writes the next one with every changed setting, so two publishers cannot both win and no reader sees half a revision. A read pages through the prefix, and if a publish lands between two pages it replays the changes after its first page from a watch, so it still returns one revision. A subscription keeps a copy up to date from a watch and hands out each revision once, in order. `ConfigServiceTest` runs it on three nodes: two publishers race for 40 revisions while a subscriber reads from the leader, the leader is killed at revision 15, and the test fails unless the subscriber sees every revision 1 to 40 exactly once and whole, and a fresh read on a survivor matches it.

```java
ConfigService config = new ConfigService(client, "config/", 1000);
ConfigService.Snapshot now = config.read("billing");
config.publish("billing", now.revision(), Map.of("currency", "EUR"), List.of("legacy-mode"));
try (ConfigService.Subscription sub = config.subscribe(now)) {
  sub.next(Duration.ofSeconds(30)).ifPresent(s -> apply(s.values()));
}
```

Other endpoints are `DELETE /v1/kv/{key}`, `GET /v1/status`, `GET /v1/members`, `POST /v1/members?id=&peer=&client=`, `POST /v1/join?id=&peer=&client=`, `DELETE /v1/members/{id}` and `POST /v1/leader?to={id}` and `GET /v1/backup` (all five need the admin token), `GET /metrics` in the Prometheus text format, `GET /healthz` and `GET /readyz`. Set `KEEL_CLIENT_TOKEN` to require a bearer token on the client API and `KEEL_ADMIN_TOKEN` to enable membership changes and leadership transfer.

`GET /metrics` covers replication, storage, snapshots and the read path as well as requests. On the leader, `keel_replication_follower_lag_entries{follower="n2"}` and `keel_replication_follower_match_index` show how far behind each follower is, `keel_replication_max_lag_entries` the worst of them, and `keel_raft_commit_seconds` the time from appending a batch to a quorum holding it. Every node reports fsync time (`keel_storage_sync_seconds`), the log's size and segments, compaction, free space on the data directory's volume, the snapshots it took, stored, sent, received and restored with their durations and size, and reads by consistency with failures by reason. `examples/dashboards/keel.json` is a Grafana dashboard of them: import it and pick a Prometheus data source. A test runs three nodes, lets a follower fall 400 entries behind and catch up from a snapshot, checks the metrics show each step, and fails if the dashboard queries a metric no node serves or leaves out a replication, storage, snapshot or read metric.

Nodes of adjacent releases run side by side during a rolling upgrade. A feature that changes what goes into the log or a snapshot stays off until every member supports it: each node reports the highest cluster feature version it supports, and the leader raises the cluster's version through the log once every voter and learner has reported it, never lowering it again. `GET /v1/status` shows the cluster's `feature_version` and the node's `max_feature_version`, also in `keel_cluster_feature_version` and `keel_max_feature_version`; `keel_peer_protocol_version` gives the protocol version of the node's connection to each peer, which is 3 to a node of the previous release. Start any one node with `--max-feature-version N` to hold the cluster at version N, which keeps a rollback to the release that wrote it possible. A node whose release is too old for the cluster's version stops with a message that names both versions rather than apply what it cannot read. The rules are in [docs/DESIGN.md](docs/DESIGN.md#cluster-feature-versions). [docs/UPGRADES.md](docs/UPGRADES.md) lists the compatibility rules between releases, what can be undone at each step, and the rolling upgrade procedure with a rollback of one node; `scripts/upgrade-guide-test.sh` runs every command in it against a loaded cluster of the previous release in CI. `scripts/upgrade-drill.sh` does the same without holding the feature version: it upgrades a loaded cluster node by node, rolls the node that led old followers back to the previous release and forward again, and checks that no write failed or was lost.

`GET /healthz` answers 200 while a node's event loop runs: use it as a liveness probe. `GET /readyz` answers 200 when the node should get client traffic and 503 when not, with a JSON body that says why: it is ready when it knows a leader, has at most `--ready-max-apply-lag` committed entries left to apply (1,000 by default), and, on a leader, a quorum of voters keeps up with it. The leader also lists every follower with its lag in entries and its delay, the time since it was first seen short of an index it has still not reached, and calls a follower slow once that delay passes `--slow-follower-after` (2 s by default). One slow follower does not make a leader unready, since it still commits with the others; it is logged as `slow_follower` when it falls behind and `follower_caught_up` when it is back, and counted in `keel_replication_slow_followers` and `keel_replication_follower_delay_seconds{follower}`. `keel_ready` is 1 when `/readyz` would answer 200. A 503 from `/readyz` is not counted in `keel_http_errors_total`.

Every request has an id, the client's `X-Request-Id` (1 to 64 letters, digits, dots, dashes or underscores) or a new UUID, and the response carries it back. With `--log-level debug`, or for any request sent with `Keel-Trace: true` at the default info level, the node logs a `span` line with that id at each stage the request reaches, then the closing `http` line. A write traced on n3, the leader of three nodes started as above on one machine:

```sh
$ curl -s -X PUT -H 'X-Request-Id: order-17' -H 'Keel-Trace: true' --data paid localhost:8183/v1/kv/orders/17
{"version":5}
$ grep -h '"order-17"' n*.log
{"ts":"2026-12-26T03:09:09.642707275Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"propose","index":5,"term":1,"us":1034}
{"ts":"2026-12-26T03:09:09.643416810Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"persist","index":5,"us":1747}
{"ts":"2026-12-26T03:09:09.644768961Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"replicate","index":5,"follower":"n1","us":3100}
{"ts":"2026-12-26T03:09:09.644888493Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"commit","index":5,"us":3223}
{"ts":"2026-12-26T03:09:09.645020731Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"replicate","index":5,"follower":"n2","us":3355}
{"ts":"2026-12-26T03:09:09.645115195Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"apply","index":5,"us":3449}
{"ts":"2026-12-26T03:09:09.646362961Z","level":"INFO","node":"n3","event":"span","request_id":"order-17","stage":"done","outcome":"applied","us":4695}
{"ts":"2026-12-26T03:09:09.646676236Z","level":"INFO","node":"n3","event":"http","request_id":"order-17","method":"PUT","path":"/v1/kv/orders/17","status":200,"ms":5}
```

`us` counts microseconds since the request arrived. `persist` is the leader's own fsync, `replicate` comes once for each follower that acknowledges the entry, even after the commit, so a slow follower shows up, and `done` gives the outcome: `applied`, `not leader` on a follower that redirects, or why the write was refused or its outcome is unknown. A read logs one `read` span with the index it was served at.

`POST /v1/leader?to=n2` hands leadership to n2 in about one round trip and answers with the new leader and term once it has taken over; without `to`, the most caught-up voter takes over. A node that stops on SIGTERM while it leads does the same before it closes its ports, so a rolling restart does not wait out an election timeout.

`GET /v1/backup` (admin token) streams a backup of the live cluster from any node: the latest snapshot plus the log up to an index confirmed with ReadIndex, so it holds every write acknowledged before the request. The response carries the exact length and `Keel-Backup-Index`; the file starts with a JSON manifest (cluster id, node, index and term, snapshot index and size, members) and ends with the SHA-256 of everything before it. Writes carry on while it streams, and the node holds only a 64 KiB buffer for it whatever the size of the snapshot.

Here n2 is a follower of n3, after 30 writes:

```sh
$ curl -s -H "Authorization: Bearer $KEEL_ADMIN_TOKEN" -o keel.backup -D - localhost:8082/v1/backup | grep -i 'keel-backup\|content-length'
Keel-backup-term: 1
Content-length: 2808
Keel-backup-index: 31
$ head -c 220 keel.backup | tail -c +13
{"format":1,"cluster_id":"4bd939f83ee875c7be27ca54a05781db","node":"n2","created_at_ms":1797910793152,"index":31,"term":1,"snapshot_index":0,"snapshot_term":0,"snapshot_bytes":0,"entries":31,"members":[
```

`keel restore` turns a backup into the data directory of a new cluster of one node. It checks the whole file against its SHA-256 before it writes anything, so a cut or damaged copy is refused, then replays the snapshot and the log into a state machine and writes it as a snapshot at the backup's index, with this node as the only member and a new cluster id (random, or `--cluster-id`). The nodes of the old cluster refuse to talk to it, so a restored copy never mixes with the cluster it came from. The target must be missing or empty; the directory is written under a temporary name next to it and renamed into place, so it either holds the whole restore or does not appear. If the cluster ran with other `--session-timeout` or `--max-sessions` than the defaults, pass the same values. Start the node with the command it prints and a secret for the new cluster; it leads at once and carries on from the backup's index.

Here a three-node cluster with 31 keys was backed up from n2 and stopped:

```sh
$ java -jar build/libs/keel-0.1.0.jar restore keel.backup --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1
backup of cluster 4ac4b6ac3e234e9255ce4d70ff67aadc from n2 at index 32 term 1, sha256 b35672dff96f9a1e93da1260494e071ba54262cb3f70ec5017439a95c2e6cb41
restored 31 keys into data/r1 for cluster ffa6a83bef40b71c1ad4559cb2d5eb53 with the single member r1
start it with: keel server --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1 --cluster-id ffa6a83bef40b71c1ad4559cb2d5eb53 and the new cluster's --secret
$ java -jar build/libs/keel-0.1.0.jar server --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1 \
    --peer-bind 127.0.0.1:7101 --http-bind 127.0.0.1:8181 --secret "$NEW_SECRET" &
$ KEEL_ENDPOINTS=http://127.0.0.1:8181 java -jar build/libs/keel-0.1.0.jar get greeting
hello
$ KEEL_ENDPOINTS=http://127.0.0.1:8181 java -jar build/libs/keel-0.1.0.jar status
{"id":"r1","cluster_id":"ffa6a83bef40b71c1ad4559cb2d5eb53","role":"leader","term":2,"leader":"r1","commit_index":34,"applied_index":34,"last_index":34,"snapshot_index":32,"feature_version":2,"max_feature_version":2,"members":[{"id":"r1","peer":"127.0.0.1:7101","client":"127.0.0.1:8181","voter":true}]}
$ head -c 1000 keel.backup > partial.backup
$ java -jar build/libs/keel-0.1.0.jar restore partial.backup --id r2 --members r2@127.0.0.1:7102@127.0.0.1:8182 --data data/r2
keel: refusing partial.backup: truncated input: 218 snapshot bytes expected
```

The command line covers the admin API, so none of this needs curl. `keel members` lists the members, `keel members add` and `keel members remove` change them, `keel transfer` moves leadership (`--to ID`, or the most caught-up voter), and `keel backup <file>` streams a backup from whichever node `--endpoints` names first. Every command but `members` with no arguments needs the admin token (`--admin-token` or `KEEL_ADMIN_TOKEN`). `keel backup` writes to a temporary file beside the target and checks the whole download against its manifest and SHA-256 before it syncs it and renames it into place, so the file appears only once it holds a backup that `keel restore` will take; it never writes over an existing file, and the file is readable by its owner only. Transfer and backup wait up to 30 s for each attempt and 60 s in all (`--timeout`, `--retry-for`). On a three-node cluster after 30 writes:

```sh
$ keel members
{"members":[{"id":"n1","peer":"127.0.0.1:7301","client":"127.0.0.1:8381","voter":true},{"id":"n2","peer":"127.0.0.1:7302","client":"127.0.0.1:8382","voter":true},{"id":"n3","peer":"127.0.0.1:7303","client":"127.0.0.1:8383","voter":true}]}
$ keel transfer --to n2
{"leader":"n2","term":2,"previous":"n3"}
$ keel transfer
{"leader":"n1","term":3,"previous":"n2"}
$ keel backup backups/keel.backup --endpoints http://127.0.0.1:8382
backup of cluster feb0e2e9c1474cb8ed28851de26c6d32 from n2 at index 33 term 3, sha256 3cd2f5bdaa51d8661fbe630ebfbfba5c80c64dee7cd7a9dafb14d328abaea6d0
wrote 2918 bytes to backups/keel.backup
$ keel backup backups/keel.backup
keel: backups/keel.backup already exists; a backup never replaces a file
```

`keel check-backup <file>` reads a backup as `keel restore` would, checking it to its SHA-256 and replaying it in memory, and prints what it holds without writing anything or talking to the cluster. `--sha256` refuses a copy that is not the backup whose checksum you recorded, and `--max-age` refuses a backup older than your schedule allows. [docs/OPERATIONS.md](docs/OPERATIONS.md) is the runbook for taking, checking and restoring backups; `scripts/runbook-test.sh` runs every command in it against a three-node cluster in CI.

## What happens when things break

A write is acknowledged only after a majority of nodes has it on disk, so losing any minority of nodes loses no acknowledged write. When the leader dies, the others elect a new one within one election timeout (250 to 500 ms by default) and the client retries there. A leader cut off from the majority stops accepting writes within an election timeout and never serves a linearizable read; its uncommitted writes are discarded when the partition heals. A write whose fate is unknown, because the leader changed or the request timed out, is reported as such (503 or 504), never as a success or a failure, and retrying it under the same session is safe. A torn final write to the log is cut off on restart; corruption anywhere else stops the node rather than silently dropping data.

Planned maintenance costs no failed writes. `POST /v1/leader` moves leadership in about one round trip, and a leader stopped with SIGTERM hands off before it closes its ports, so clients follow the new leader without waiting out an election timeout and without a write ending in an unknown outcome.

This is what `examples/demo.sh` shows on the compose cluster. It runs in CI on every push and fails if a write fails or has an unknown outcome during the transfer and the graceful restart, or if any acknowledged write is lost:

```
== building the client and starting three nodes
node role           term  leader  applied
n1   follower       1     n3      1      
n2   follower       1     n3      1      
n3   leader         1     n3      1      

== planned maintenance under load: 4 clients for 20 s, every write must succeed

== transferring leadership from n3 (term 1) to n1 with POST /v1/leader
HTTP 200 in 25 ms: {"leader":"n1","term":2,"previous":"n3"}
node role           term  leader  applied
n1   leader         2     n1      310    
n2   follower       2     n1      310    
n3   follower       2     n1      317    

== stopping the leader n1 (term 2) with SIGTERM, mid-load
n1 exited after 702 ms
{"ts":"2026-11-21T03:01:35.875527304Z","level":"INFO","node":"n1","event":"handoff","leader":"n2","term":3,"ms":20}
new leader: n2 in term 3, known before n1 exited
node role           term  leader  applied
n1   (down)
n2   leader         3     n2      645    
n3   follower       3     n2      645    

== restarting n1 from its own disk
t=20s acked=1673 unknown=0 errors=0
load done: acked=1673 unknown=0 errors=0
every write succeeded: acked=1673 unknown=0 errors=0

== reading back all 1673 writes with linearizable reads
verify: checked=1673 present=1673 lost=0
node role           term  leader  applied
n1   follower       3     n2      1680   
n2   leader         3     n2      1680   
n3   follower       3     n2      1680   

== write load: 4 clients for 25 s, every acknowledged write recorded

== killing the leader n2 (term 3) with SIGKILL, mid-load
new leader: n3 in term 4 (was n2 in term 3)
node role           term  leader  applied
n1   follower       4     n3      2199   
n2   (down)
n3   leader         4     n3      2202   

== restarting n2 from its own disk
t=23s acked=1935 unknown=0 errors=0
t=24s acked=2023 unknown=0 errors=0
t=25s acked=2095 unknown=0 errors=0
load done: acked=2095 unknown=0 errors=0

== reading back all 2095 acknowledged writes with linearizable reads
verify: checked=2095 present=2095 lost=0
node role           term  leader  applied
n1   follower       4     n3      3780   
n2   follower       4     n3      3780   
n3   leader         4     n3      3780   

== partition: cutting the leader n3 off from its peers
write sent to the isolated n3: HTTP 503 {"error":"leadership changed before the entry was applied; retry with the same Keel-Seq to be safe","outcome":"unknown"}
majority leader: n2 in term 5
write through the majority: acknowledged
node role           term  leader  applied
n1   follower       5     n2      3782   
n2   leader         5     n2      3782   
n3   pre_candidate  4     -       3780   

== healing the partition
node role           term  leader  applied
n1   follower       5     n2      3782   
n2   leader         5     n2      3782   
n3   follower       5     n2      3782   
on n3: the uncommitted minority write is gone (HTTP 404)
on n3: the majority write is present ("kept")

== PASS: no write failed across a leadership transfer and a graceful leader restart; no acknowledged write lost across a leader kill; an isolated leader could not commit
```

## How fast it is, and why

`bench/run.sh local` starts three nodes as separate JVMs on one machine, a 16-core arm64 Mac, with the benchmark clients on the same machine. Values are 100 bytes, each run warms up for 3 s and measures for 15 s, and every client sends its next request as soon as the last one is answered. Nothing failed in any run.

| workload | clients | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| write | 16 | 745 | 22.0 | 41.0 |
| write | 64 | 2,246 | 28.2 | 63.0 |
| write | 256 | 5,766 | 42.5 | 93.2 |
| linearizable read | 16 | 16,484 | 0.75 | 4.74 |
| linearizable read | 64 | 29,267 | 2.11 | 4.10 |
| lease read | 16 | 22,648 | 0.52 | 3.65 |
| lease read | 64 | 31,568 | 1.94 | 4.29 |

A write is acknowledged only after it is on disk on the leader and on at least one follower. On macOS the JDK's `FileChannel.force` asks the drive to flush its cache, which takes about 5 ms here. The leader's and the follower's fsyncs overlap, but under load a write also waits for the round already in progress, so latency is a few fsyncs. Throughput grows with the number of clients because each event-loop round syncs every write that arrived in it with one fsync. Reads skip the log and the disk; a lease read also skips the heartbeat round. With 256 clients the machine itself is saturated by the client processes, and reads fall to about 12,000 per second. Through Docker Desktop on macOS every request also pays for port forwarding, which dominates the numbers, so the table uses local processes.

## What it does not do

All data lives in memory and is snapshotted to disk, so the data set is bounded by the heap. Snapshots are streamed to and from disk and sent in chunks, so they need no memory beyond a few MiB of buffers and have no size limit of their own. A test wipes a follower under load and replaces it with a server that catches up from a 4 GiB snapshot, with all three nodes in one 256 MiB heap. Writing a snapshot still blocks the node for about a second per GiB of state. Covered log segments are deleted on a thread of their own, so compacting the log pauses the node for a few milliseconds at any log size, though writes are slower while the deletions run (bench/RESULTS.md). Only the leader serves lease reads; a follower serves a linearizable read by asking the leader for a read index. Each session allows 64 writes in flight, and writes in flight together may apply in any order. Without `--tls-cert`, peer traffic is authenticated with HMAC-SHA256 but not encrypted and client traffic is plain HTTP, so run it on a private network. Lease reads assume clock rates differ by less than 25% between nodes; ReadIndex, the default, assumes nothing about clocks. Founding nodes started with `--members` must all be given the same list (a cluster started with `--bootstrap` and grown with `--join` needs none), and a node that loses its disk must rejoin under a new id.

docs/DESIGN.md explains the design, the reasons behind it, the failure modes and the trade-offs in detail.

## Working on keel

```sh
./gradlew check                                     # format, Error Prone, tests, 90% line coverage
./gradlew test --tests '*SimulationTest*' -Dkeel.sim.seeds=10000
./gradlew test --tests '*KvSimulationTest*' -Dkeel.sim.seed=1234   # replay one seed
./gradlew test --tests '*KvSimulationTest.historiesAreLinearizableUnderFaults' \
    -Dkeel.sim.seed=1234 -Dkeel.sim.shrink=true      # shrink a failing seed to its causes
bench/run.sh local                                  # benchmark three local JVMs
bench/linux/run.sh                                  # three and five nodes on fixed CPU sets (Linux)
ROUNDS=3 bench/linux/run.sh --compare              # flag numbers >5% worse than bench/baseline.json
TARGET=leader bench/linux/run.sh 5                 # every client on the leader: leader-only reads
TARGET=all bench/linux/run.sh 5                    # clients spread over every node: follower reads
sudo NODE_CPU_QUOTA=0.3 CLIENT_CPUS=2 WARMUP=20s TARGET=all bench/linux/run.sh 5  # nodes capped like small machines
./gradlew linearizabilityBenchmark                  # time the linearizability checker
./gradlew logBenchmark                              # compaction pause and catch-up, 1 to 16 GiB
./gradlew largeTest                                 # a wiped follower's replacement catches up from 4 GiB
scripts/verify-commits.sh                           # run the gate on every commit
scripts/runbook-test.sh                             # run docs/OPERATIONS.md against a local cluster
scripts/upgrade-drill.sh                            # upgrade a loaded cluster from the previous release node by node, rolling one back
scripts/upgrade-guide-test.sh                       # run docs/UPGRADES.md against a local cluster
./gradlew upgradeTest                               # previous-release and new nodes in one cluster, history checked
examples/backup-demo.sh                             # back up, destroy, restore and join on compose
```

The source is organised by layer: `raft` is the algorithm as a deterministic state machine, `replica` drives it, `kv` is the key-value state machine with sessions, `storage` is the disk format, `net` the peer transport, `server` the event loop and HTTP API, and `client` the Java client. `src/examples` holds examples built only on the public client, which the tests run on live clusters. The simulator and the linearizability checker are under `src/test/java/.../sim`.

## License

MIT
