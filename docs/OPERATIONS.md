# Operations runbook: backup, verify and restore

This runbook takes a backup of a live cluster, checks it, and turns it into a new cluster of three nodes. It needs nothing but the `keel` command and a shell.

Every command in a `sh` block below runs in CI. `scripts/runbook-test.sh` starts a three-node cluster on one machine, writes to it, and runs the blocks in order in one shell session. Then it checks that the restored cluster holds every write acknowledged before the backup, and that each failure in [When a check fails](#when-a-check-fails) gives the message listed there. The output under each block comes from such a run. Run the script yourself to rehearse the whole procedure:

```
scripts/runbook-test.sh
```

The same procedure on the docker compose cluster, from a backup in a volume outside the cluster to a new three-node cluster, is `docker-compose.restore.yml`; `examples/backup-demo.sh` runs it end to end under load.

## Conventions

- `keel` stands for `java -jar keel-0.1.0.jar`, for example through `alias keel='java -jar /opt/keel/keel-0.1.0.jar'`.
- `keel server` runs in the foreground until it is stopped. Start it the way you start every node, under a service manager or in a terminal of its own. The test starts it in the background and waits until it answers `GET /healthz`.
- The commands run in the directory that holds `secrets/`, `backups/` and `data/`. Change the paths, ids and addresses to yours.
- The cluster to back up is n1, n2 and n3, with client addresses 127.0.0.1:8081 to 8083. The restored cluster is r1, r2 and r3, at 127.0.0.1:8181 to 8183, with peer ports 7101 to 7103.
- The admin token is in `secrets/admin-token`. `keel backup` needs it, and so does `keel server --join`. A node also takes it from `KEEL_ADMIN_TOKEN`, so the restored cluster gets the same token. Give it another token by changing the variable before you start r1.

## Before you start

Point the command line at the cluster, and check that it has a leader and every member votes:

```sh
export KEEL_ENDPOINTS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
export KEEL_ADMIN_TOKEN=$(cat secrets/admin-token)
keel status
keel members
```

```text
{"id":"n1","cluster_id":"dd5acddd3fdc13738c438d8e1c31dbc4","role":"leader","term":1,"leader":"n1","commit_index":2550,"applied_index":2550,"last_index":2550,"snapshot_index":0,"feature_version":2,"max_feature_version":2,"members":[...]}
{"members":[{"id":"n1","peer":"127.0.0.1:7001","client":"127.0.0.1:8081","voter":true},{"id":"n2","peer":"127.0.0.1:7002","client":"127.0.0.1:8082","voter":true},{"id":"n3","peer":"127.0.0.1:7003","client":"127.0.0.1:8083","voter":true}]}
```

## 1. Take a backup

```sh
mkdir -p backups
backup=backups/keel-$(date -u +%Y%m%dT%H%M%SZ).backup
keel backup "$backup" | tee "$backup.txt"
```

```text
backup of cluster dd5acddd3fdc13738c438d8e1c31dbc4 from n1 at index 2550 term 1, sha256 c0d357b1386b0589d274ac17e5cf97f87e4f79198c08d64e0d7e39afa1244bac
wrote 282877 bytes to backups/keel-20261224T053338Z.backup
```

The backup asks the first endpoint that answers. Any node can serve it, the leader or a follower. It holds every write acknowledged before the command started, and writes carry on while it streams. The file appears only once the whole download checks against its SHA-256. It never replaces a file, and only its owner can read it. Keep the two lines it prints beside the backup, as `tee` does here: they record the checksum to check copies against.

Take backups on a schedule, from cron or a timer, and keep several. A backup is the latest snapshot plus the log after it, so it grows with the data and with the writes since that snapshot.

## 2. Verify the backup

`keel check-backup` reads the file as `keel restore` would: it checks it to its SHA-256 and replays it in memory. It writes nothing and does not talk to the cluster. `--max-age` refuses a backup older than the schedule allows, which catches a backup job that stopped running:

```sh
keel check-backup "$backup" --max-age 26h | tee "$backup.check"
```

```text
backup of cluster dd5acddd3fdc13738c438d8e1c31dbc4 from n1 at index 2550 term 1, sha256 c0d357b1386b0589d274ac17e5cf97f87e4f79198c08d64e0d7e39afa1244bac
taken 2026-12-24T05:33:38.829Z, 0s ago; snapshot at index 0 (0 bytes) and 2550 log entries after it
members n1, n2, n3
holds 2541 keys; keel restore will take it
```

Copy the backup off the cluster's machines, and check the copy against the checksum recorded when it was taken. `--sha256` refuses a copy that differs from that backup, even if the copy is a whole backup itself:

```sh
mkdir -p offsite
cp "$backup" offsite/
sha=$(sed -nE 's/.* sha256 ([0-9a-f]{64})$/\1/p' "$backup.txt")
keel check-backup "offsite/$(basename "$backup")" --sha256 "$sha"
```

The output is the same four lines. The exit code is 0 only if every check passed, so a script can rely on it alone.

## 3. Restore into a new cluster

<!-- runbook-test: lose_old_cluster -->

The old cluster is gone, or it must not be touched. A restore makes a new cluster of one node from the backup, and the other nodes join it. The new cluster has its own id and its own secret, so its nodes and the old ones refuse each other even if both run. Make a secret for it, and write the first node's data directory:

```sh
mkdir -p secrets data
openssl rand -hex 24 > secrets/restored-secret
keel restore "$backup" --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 \
  --data data/r1 --cluster-id keel-restored-1
```

```text
backup of cluster dd5acddd3fdc13738c438d8e1c31dbc4 from n1 at index 2550 term 1, sha256 c0d357b1386b0589d274ac17e5cf97f87e4f79198c08d64e0d7e39afa1244bac
restored 2541 keys into data/r1 for cluster keel-restored-1 with the single member r1
start it with: keel server --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1 --cluster-id keel-restored-1 and the new cluster's --secret
```

`--members` names this node alone. `--cluster-id` is optional: without it the restore picks a random id. Naming one lets every command below say it. The restore checks the whole file before it writes anything. It writes the directory under a temporary name and renames it into place, so `data/r1` either holds the whole restore or does not exist. If the old cluster ran with other `--session-timeout` or `--max-sessions` than the defaults, pass the same values here.

Start r1 with the command the restore printed, plus its bind addresses and the new secret. It leads at once, as a cluster of one, and carries on from the backup's index:

```sh
keel server --id r1 --members r1@127.0.0.1:7101@127.0.0.1:8181 --data data/r1 \
  --cluster-id keel-restored-1 --peer-bind 127.0.0.1:7101 --http-bind 127.0.0.1:8181 \
  --secret-file secrets/restored-secret
```

Point the command line at it, and compare its keys with the count `check-backup` gave:

```sh
export KEEL_ENDPOINTS=http://127.0.0.1:8181
keel status
echo "backup: $(sed -nE 's/^holds ([0-9]+) keys.*/\1/p' "$backup.check") keys," \
  "restored cluster: $(keel scan --keys-only | wc -l) keys"
```

```text
{"id":"r1","cluster_id":"keel-restored-1","role":"leader","term":2,"leader":"r1","commit_index":2551,"applied_index":2551,"last_index":2551,"snapshot_index":2550,"feature_version":2,"max_feature_version":2,"members":[{"id":"r1","peer":"127.0.0.1:7101","client":"127.0.0.1:8181","voter":true}]}
backup: 2541 keys, restored cluster: 2541 keys
```

The counts match unless keys with a TTL expired since the backup.

## 4. Grow back to three nodes

Start each further node with an empty data directory and `--join`. It asks r1 to add it as a learner, catches up, and is promoted to voter. `--join` takes the admin token from `KEEL_ADMIN_TOKEN` here:

```sh
keel server --id r2 --join http://127.0.0.1:8181 --data data/r2 \
  --peer-bind 127.0.0.1:7102 --http-bind 127.0.0.1:8182 --secret-file secrets/restored-secret
keel server --id r3 --join http://127.0.0.1:8181 --data data/r3 \
  --peer-bind 127.0.0.1:7103 --http-bind 127.0.0.1:8183 --secret-file secrets/restored-secret
```

Wait until all three vote. A join takes a few seconds, or longer for a large state:

```sh
for _ in $(seq 120); do
  [ "$(keel members | grep -o '"voter":true' | wc -l)" -eq 3 ] && break
  sleep 1
done
keel members
```

```text
{"members":[{"id":"r1","peer":"127.0.0.1:7101","client":"127.0.0.1:8181","voter":true},{"id":"r2","peer":"127.0.0.1:7102","client":"127.0.0.1:8182","voter":true},{"id":"r3","peer":"127.0.0.1:7103","client":"127.0.0.1:8183","voter":true}]}
```

Then point clients at the new cluster, and check that it takes a write:

```sh
export KEEL_ENDPOINTS=http://127.0.0.1:8181,http://127.0.0.1:8182,http://127.0.0.1:8183
keel put restored-at "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
keel status --endpoints http://127.0.0.1:8183
```

```text
version 2556
{"id":"r3","cluster_id":"keel-restored-1","role":"follower","term":2,"leader":"r1","commit_index":2556,"applied_index":2556,"last_index":2556,"snapshot_index":2550,"feature_version":2,"max_feature_version":2,"members":[...]}
```

Take a backup of the new cluster as soon as it serves, as in step 1. Backups of the old cluster still restore, but they do not hold the writes made since.

## When a check fails

Every command exits 0 only on success, and with 1 and a line starting `keel:` on stderr otherwise (2 for a mistake in the command line).

| Message | Meaning | What to do |
| --- | --- | --- |
| `keel check-backup` or `keel restore`: `refusing FILE: truncated input: ...`, `refusing FILE: backup SHA-256 does not match its contents` or another reason | The file is cut short or damaged. | Take another backup, or use an older one that checks. |
| `keel check-backup`: `refusing FILE: its SHA-256 is X, not the expected Y` | A whole backup, but not the one whose checksum you gave, or the copy came from another file. | Copy the backup again from where it was taken. |
| `keel check-backup`: `refusing FILE: it was taken 3d ago, more than --max-age 26h` | The backup is older than the schedule allows. | Check the backup job, then take a backup by hand. |
| `keel backup`: `FILE already exists; a backup never replaces a file` | The target is there already. | Name a new file. |
| `keel restore`: `DIR is not empty; a restore writes a new data directory and replaces nothing` | The data directory is in use. | Name a new or empty directory. |
| `keel restore`: `the restored cluster needs a new id, not the backed-up cluster's ID` | `--cluster-id` names the old cluster. | Choose another id, or leave it out. |

`scripts/runbook-test.sh` produces each of these messages once the runbook has run, and fails if one of them changes.
