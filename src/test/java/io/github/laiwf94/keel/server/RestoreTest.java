package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.kv.Command;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.raft.Configuration;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.HardState;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.RaftNode;
import io.github.laiwf94.keel.raft.Snapshot;
import io.github.laiwf94.keel.raft.SnapshotData;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.raft.Storage;
import io.github.laiwf94.keel.storage.Backup;
import io.github.laiwf94.keel.storage.FileStorage;
import io.github.laiwf94.keel.storage.StorageException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class RestoreTest {
  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  static final Configuration THREE =
      Configuration.ofVoters(
          List.of(
              new Member("n1", "127.0.0.1:7001", "127.0.0.1:8081", true),
              new Member("n2", "127.0.0.1:7002", "127.0.0.1:8082", true),
              new Member("n3", "127.0.0.1:7003", "127.0.0.1:8083", true)));

  static final Member NEW = new Member("r1", "127.0.0.1:9001", "127.0.0.1:9101", true);

  static KvMachine machine() {
    return new KvMachine(60_000, 1_000);
  }

  public static Entry put(long index, long term, String key, String value) {
    return new Entry(
        index,
        term,
        EntryType.COMMAND,
        Command.put(
                index * 10, 0, 0, key, value.getBytes(StandardCharsets.UTF_8), Command.ANY_VERSION)
            .encode());
  }

  /**
   * A backup of cluster "old" at index 40 in term 3: a snapshot at 20 of keys k1 to k19, then a
   * no-op, a configuration change to n1 and n2, and puts of k21 to k40 with k5 overwritten.
   */
  public static byte[] backupBytes() throws IOException {
    return backupBytes(1_700_000_000_000L);
  }

  /** {@link #backupBytes()}, taken at {@code createdAtMs}. */
  public static byte[] backupBytes(long createdAtMs) throws IOException {
    KvMachine state = machine();
    for (int i = 1; i < 20; i++) {
      state.apply(i, put(i, 2, "k" + i, "v" + i).data());
    }
    ByteArrayOutputStream snap = new ByteArrayOutputStream();
    state.snapshot(snap);
    List<Entry> entries = new ArrayList<>();
    entries.add(new Entry(21, 3, EntryType.NOOP, new byte[0]));
    Configuration two = Configuration.ofVoters(THREE.members().subList(0, 2));
    entries.add(new Entry(22, 3, EntryType.CONFIG, two.encode()));
    for (long i = 23; i <= 40; i++) {
      entries.add(put(i, 3, i == 30 ? "k5" : "k" + i, "w" + i));
    }
    Backup.Point p =
        new Backup.Point(
            new SnapshotMeta(20, 2, THREE),
            Optional.of(SnapshotData.of(snap.toByteArray())),
            entries);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Backup.write(out, p, p.manifest("old", "n2", createdAtMs));
    return out.toByteArray();
  }

  Path file(String name, byte[] bytes) throws IOException {
    Path f = tmp.resolve(name);
    Files.write(f, bytes);
    return f;
  }

  /** The state, config, term and cluster id stored in a restored directory. */
  static final class Stored {
    final SnapshotMeta meta;
    final byte[] state;
    final HardState hardState;
    final Optional<String> cluster;

    Stored(SnapshotMeta meta, byte[] state, HardState hardState, Optional<String> cluster) {
      this.meta = meta;
      this.state = state;
      this.hardState = hardState;
      this.cluster = cluster;
    }
  }

  static Stored stored(Path dir) throws IOException {
    try (FileStorage s = new FileStorage(dir)) {
      Storage.State st = s.load();
      assertTrue(st.entries().isEmpty(), "the log after the snapshot is empty");
      Snapshot snap = st.snapshot().orElseThrow();
      byte[] state;
      try (InputStream in = snap.data().open()) {
        state = in.readAllBytes();
      }
      return new Stored(snap.meta(), state, st.hardState(), s.clusterId());
    }
  }

  static byte[] serialized(KvMachine m) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    m.snapshot(out);
    return out.toByteArray();
  }

  /** The parent's entries other than {@code keep}: what a failed restore left behind. */
  static List<String> leftovers(Path parent, String... keep) throws IOException {
    try (Stream<Path> s = Files.list(parent)) {
      return s.map(p -> p.getFileName().toString())
          .filter(n -> !List.of(keep).contains(n))
          .toList();
    }
  }

  @Test
  void writesASingleNodeDirectoryAtTheBackupsIndexWithANewClusterId() throws Exception {
    Path backup = file("old.backup", backupBytes());
    Path data = tmp.resolve("data").resolve("r1");
    KvMachine m = machine();
    Restore.Result r = Restore.restore(backup, data, NEW, Optional.empty(), m);

    assertEquals(40, r.source().index());
    assertEquals(3, r.source().term());
    assertEquals("old", r.source().clusterId());
    assertTrue(r.clusterId().matches("[0-9a-f]{32}"), r.clusterId());
    assertEquals(Configuration.ofVoters(List.of(NEW)), r.config());
    assertEquals(Backup.verify(Files.newInputStream(backup)).sha256(), r.sha256());

    // k1..k19 from the snapshot, k23..k40 from the log (k30's put wrote k5 instead).
    assertEquals(19 + 17, m.size());
    assertEquals("w30", new String(m.get("k5").orElseThrow().bytes(), StandardCharsets.UTF_8));
    assertEquals(30, m.get("k5").orElseThrow().version());
    assertEquals("v19", new String(m.get("k19").orElseThrow().bytes(), StandardCharsets.UTF_8));
    assertEquals(40, m.get("k40").orElseThrow().version());

    Stored s = stored(data);
    assertEquals(new SnapshotMeta(40, 3, Configuration.ofVoters(List.of(NEW))), s.meta);
    assertArrayEquals(serialized(m), s.state);
    assertEquals(r.snapshotBytes(), s.state.length);
    assertEquals(new HardState(3, HardState.NO_VOTE), s.hardState);
    assertEquals(Optional.of(r.clusterId()), s.cluster);
    assertEquals(List.of(), leftovers(data.getParent(), "r1"), "no staging directory is left");

    // A second restore picks another random id.
    Restore.Result again =
        Restore.restore(backup, tmp.resolve("again"), NEW, Optional.empty(), machine());
    assertNotEquals(r.clusterId(), again.clusterId());
  }

  @Test
  void restoresABackupWithoutASnapshotAndPinsAGivenClusterId() throws Exception {
    List<Entry> entries = new ArrayList<>();
    entries.add(new Entry(1, 1, EntryType.CONFIG, THREE.encode()));
    entries.add(new Entry(2, 1, EntryType.NOOP, new byte[0]));
    entries.add(put(3, 1, "only", "one"));
    Backup.Point p =
        new Backup.Point(new SnapshotMeta(0, 0, Configuration.EMPTY), Optional.empty(), entries);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Backup.write(out, p, p.manifest("", "n1", 1L));
    Path backup = file("log-only.backup", out.toByteArray());
    Path data = tmp.resolve("pinned");
    Files.createDirectory(data);
    KvMachine m = machine();
    Restore.Result r = Restore.restore(backup, data, NEW, Optional.of("restored-1"), m);
    assertEquals("restored-1", r.clusterId());
    Stored s = stored(data);
    assertEquals(3, s.meta.index());
    assertEquals(1, s.meta.term());
    assertEquals(Optional.of("restored-1"), s.cluster);
    assertEquals(1, m.size());
  }

  @Test
  void refusesCorruptAndPartialBackupsAndLeavesNothingBehind() throws Exception {
    byte[] good = backupBytes();
    List<byte[]> bad = new ArrayList<>();
    bad.add(new byte[0]);
    bad.add("not a backup at all".getBytes(StandardCharsets.UTF_8));
    for (int cut : new int[] {4, 100, good.length / 2, good.length - 33, good.length - 1}) {
      bad.add(java.util.Arrays.copyOf(good, cut));
    }
    for (int at : new int[] {10, good.length / 3, good.length - 40, good.length - 5}) {
      byte[] flipped = good.clone();
      flipped[at] ^= 0x10;
      bad.add(flipped);
    }
    byte[] padded = java.util.Arrays.copyOf(good, good.length + 1);
    bad.add(padded);

    Path parent = tmp.resolve("out");
    Files.createDirectory(parent);
    for (int i = 0; i < bad.size(); i++) {
      Path backup = file("bad-" + i, bad.get(i));
      KvMachine m = machine();
      assertThrows(
          CodecException.class,
          () -> Restore.restore(backup, parent.resolve("r1"), NEW, Optional.empty(), m),
          "case " + i);
      assertEquals(0, m.size(), "nothing is applied before the whole file is checked");
      assertEquals(List.of(), leftovers(parent), "case " + i);
    }
  }

  @Test
  void checkReplaysWhatARestoreWouldWriteAndRefusesWhatItWouldRefuse() throws Exception {
    Path backup = file("old.backup", backupBytes());
    KvMachine checked = machine();
    Backup.Verified v = Restore.check(backup, checked);
    assertEquals(40, v.manifest().index());
    assertEquals("old", v.manifest().clusterId());
    assertEquals(36, checked.size());

    KvMachine restored = machine();
    Path data = tmp.resolve("r1");
    Restore.Result r = Restore.restore(backup, data, NEW, Optional.empty(), restored);
    assertEquals(r.sha256(), v.sha256());
    assertArrayEquals(serialized(restored), serialized(checked));
    assertArrayEquals(stored(data).state, serialized(checked));

    byte[] cut = java.util.Arrays.copyOf(backupBytes(), 500);
    Path partial = file("partial.backup", cut);
    assertThrows(CodecException.class, () -> Restore.check(partial, machine()));
    byte[] good = backupBytes();
    for (int at : new int[] {10, good.length / 3, good.length / 2, good.length - 40}) {
      byte[] flipped = good.clone();
      flipped[at] ^= 0x10;
      Path damaged = file("flipped-" + at, flipped);
      KvMachine m = machine();
      assertThrows(CodecException.class, () -> Restore.check(damaged, m), "at " + at);
      assertEquals(0, m.size(), "nothing is applied before the whole file is checked");
    }

    Backup.Point empty =
        new Backup.Point(new SnapshotMeta(0, 0, Configuration.EMPTY), Optional.empty(), List.of());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Backup.write(out, empty, empty.manifest("old", "n1", 1L));
    Path nothing = file("empty.backup", out.toByteArray());
    StorageException e =
        assertThrows(StorageException.class, () -> Restore.check(nothing, machine()));
    assertTrue(e.getMessage().contains("no committed entry"), e.getMessage());
  }

  @Test
  void refusesATargetThatIsNotEmptyAnIdOfTheOldClusterAndAnEmptyBackup() throws Exception {
    Path backup = file("old.backup", backupBytes());

    Path full = tmp.resolve("full");
    Files.createDirectories(full);
    Files.writeString(full.resolve("keep-me"), "precious");
    StorageException e =
        assertThrows(
            StorageException.class,
            () -> Restore.restore(backup, full, NEW, Optional.empty(), machine()));
    assertTrue(e.getMessage().contains("not empty"), e.getMessage());
    assertEquals("precious", Files.readString(full.resolve("keep-me")));

    Path aFile = file("a-file", new byte[] {1});
    assertThrows(
        StorageException.class,
        () -> Restore.restore(backup, aFile, NEW, Optional.empty(), machine()));

    Path target = tmp.resolve("same-id");
    e =
        assertThrows(
            StorageException.class,
            () -> Restore.restore(backup, target, NEW, Optional.of("old"), machine()));
    assertTrue(e.getMessage().contains("new id"), e.getMessage());
    assertFalse(Files.exists(target));
    assertThrows(
        IllegalArgumentException.class,
        () -> Restore.restore(backup, target, NEW, Optional.of("bad id!"), machine()));

    Backup.Point empty =
        new Backup.Point(new SnapshotMeta(0, 0, Configuration.EMPTY), Optional.empty(), List.of());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Backup.write(out, empty, empty.manifest("old", "n1", 1L));
    Path nothing = file("empty.backup", out.toByteArray());
    e =
        assertThrows(
            StorageException.class,
            () -> Restore.restore(nothing, target, NEW, Optional.empty(), machine()));
    assertTrue(e.getMessage().contains("no committed entry"), e.getMessage());
    assertFalse(Files.exists(target));
  }

  long putHttp(String url, String key, String value) throws Exception {
    HttpResponse<String> r =
        http.send(
            HttpRequest.newBuilder(URI.create(url + "/v1/kv/" + key))
                .PUT(HttpRequest.BodyPublishers.ofString(value))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(200, r.statusCode(), r.body());
    Matcher m = Pattern.compile("\"version\":(\\d+)").matcher(r.body());
    assertTrue(m.find(), r.body());
    return Long.parseLong(m.group(1));
  }

  HttpResponse<String> get(String url, String path) throws Exception {
    return http.send(
        HttpRequest.newBuilder(URI.create(url + path)).GET().build(),
        HttpResponse.BodyHandlers.ofString());
  }

  /**
   * A backup of a live three-node cluster, restored and started as a cluster of one: it leads at
   * once, serves every key the backup holds with its version, takes new writes after the backup's
   * index, keeps them over a restart, and has a cluster id of its own.
   */
  @Test
  void aRestoredLiveBackupStartsAsAWorkingSingleNodeCluster() throws Exception {
    byte[] body;
    String oldId;
    List<Long> versions = new ArrayList<>();
    try (LocalCluster old = new LocalCluster(tmp.resolve("old"), 3)) {
      old.adminToken = Optional.of("admin-token");
      old.startAll();
      String leader = old.leaderId();
      for (int i = 0; i < 130; i++) {
        versions.add(putHttp(old.url(leader), "live/" + i, "value-" + i));
      }
      String follower =
          old.ports.keySet().stream().filter(k -> !k.equals(leader)).findFirst().orElseThrow();
      HttpResponse<byte[]> r =
          http.send(
              HttpRequest.newBuilder(URI.create(old.url(follower) + "/v1/backup"))
                  .header("Authorization", "Bearer admin-token")
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofByteArray());
      assertEquals(200, r.statusCode());
      body = r.body();
      oldId = Backup.verify(new java.io.ByteArrayInputStream(body)).manifest().clusterId();
    }
    Path backup = file("live.backup", body);

    try (LocalCluster restored = new LocalCluster(tmp.resolve("restored"), 1)) {
      Member member = restored.config.members().get(0);
      KvMachine m = machine();
      Restore.Result r =
          Restore.restore(backup, restored.root.resolve("n1"), member, Optional.empty(), m);
      assertTrue(r.source().snapshotIndex() > 0, "the live backup holds a snapshot");
      assertNotEquals(oldId, r.clusterId());
      // The restored state machine is the one the backup describes, byte for byte.
      assertArrayEquals(BackupApiTest.snapshotOf(BackupApiTest.replay(body)), serialized(m));

      restored.start("n1");
      assertEquals(RaftNode.Role.LEADER, restored.awaitLeader().loop().status().role());
      String url = restored.url("n1");
      HttpResponse<String> status = get(url, "/v1/status");
      assertTrue(status.body().contains("\"cluster_id\":\"" + r.clusterId() + "\""), status.body());
      for (int i = 0; i < 130; i++) {
        HttpResponse<String> v = get(url, "/v1/kv/live/" + i);
        assertEquals(200, v.statusCode(), "live/" + i);
        assertEquals("value-" + i, v.body());
        assertEquals("\"" + versions.get(i) + "\"", v.headers().firstValue("ETag").orElseThrow());
      }
      long next = putHttp(url, "after/restore", "yes");
      assertTrue(next > r.source().index(), next + " follows " + r.source().index());

      restored.stop("n1");
      restored.start("n1");
      restored.awaitLeader();
      assertEquals("yes", get(url, "/v1/kv/after/restore").body());
      assertEquals("value-129", get(url, "/v1/kv/live/129").body());
    }
  }
}
