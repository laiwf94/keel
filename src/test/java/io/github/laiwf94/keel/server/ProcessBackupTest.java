package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeyValue;
import io.github.laiwf94.keel.client.Scan;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.storage.Backup;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Backups of three separate JVMs taken with {@code keel backup} while writers load the cluster and
 * leadership keeps moving, by transfer and by SIGKILL. Every backup is checked against the
 * acknowledged writes, then restored with {@code keel restore} into a new single-node cluster whose
 * keys must be exactly the live cluster's history up to the backup's index.
 */
class ProcessBackupTest {
  private static final int BACKUPS = 6;

  @TempDir Path tmp;

  /** A key's version and value, as the live and the restored clusters serve it. */
  record Held(long version, String value) {}

  static Map<String, Held> everyKey(KeelClient k) throws Exception {
    Map<String, Held> all = new TreeMap<>();
    for (KeyValue kv : k.scanAll(Scan.prefix(""))) {
      all.put(kv.key(), new Held(kv.version(), kv.text()));
    }
    return all;
  }

  static KeelClient clientOf(URI endpoint) {
    return new KeelClient(
        new KeelClient.Options(
            List.of(endpoint), Optional.empty(), Duration.ofSeconds(1), Duration.ofSeconds(30)));
  }

  /** A backup file with its manifest and the writes acknowledged before it was requested. */
  record Taken(Path file, Backup.Manifest manifest, Map<String, Long> before) {}

  /**
   * Moves leadership until {@code stop}: odd rounds ask the leader to hand off, even rounds kill it
   * with SIGKILL and restart it from its files.
   */
  static Thread chaos(
      ProcessCluster c, AtomicBoolean stop, AtomicInteger changes, AtomicReference<Throwable> err) {
    return Thread.ofPlatform()
        .start(
            () -> {
              try {
                for (int round = 1; !stop.get(); round++) {
                  String leader = c.leader();
                  if (round % 2 == 1) {
                    c.transfer(leader, null);
                  } else {
                    c.procs.get(leader).destroyForcibly().waitFor();
                    Thread.sleep(300);
                    c.launch(leader);
                  }
                  changes.incrementAndGet();
                  Thread.sleep(400);
                }
              } catch (Throwable t) {
                err.set(t);
              }
            });
  }

  @Test
  void backupsTakenWhileLeadershipMovesRestoreToTheAcknowledgedHistory() throws Exception {
    try (ProcessCluster c = new ProcessCluster(tmp, 3).startAll()) {
      c.leader();
      List<String> ids = List.copyOf(c.ports.keySet());
      FailureTest.Writers w = new FailureTest.Writers(c::client, 4);
      AtomicBoolean stop = new AtomicBoolean();
      AtomicInteger changes = new AtomicInteger();
      AtomicReference<Throwable> chaosError = new AtomicReference<>();
      Thread.sleep(500);
      Thread mover = chaos(c, stop, changes, chaosError);

      List<Taken> taken = new ArrayList<>();
      int changesBefore = changes.get();
      try {
        for (int i = 0; i < BACKUPS; i++) {
          Thread.sleep(300);
          // Each backup asks another node first and falls back to the others, so a backup whose
          // node is killed meanwhile is taken again elsewhere.
          List<String> order = new ArrayList<>();
          for (int j = 0; j < ids.size(); j++) {
            order.add(c.url(ids.get((i + j) % ids.size())).toString());
          }
          Path file = tmp.resolve("backups").resolve("b" + i + ".backup");
          Map<String, Long> before = Map.copyOf(w.versions);
          ProcessCluster.Run r =
              ProcessCluster.run(
                  tmp.resolve("backup-" + i + ".log"),
                  "backup",
                  file.toString(),
                  "--endpoints",
                  String.join(",", order),
                  "--admin-token",
                  ProcessCluster.ADMIN_TOKEN);
          assertEquals(0, r.code(), r.output() + c.logs());
          Backup.Manifest m;
          try (InputStream in = Files.newInputStream(file)) {
            m = Backup.verify(in).manifest();
          }
          assertTrue(
              r.output().contains(" at index " + m.index() + " term " + m.term() + ","),
              r.output());
          taken.add(new Taken(file, m, before));

          // Every write acknowledged before the request is in the backup at its version, and of
          // the writes acknowledged by now, exactly those at or below the backup's index.
          KvMachine replayed = BackupApiTest.replay(Files.readAllBytes(file));
          for (Map.Entry<String, Long> e : before.entrySet()) {
            Optional<KvMachine.Value> v = replayed.get(e.getKey());
            assertTrue(v.isPresent(), "backup " + i + " at " + m.index() + " lost " + e);
            assertEquals(e.getValue(), v.get().version(), e.getKey());
          }
          for (Map.Entry<String, Long> e : Map.copyOf(w.versions).entrySet()) {
            assertEquals(
                e.getValue() <= m.index(),
                replayed.get(e.getKey()).isPresent(),
                e + " against backup " + i + " at " + m.index());
          }
        }
      } finally {
        stop.set(true);
        mover.join();
      }
      if (chaosError.get() != null) {
        throw new AssertionError("moving leadership failed" + c.logs(), chaosError.get());
      }
      int during = changes.get() - changesBefore;
      assertTrue(during >= 4, "only " + during + " leader changes during the backups");
      Set<Long> terms = new HashSet<>();
      taken.forEach(t -> terms.add(t.manifest().term()));
      assertTrue(terms.size() >= 3, "the backups came from terms " + terms);

      c.leader();
      Thread.sleep(300);
      w.close();
      assertTrue(w.acked.size() > 100, "only " + w.acked.size() + " writes acknowledged");
      FailureTest.verifyAll(c::client, w.acked);
      Map<String, Held> live;
      try (KeelClient k = c.client()) {
        live = everyKey(k);
      }
      for (Map.Entry<String, Long> e : w.versions.entrySet()) {
        assertEquals(e.getValue(), live.get(e.getKey()).version(), e.getKey());
      }

      for (int i = 0; i < taken.size(); i++) {
        verifyRestore(i, taken.get(i), live);
      }
    }
  }

  /**
   * Restores a backup into a new single-node cluster in a JVM of its own and checks that it serves
   * exactly the live cluster's keys at or below the backup's index, with their versions and values,
   * then takes a write after that index.
   */
  void verifyRestore(int i, Taken t, Map<String, Held> live) throws Exception {
    long index = t.manifest().index();
    Map<String, Held> expected = new LinkedHashMap<>();
    live.forEach(
        (k, v) -> {
          if (v.version() <= index) {
            expected.put(k, v);
          }
        });
    for (String key : t.before().keySet()) {
      assertTrue(expected.containsKey(key), key + " acknowledged before backup " + i);
    }

    String id = "r" + i;
    int peer = LocalCluster.freePort();
    int http = LocalCluster.freePort();
    String member = id + "@127.0.0.1:" + peer + "@127.0.0.1:" + http;
    Path data = tmp.resolve("restored").resolve(id);
    ProcessCluster.Run r =
        ProcessCluster.run(
            tmp.resolve("restore-" + i + ".log"),
            "restore",
            t.file().toString(),
            "--id",
            id,
            "--members",
            member,
            "--data",
            data.toString());
    assertEquals(0, r.code(), r.output());
    assertTrue(
        r.output().contains("restored " + expected.size() + " keys into "),
        "backup " + i + " at " + index + ": " + r.output());
    String prefix = "start it with: keel server ";
    String suffix = " and the new cluster's --secret";
    String line = r.output().lines().filter(l -> l.startsWith(prefix)).findFirst().orElseThrow();
    List<String> argv = new ArrayList<>(List.of("server"));
    argv.addAll(
        List.of(line.substring(prefix.length(), line.length() - suffix.length()).split(" ")));
    argv.addAll(
        List.of(
            "--secret",
            "the restored cluster's secret",
            "--peer-bind",
            "127.0.0.1:" + peer,
            "--http-bind",
            "127.0.0.1:" + http,
            "--tick-ms",
            "10"));
    Path log = tmp.resolve(id + ".log");
    Process server = ProcessCluster.main(log, argv);
    try (KeelClient k = clientOf(URI.create("http://127.0.0.1:" + http))) {
      Map<String, Held> restored = everyKey(k);
      assertEquals(
          expected,
          restored,
          "backup " + i + " at " + index + " restored another history\n" + Files.readString(log));
      long after = k.put("after-restore", "x".getBytes(StandardCharsets.UTF_8));
      assertTrue(after > index, "a write after the restore at " + after + " <= " + index);
      assertArrayEquals(
          "x".getBytes(StandardCharsets.UTF_8),
          k.get("after-restore", "linearizable").orElseThrow().value());
    } finally {
      server.destroyForcibly().waitFor();
    }
  }
}
