package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.kv.KvMachine;
import io.github.laiwf94.keel.raft.Entry;
import io.github.laiwf94.keel.raft.EntryType;
import io.github.laiwf94.keel.raft.SnapshotMeta;
import io.github.laiwf94.keel.storage.Backup;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

/**
 * GET /v1/backup on three real servers that snapshot every 50 entries, so every backup holds a
 * snapshot from the snapshot file and the log after it.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BackupApiTest {
  @TempDir static Path tmp;
  LocalCluster cluster;
  String leader;
  String follower;
  final HttpClient http = HttpClient.newHttpClient();
  KeelClient client;

  @BeforeAll
  void start() throws Exception {
    cluster = new LocalCluster(tmp, 3);
    cluster.clientToken = Optional.of("client-token");
    cluster.adminToken = Optional.of("admin-token");
    cluster.startAll();
    leader = cluster.leaderId();
    follower = cluster.ports.keySet().stream().filter(k -> !k.equals(leader)).findFirst().get();
    client =
        new KeelClient(
            new KeelClient.Options(
                cluster.ports.keySet().stream().map(id -> URI.create(cluster.url(id))).toList(),
                Optional.of("client-token"),
                Duration.ofSeconds(2),
                Duration.ofSeconds(20)));
  }

  @AfterAll
  void stop() {
    client.close();
    cluster.close();
    http.close();
  }

  HttpRequest.Builder req(String node, String path, String token) {
    return HttpRequest.newBuilder(URI.create(cluster.url(node) + path))
        .header("Authorization", "Bearer " + token);
  }

  /**
   * Writes through a client that follows the leader and retries under the same session number, so
   * an election on a slow machine costs a retry instead of failing the test (#97).
   */
  long put(String key, String value) throws Exception {
    return client.put(key, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  HttpResponse<byte[]> backup(String node) throws Exception {
    return http.send(
        req(node, "/v1/backup", "admin-token").GET().build(),
        HttpResponse.BodyHandlers.ofByteArray());
  }

  /** A state machine rebuilt from a backup: its snapshot restored and its entries applied. */
  static KvMachine replay(byte[] backup) throws IOException {
    KvMachine m = new KvMachine(60_000, 1_000);
    Backup.read(
        new ByteArrayInputStream(backup),
        new Backup.Visitor() {
          @Override
          public void snapshot(SnapshotMeta meta, InputStream data) throws IOException {
            m.restore(data);
            m.restored(meta.index());
          }

          @Override
          public void entry(Entry e) {
            if (e.type() == EntryType.COMMAND) {
              m.apply(e.index(), e.data());
            }
          }
        });
    return m;
  }

  static byte[] snapshotOf(KvMachine m) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    m.snapshot(out);
    return out.toByteArray();
  }

  /**
   * The serialized state of a server's state machine at {@code atIndex}, taken on its loop thread.
   * The caller writes nothing after that index, so only the no-op of a new leader can follow it,
   * and a no-op leaves the state machine as it was.
   */
  byte[] serverState(String id, long atIndex) throws Exception {
    NodeLoop loop = cluster.servers.get(id).loop();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (loop.status().appliedIndex() < atIndex && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    CompletableFuture<byte[]> f = new CompletableFuture<>();
    assertTrue(
        loop.execute(
            () -> {
              try {
                if (loop.status().appliedIndex() < atIndex) {
                  throw new IOException(id + " is at " + loop.status().appliedIndex());
                }
                f.complete(snapshotOf((KvMachine) loop.machine()));
              } catch (IOException e) {
                f.completeExceptionally(e);
              }
            }));
    return f.get(10, TimeUnit.SECONDS);
  }

  @Test
  void leaderAndFollowerBackupsRebuildTheStateMachineExactly() throws Exception {
    long last = 0;
    for (int i = 0; i < 130; i++) {
      last = put("quiet/" + i, "value-" + i);
    }
    for (String node : List.of(leader, follower)) {
      HttpResponse<byte[]> r = backup(node);
      assertEquals(200, r.statusCode(), node);
      byte[] body = r.body();
      assertEquals(
          Long.toString(body.length), r.headers().firstValue("Content-Length").orElseThrow());
      assertEquals("application/octet-stream", r.headers().firstValue("Content-Type").get());
      Backup.Verified v = Backup.verify(new ByteArrayInputStream(body));
      Backup.Manifest m = v.manifest();
      assertTrue(m.index() >= last, node + ": backup at " + m.index() + " misses " + last);
      assertEquals(Long.toString(m.index()), r.headers().firstValue("Keel-Backup-Index").get());
      assertTrue(m.snapshotIndex() > 0, node + " backed up a snapshot");
      assertEquals(m.index() - m.snapshotIndex(), m.entries());
      assertEquals(node, m.node());
      assertEquals(cluster.servers.get(node).loop().status().config(), m.config());
      assertTrue(!m.clusterId().isEmpty(), "the manifest names the cluster");

      KvMachine rebuilt = replay(body);
      for (int i = 0; i < 130; i++) {
        assertArrayEquals(
            ("value-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8),
            rebuilt.get("quiet/" + i).orElseThrow().bytes());
      }
      // Nothing else writes, so the server is still at the backup's index: the rebuilt state
      // machine, sessions and clock included, serializes to the same bytes as the server's.
      assertArrayEquals(serverState(node, m.index()), snapshotOf(rebuilt), node);
    }
  }

  /**
   * Backups taken from every node while a client writes hold every write acknowledged before the
   * request and nothing past their own index.
   */
  @Test
  void backupsUnderLoadHoldEveryAcknowledgedWrite() throws Exception {
    Map<String, Long> acked = new ConcurrentHashMap<>();
    AtomicBoolean stop = new AtomicBoolean();
    CompletableFuture<Void> writer =
        CompletableFuture.runAsync(
            () -> {
              try {
                for (int i = 0; !stop.get(); i++) {
                  String key = "load/" + i;
                  acked.put(key, put(key, "v" + i));
                }
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            });
    try {
      int taken = 0;
      for (int round = 0; round < 6; round++) {
        Thread.sleep(150);
        Map<String, Long> before = Map.copyOf(acked);
        String node = cluster.ports.keySet().stream().toList().get(round % 3);
        HttpResponse<byte[]> r = backup(node);
        assertEquals(200, r.statusCode(), node);
        Backup.Manifest m = Backup.verify(new ByteArrayInputStream(r.body())).manifest();
        KvMachine rebuilt = replay(r.body());
        for (Map.Entry<String, Long> e : before.entrySet()) {
          Optional<KvMachine.Value> v = rebuilt.get(e.getKey());
          assertTrue(v.isPresent(), node + " backup at " + m.index() + " lost " + e);
          assertEquals(e.getValue(), v.get().version());
        }
        for (Map.Entry<String, Long> e : acked.entrySet()) {
          Optional<KvMachine.Value> v = rebuilt.get(e.getKey());
          assertEquals(e.getValue() <= m.index(), v.isPresent(), e + " vs " + m.index());
        }
        taken++;
      }
      assertEquals(6, taken);
      assertTrue(acked.size() > 50, acked.size() + " writes during the backups");
    } finally {
      stop.set(true);
      writer.get(30, TimeUnit.SECONDS);
    }
    String metrics =
        http.send(
                req(leader, "/metrics", "client-token").GET().build(),
                HttpResponse.BodyHandlers.ofString())
            .body();
    assertTrue(metrics.contains("keel_backups_total"), metrics);
  }

  @Test
  void backupsNeedTheAdminTokenAndAPlainGet() throws Exception {
    HttpResponse<String> none =
        http.send(
            HttpRequest.newBuilder(URI.create(cluster.url(leader) + "/v1/backup")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(401, none.statusCode());
    HttpResponse<String> client =
        http.send(
            req(leader, "/v1/backup", "client-token").GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(401, client.statusCode());
    HttpResponse<String> post =
        http.send(
            req(leader, "/v1/backup", "admin-token")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(405, post.statusCode());
    HttpResponse<String> param =
        http.send(
            req(leader, "/v1/backup?consistency=stale", "admin-token").GET().build(),
            HttpResponse.BodyHandlers.ofString());
    assertEquals(400, param.statusCode());
    assertTrue(param.body().contains("unknown parameter consistency"), param.body());
  }
}
