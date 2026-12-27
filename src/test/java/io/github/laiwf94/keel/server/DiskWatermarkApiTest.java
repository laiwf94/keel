package io.github.laiwf94.keel.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.client.KeelClient;
import io.github.laiwf94.keel.client.KeelException;
import io.github.laiwf94.keel.client.Txn;
import io.github.laiwf94.keel.codec.JsonReader;
import io.github.laiwf94.keel.storage.DiskWatermark;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The disk watermark on a real node and a real volume. The node's marks are set in bytes left, just
 * under the space the volume has when the test starts; the test then fills the volume past the high
 * mark with a file of its own, and checks that puts and transactions with puts get 507 while
 * deletes, delete-only transactions, sessions and reads still work, that /readyz, /metrics and the
 * log say why, and that writes are taken again once the file is gone.
 */
class DiskWatermarkApiTest {
  static final long MIB = 1L << 20;
  // The high mark sits this far under the space left at the start, the low mark half as far: room
  // for the node's own files and anything else writing to the volume while the test runs.
  static final long HIGH_MARGIN = 256 * MIB;
  static final long LOW_MARGIN = 128 * MIB;

  @TempDir Path tmp;
  final HttpClient http = HttpClient.newHttpClient();

  HttpResponse<String> send(LocalCluster c, String id, String method, String path, String body)
      throws Exception {
    return http.send(
        HttpRequest.newBuilder(URI.create(c.url(id) + path))
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build(),
        HttpResponse.BodyHandlers.ofString());
  }

  double metric(LocalCluster c, String id, String series) throws Exception {
    for (String line : send(c, id, "GET", "/metrics", "").body().lines().toList()) {
      if (line.startsWith(series + " ")) {
        return Double.parseDouble(line.substring(series.length() + 1));
      }
    }
    throw new AssertionError("no series " + series);
  }

  @SuppressWarnings("unchecked")
  Map<String, Object> readyz(LocalCluster c, String id) throws Exception {
    HttpResponse<String> r = send(c, id, "GET", "/readyz", "");
    assertEquals(200, r.statusCode(), r.body());
    return (Map<String, Object>)
        JsonReader.parse(r.body().getBytes(StandardCharsets.UTF_8), 8, 10_000);
  }

  /** Writes {@code bytes} of incompressible data to {@code file} and forces it to disk. */
  static void fill(Path file, long bytes) throws IOException {
    byte[] chunk = new byte[(int) MIB];
    ThreadLocalRandom.current().nextBytes(chunk);
    try (FileChannel ch =
        FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
      for (long left = bytes; left > 0; left -= chunk.length) {
        ByteBuffer b = ByteBuffer.wrap(chunk, 0, (int) Math.min(chunk.length, left));
        while (b.hasRemaining()) {
          ch.write(b);
        }
      }
      ch.force(true);
    }
  }

  @Test
  void aFullVolumeRefusesPutsWithInsufficientStorageAndResumesBelowTheLowMark() throws Exception {
    long usable = Files.getFileStore(tmp).getUsableSpace();
    long highFree = usable - HIGH_MARGIN;
    long lowFree = usable - LOW_MARGIN;
    try (LocalCluster c = new LocalCluster(tmp.resolve("cluster"), 1)) {
      c.diskMarks =
          DiskWatermark.Marks.of(
              DiskWatermark.Mark.free(highFree), DiskWatermark.Mark.free(lowFree));
      c.startAll();
      String n = c.leaderId();
      try (KeelClient client = FailureTest.client(c)) {
        client.put("keep", "v".getBytes(StandardCharsets.UTF_8));
        client.put("drop", "v".getBytes(StandardCharsets.UTF_8));
        client.put("drop-too", "v".getBytes(StandardCharsets.UTF_8));
        assertEquals(0.0, metric(c, n, "keel_storage_disk_above_high_mark"));
        assertEquals((double) highFree, metric(c, n, "keel_storage_disk_high_mark_free_bytes"));
        assertEquals((double) lowFree, metric(c, n, "keel_storage_disk_low_mark_free_bytes"));
        Map<String, Object> before = readyz(c, n);
        assertEquals(false, ((Map<?, ?>) before.get("disk")).get("writes_refused"));

        // Fill the volume past the high mark.
        Path filler = tmp.resolve("filler");
        long now = Files.getFileStore(tmp).getUsableSpace();
        fill(filler, now - highFree + 64 * MIB);
        FailureTest.await(
            () -> {
              try {
                return send(c, n, "PUT", "/v1/kv/blocked", "v").statusCode() == 507;
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            },
            "a put refused for space");

        HttpResponse<String> put = send(c, n, "PUT", "/v1/kv/blocked", "v");
        assertEquals(507, put.statusCode(), put.body());
        assertTrue(put.body().contains(DiskWatermark.REFUSED), put.body());
        assertTrue(put.body().contains("deletes are still taken"), put.body());
        HttpResponse<String> txn =
            send(
                c,
                n,
                "POST",
                "/v1/txn",
                "{\"puts\":[{\"key\":\"t\",\"value\":\"dg==\"}],\"deletes\":[{\"key\":\"drop\"}]}");
        assertEquals(507, txn.statusCode(), txn.body());
        assertEquals(404, send(c, n, "GET", "/v1/kv/blocked", "").statusCode());
        assertEquals(200, send(c, n, "GET", "/v1/kv/drop", "").statusCode(), "nothing applied");

        // The client gets the refusal as a definite failure, not something to retry.
        KeelException refused =
            org.junit.jupiter.api.Assertions.assertThrows(
                KeelException.class,
                () -> client.put("blocked", "v".getBytes(StandardCharsets.UTF_8)));
        assertEquals(507, refused.status());
        assertFalse(refused.outcomeUnknown());

        // Deletes, delete-only transactions, sessions and reads still work, so space can be freed.
        client.delete("drop");
        client.txn(Txn.create().delete("drop-too"));
        assertEquals(201, send(c, n, "POST", "/v1/sessions", "").statusCode());
        assertTrue(client.get("keep", "linearizable").isPresent());
        assertTrue(client.get("drop", "linearizable").isEmpty());

        Map<String, Object> full = readyz(c, n);
        assertEquals(true, full.get("ready"), "a node refusing writes still serves reads");
        Map<?, ?> disk = (Map<?, ?>) full.get("disk");
        assertEquals(true, disk.get("writes_refused"));
        assertTrue((Long) disk.get("usable_bytes") < highFree, disk.toString());
        assertEquals(highFree + " bytes left", disk.get("high_mark"));
        assertEquals(lowFree + " bytes left", disk.get("low_mark"));
        assertEquals(1.0, metric(c, n, "keel_storage_disk_above_high_mark"));
        assertTrue(metric(c, n, "keel_storage_disk_refused_writes_total") >= 4);
        assertTrue(metric(c, n, "keel_storage_disk_free_bytes") < highFree);
        String logs = c.logs.toString(StandardCharsets.UTF_8);
        assertTrue(logs.contains("\"event\":\"disk_high_watermark\""), logs);

        // Freed, the volume is back under the low mark and writes are taken again.
        Files.delete(filler);
        FailureTest.await(
            () -> {
              try {
                return send(c, n, "PUT", "/v1/kv/blocked", "v").statusCode() == 200;
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            },
            "puts taken again");
        client.put("after", "v".getBytes(StandardCharsets.UTF_8));
        client.txn(Txn.create().put("t", "v".getBytes(StandardCharsets.UTF_8)));
        assertEquals(0.0, metric(c, n, "keel_storage_disk_above_high_mark"));
        assertEquals(false, ((Map<?, ?>) readyz(c, n).get("disk")).get("writes_refused"));
        assertTrue(
            c.logs.toString(StandardCharsets.UTF_8).contains("\"event\":\"disk_low_watermark\""));
      }
    }
  }

  @Test
  void withTheMarksOffNothingAboutDiskIsReported() throws Exception {
    try (LocalCluster c = new LocalCluster(tmp.resolve("cluster"), 1)) {
      c.diskMarks = DiskWatermark.Marks.OFF;
      c.startAll();
      String n = c.leaderId();
      assertEquals(200, send(c, n, "PUT", "/v1/kv/k", "v").statusCode());
      assertFalse(readyz(c, n).containsKey("disk"));
      assertFalse(
          send(c, n, "GET", "/metrics", "").body().contains("keel_storage_disk_above_high_mark"));
    }
  }
}
