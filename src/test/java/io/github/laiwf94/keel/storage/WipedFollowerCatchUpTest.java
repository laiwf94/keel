package io.github.laiwf94.keel.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A follower whose directory is wiped while the cluster takes writes is replaced by a server that
 * catches up from the leader's snapshot; see {@link WipedFollowerCatchUp}. The small case runs with
 * every {@code check}; the 4 GiB case is tagged {@code large} and runs with {@code ./gradlew
 * largeTest} (its own CI job), because it writes 8 GiB to disk.
 */
class WipedFollowerCatchUpTest {
  @TempDir Path tmp;

  /** The checks every run must pass, whatever its size. */
  static void assertCaughtUp(WipedFollowerCatchUp.Result r, long filler) {
    String s = r.toString();
    assertTrue(r.snapshotIndex() > 0, s);
    assertTrue(r.snapshotBytes() > filler, s);
    assertEquals(1, r.leaderSnapshots(), s);
    assertTrue(r.wipedAtIndex() > r.snapshotIndex(), s);
    // Every write was committed and applied, with the follower gone and while it caught up.
    assertEquals(0, r.writesFailed(), s);
    assertEquals(r.writesProposed(), r.writesApplied(), s);
    assertTrue(r.writesWhileCatchingUp() > 0, s);
    assertTrue(r.leaderHeld(), s);
    // The follower got there through one snapshot, sent in chunks, and nothing else restored.
    assertEquals(0, r.restoresN2(), s);
    assertEquals(1, r.restoresN4(), s);
    assertEquals(r.snapshotBytes(), r.n4SnapshotBytes(), s);
    assertTrue(r.chunksSent() >= Math.max(1, filler >> 20), s);
    assertTrue(r.appliedN4() > r.snapshotIndex(), s);
    assertEquals(r.appliedN1(), r.appliedN2(), s);
    assertEquals(r.appliedN1(), r.appliedN4(), s);
    // n3 is out of the configuration and n4, which replaced it, votes.
    assertTrue(r.n3Removed(), s);
    assertTrue(r.n4Voter(), s);
    assertTrue(r.statesMatch(), s);
  }

  @Test
  void aWipedFollowerCatchesUpFromAStreamedSnapshotUnderLoad() throws Exception {
    long filler = 16L << 20;
    WipedFollowerCatchUp.Result r =
        WipedFollowerCatchUp.run(
            tmp, new WipedFollowerCatchUp.Options(filler, 64 << 10, 4, 128, 2000, 20, 20));
    assertCaughtUp(r, filler);
    // 16 MiB in 64 KiB chunks.
    assertTrue(r.chunksSent() >= 256, r.toString());
    assertTrue(Files.size(tmp.resolve("n4/snapshot")) > filler);
    assertTrue(Files.notExists(tmp.resolve("n3")));
    // n2 never snapshots, so only n1 and n4 hold a copy.
    assertTrue(Files.notExists(tmp.resolve("n2/snapshot")));
  }

  @Test
  void optionsAreChecked() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(-1, 1, 1, 1, 1, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 0, 1, 1, 1, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 1, 0, 1, 1, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 1, 1, 0, 1, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 1, 1, 1, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 1, 1, 1, 1, -1, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new WipedFollowerCatchUp.Options(0, 1, 1, 1, 1, 0, -1));
  }

  /** Reads one {@code name=number} field from a printed result. */
  static long field(String text, String name) {
    Matcher m = Pattern.compile("\\b" + name + "=(-?\\d+)").matcher(text);
    assertTrue(m.find(), name + " missing in " + text);
    return Long.parseLong(m.group(1));
  }

  /**
   * The roadmap's bound: three nodes in one JVM with a 256 MiB heap, a follower wiped mid-load, and
   * a 4 GiB snapshot streamed from the leader's state machine to the follower's. Holding the
   * snapshot, or even one node's share of it, in memory anywhere on the way would run out of heap.
   */
  @Test
  @Tag("large")
  void aWipedFollowerCatchesUpFromA4GibSnapshotWithA256MibHeap() throws Exception {
    long filler = 4L << 30;
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>();
    cmd.add(java);
    cmd.add("-Xmx256m");
    cmd.add("-cp");
    cmd.add(System.getProperty("java.class.path"));
    cmd.add(WipedFollowerCatchUp.class.getName());
    cmd.add(tmp.toString());
    cmd.add(Long.toString(filler));
    cmd.add(Integer.toString(1 << 20));
    cmd.add("8");
    cmd.add("128");
    cmd.add("60000");
    cmd.add("50");
    cmd.add("50");
    ProcessBuilder pb = new ProcessBuilder(cmd);
    pb.redirectErrorStream(true);
    Process p = pb.start();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (InputStream in = p.getInputStream()) {
      in.transferTo(out);
    }
    assertTrue(p.waitFor(20, TimeUnit.MINUTES));
    String text = out.toString(StandardCharsets.UTF_8);
    System.out.println(text);
    assertEquals(0, p.exitValue(), text);
    assertTrue(text.contains("statesMatch=true"), text);
    assertTrue(text.contains("leaderHeld=true"), text);
    assertEquals(0, field(text, "writesFailed"), text);
    assertEquals(field(text, "writesProposed"), field(text, "writesApplied"), text);
    assertTrue(field(text, "writesWhileCatchingUp") > 0, text);
    assertEquals(1, field(text, "leaderSnapshots"), text);
    assertEquals(0, field(text, "restoresN2"), text);
    assertEquals(1, field(text, "restoresN4"), text);
    assertTrue(field(text, "n4SnapshotBytes") > filler, text);
    assertTrue(field(text, "chunksSent") >= 4096, text);
    assertEquals(field(text, "appliedN1"), field(text, "appliedN2"), text);
    assertEquals(field(text, "appliedN1"), field(text, "appliedN4"), text);
    assertTrue(text.contains("n3Removed=true"), text);
    assertTrue(text.contains("n4Voter=true"), text);
    assertTrue(field(text, "maxHeap") <= 256L << 20, text);
    assertTrue(field(text, "peakHeapBytes") < 256L << 20, text);
  }
}
