package io.github.laiwf94.keel.kv;

import static io.github.laiwf94.keel.replica.MachineSnapshots.bytes;
import static io.github.laiwf94.keel.replica.MachineSnapshots.restore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Feature;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/**
 * The cluster feature version in the state machine: the FEATURE command and its snapshot section.
 */
class FeatureVersionTest {
  static byte[] b(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static Result apply(KvMachine m, long index, Command c) {
    return Result.decode(m.apply(index, c.encode()));
  }

  static KvMachine machine(int maxFeatureVersion) {
    return new KvMachine(60_000, 100, new WatchHub(), maxFeatureVersion);
  }

  /** A machine with a key, a session and a key with a TTL, so every snapshot section is there. */
  static KvMachine loaded(int maxFeatureVersion) {
    KvMachine m = machine(maxFeatureVersion);
    apply(m, 1, Command.register(100));
    apply(m, 2, Command.put(100, 1, 1, "k", b("v"), Command.ANY_VERSION));
    apply(m, 3, Command.putWithTtl(100, 0, 0, "t", b("x"), Command.ANY_VERSION, 60_000));
    return m;
  }

  @Test
  void aNewMachineIsAtTheBaseVersion() {
    KvMachine m = new KvMachine(60_000, 100);
    assertEquals(Feature.BASE.version(), m.featureVersion());
    assertEquals(Feature.LATEST, m.maxFeatureVersion());
    assertTrue(m.enabled(Feature.BASE));
    assertFalse(m.enabled(Feature.FEATURE_VERSION));
  }

  @Test
  void theCommandRaisesTheVersionAndNeverLowersIt() {
    KvMachine m = machine(5);
    assertEquals(new Result(Result.Status.OK, 3), apply(m, 1, Command.feature(10, 3)));
    assertEquals(3, m.featureVersion());
    assertTrue(m.enabled(Feature.FEATURE_VERSION));
    // A command for an older version, such as one a former leader proposed late, changes nothing.
    assertEquals(new Result(Result.Status.OK, 3), apply(m, 2, Command.feature(20, 2)));
    assertEquals(3, m.featureVersion());
    assertEquals(new Result(Result.Status.OK, 5), apply(m, 3, Command.feature(30, 5)));
    assertEquals(5, m.featureVersion());
    // Like every command it moves the replicated clock.
    assertEquals(30, m.clock());
  }

  @Test
  void aVersionPastWhatTheReleaseSupportsStopsTheNodeBeforeAnythingChanges() {
    KvMachine m = loaded(2);
    long clock = m.clock();
    byte[] before = bytes(m);
    KvMachine.UnsupportedFeatureException e =
        assertThrows(
            KvMachine.UnsupportedFeatureException.class,
            () -> m.apply(4, Command.feature(clock + 999_999, 3).encode()));
    assertTrue(e.getMessage().contains("feature version 3"), e.getMessage());
    assertTrue(e.getMessage().contains("versions up to 2"), e.getMessage());
    assertEquals(clock, m.clock());
    assertEquals(Feature.BASE.version(), m.featureVersion());
    assertArrayEquals(before, bytes(m));
  }

  @Test
  void theCommandEncodesAndDecodes() {
    Command c = Command.feature(1234, 2);
    assertEquals(Command.Op.FEATURE, c.op());
    assertEquals(2, c.featureVersion());
    assertEquals(0, c.maxExpired());
    assertEquals(0, Command.expire(1, 1).featureVersion());
    byte[] bytes = c.encode();
    assertArrayEquals(
        new ByteWriter().writeByte(7).writeLong(1234).writeInt(2).toByteArray(), bytes);
    Command d = Command.decode(bytes);
    assertEquals(Command.Op.FEATURE, d.op());
    assertEquals(1234, d.timestamp());
    assertEquals(2, d.featureVersion());
    // The base version is never written: it is what a cluster without the command is at.
    for (int bad : new int[] {1, 0, -1}) {
      assertThrows(IllegalArgumentException.class, () -> Command.feature(1, bad));
      byte[] f = new ByteWriter().writeByte(7).writeLong(1).writeInt(bad).toByteArray();
      assertThrows(CodecException.class, () -> Command.decode(f));
    }
    byte[] extra = Arrays.copyOf(bytes, bytes.length + 1);
    assertThrows(CodecException.class, () -> Command.decode(extra));
  }

  @Test
  void aSnapshotAtTheBaseVersionIsWhatTheReleaseBeforeWroteAndAtLaterOnesCarriesIt() {
    KvMachine m = loaded(Feature.LATEST);
    byte[] base = bytes(m);
    // Applying the command adds only the trailing section with the version (the clock is the same,
    // since the command's time is not past it).
    apply(m, 4, Command.feature(100, 2));
    byte[] raised = bytes(m);
    assertArrayEquals(
        new ByteWriter().writeRaw(base).writeInt(2).toByteArray(),
        raised,
        "a raised version adds one section at the end");
    KvMachine copy = machine(Feature.LATEST);
    restore(copy, raised);
    assertEquals(2, copy.featureVersion());
    assertEquals("v", new String(copy.get("k").orElseThrow().bytes(), StandardCharsets.UTF_8));
    assertArrayEquals(raised, bytes(copy));
    // A snapshot from before feature versions restores at the base version, even over a raised one.
    restore(copy, base);
    assertEquals(Feature.BASE.version(), copy.featureVersion());
    assertArrayEquals(base, bytes(copy));
  }

  @Test
  void aSnapshotPastWhatTheReleaseSupportsIsRefusedAndChangesNothing() {
    KvMachine ahead = loaded(3);
    apply(ahead, 4, Command.feature(100, 3));
    byte[] snapshot = bytes(ahead);
    KvMachine m = loaded(2);
    byte[] before = bytes(m);
    assertThrows(KvMachine.UnsupportedFeatureException.class, () -> restore(m, snapshot));
    assertArrayEquals(before, bytes(m));
    assertEquals(Feature.BASE.version(), m.featureVersion());
  }

  @Test
  void aMalformedFeatureSectionIsRefused() {
    byte[] base = bytes(loaded(Feature.LATEST));
    for (int bad : new int[] {1, 0, -7}) {
      byte[] s = new ByteWriter().writeRaw(base).writeInt(bad).toByteArray();
      assertThrows(CodecException.class, () -> restore(machine(Feature.LATEST), s), "" + bad);
    }
    byte[] trailing = new ByteWriter().writeRaw(base).writeInt(2).writeByte(0).toByteArray();
    assertThrows(CodecException.class, () -> restore(machine(Feature.LATEST), trailing));
    byte[] cut = new ByteWriter().writeRaw(base).writeByte(0).writeByte(0).toByteArray();
    assertThrows(CodecException.class, () -> restore(machine(Feature.LATEST), cut));
  }

  @Test
  void aMachineNeedsAFeatureVersionOfOneOrMore() {
    assertThrows(IllegalArgumentException.class, () -> machine(0));
  }
}
