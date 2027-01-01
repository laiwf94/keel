package io.github.laiwf94.keel.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.net.Handshake.Versions;
import io.github.laiwf94.keel.raft.Message;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Negotiation of the peer protocol version in the handshake, and the legacy hello. */
class HandshakeVersionTest {
  static final byte[] SECRET = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);
  static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
  static final Versions OLD = new Versions(3, 3);
  // The release before feature versions, which negotiated up to version 4.
  static final Versions PREVIOUS = new Versions(3, 4);
  static final Versions NEXT = new Versions(3, 6);

  final Map<String, InetSocketAddress> addresses = new ConcurrentHashMap<>();
  final List<PeerTransport> open = new ArrayList<>();

  @AfterEach
  void close() {
    open.forEach(PeerTransport::close);
  }

  /** What each side of one handshake ended with: a session or the exception it threw. */
  record Outcome(
      Handshake.Session dialer,
      Exception dialError,
      Handshake.Session listener,
      Exception acceptError) {}

  static Outcome handshake(Versions dialer, boolean legacy, Versions listener) throws Exception {
    return handshake(dialer, legacy, listener, UnaryOperator.identity(), UnaryOperator.identity());
  }

  /**
   * One handshake over loopback through a relay that passes the hello through {@code hello} and the
   * listener's reply through {@code reply}, as a party in the middle could.
   */
  static Outcome handshake(
      Versions dialer,
      boolean legacy,
      Versions listener,
      UnaryOperator<byte[]> hello,
      UnaryOperator<byte[]> reply)
      throws Exception {
    try (ServerSocket server = new ServerSocket(0, 1, LOOPBACK);
        ServerSocket relay = new ServerSocket(0, 1, LOOPBACK)) {
      AtomicReference<Handshake.Session> accepted = new AtomicReference<>();
      AtomicReference<Exception> acceptError = new AtomicReference<>();
      Thread listenerThread =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket s = server.accept()) {
                      s.setSoTimeout(5_000);
                      accepted.set(
                          Handshake.accept(
                              new DataInputStream(s.getInputStream()),
                              new DataOutputStream(s.getOutputStream()),
                              ClusterId.of("c1"),
                              "b",
                              List.of(SECRET),
                              listener));
                    } catch (IOException | RuntimeException e) {
                      acceptError.set(e);
                    }
                  });
      Thread relayThread =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket d = relay.accept();
                        Socket l = new Socket(LOOPBACK, server.getLocalPort())) {
                      d.setSoTimeout(5_000);
                      l.setSoTimeout(5_000);
                      DataInputStream din = new DataInputStream(d.getInputStream());
                      DataOutputStream dout = new DataOutputStream(d.getOutputStream());
                      DataInputStream lin = new DataInputStream(l.getInputStream());
                      DataOutputStream lout = new DataOutputStream(l.getOutputStream());
                      forward(din, lout, hello);
                      forward(lin, dout, reply);
                      forward(din, lout, UnaryOperator.identity());
                    } catch (IOException ignored) {
                      // One side hung up; closing both sockets passes that on.
                    }
                  });
      Handshake.Session dialed = null;
      Exception dialError = null;
      try (Socket s = new Socket(LOOPBACK, relay.getLocalPort())) {
        s.setSoTimeout(5_000);
        dialed =
            Handshake.dial(
                new DataInputStream(s.getInputStream()),
                new DataOutputStream(s.getOutputStream()),
                ClusterId.of("c1"),
                "a",
                "b",
                List.of(SECRET),
                dialer,
                legacy,
                Handshake.nonce());
      } catch (IOException | RuntimeException e) {
        dialError = e;
      }
      relayThread.join();
      listenerThread.join();
      return new Outcome(dialed, dialError, accepted.get(), acceptError.get());
    }
  }

  private static void forward(DataInputStream in, DataOutputStream out, UnaryOperator<byte[]> f)
      throws IOException {
    byte[] frame = new byte[in.readInt()];
    in.readFully(frame);
    byte[] changed = f.apply(frame);
    out.writeInt(changed.length);
    out.write(changed);
    out.flush();
  }

  static void assertAgreed(Outcome o, int version) {
    assertNull(o.dialError(), () -> "dialer: " + o.dialError());
    assertNull(o.acceptError(), () -> "listener: " + o.acceptError());
    assertEquals(version, o.dialer().version());
    assertEquals(version, o.listener().version());
    assertTrue(Arrays.equals(o.dialer().key(), o.listener().key()), "both sides hold one key");
  }

  @Test
  void bothSidesChooseTheHighestVersionTheyShare() throws Exception {
    assertAgreed(handshake(Versions.SUPPORTED, false, Versions.SUPPORTED), Handshake.MAX_VERSION);
    // A release that speaks one version more meets this one, in either direction, on this one's.
    assertAgreed(handshake(NEXT, false, Versions.SUPPORTED), 5);
    assertAgreed(handshake(Versions.SUPPORTED, false, NEXT), 5);
    assertAgreed(handshake(NEXT, false, NEXT), 6);
    // The previous release, one version less, meets this one on its own version.
    assertAgreed(handshake(PREVIOUS, false, Versions.SUPPORTED), 4);
    assertAgreed(handshake(Versions.SUPPORTED, false, PREVIOUS), 4);
    // A release that dropped versions below 6 meets one that speaks up to 6.
    assertAgreed(handshake(new Versions(6, 7), false, NEXT), 6);
  }

  @Test
  void rangesWithNothingInCommonAreRefused() throws Exception {
    Outcome o = handshake(new Versions(6, 7), false, Versions.SUPPORTED);
    assertInstanceOf(Handshake.Refused.class, o.dialError());
    assertTrue(
        o.acceptError().getMessage().contains("versions 6..7"), o.acceptError().getMessage());
    o = handshake(Versions.SUPPORTED, false, new Versions(6, 6));
    assertInstanceOf(Handshake.Refused.class, o.dialError());
    assertNotNull(o.acceptError());
  }

  @Test
  void aNodeFromBeforeNegotiationRefusesTheNewHelloAndAcceptsTheLegacyOne() throws Exception {
    // A listener that speaks only version 3 behaves as a release from before negotiation did: it
    // hangs up on a hello with a higher version byte, and the dialer sees a refusal.
    Outcome o = handshake(Versions.SUPPORTED, false, OLD);
    assertInstanceOf(Handshake.Refused.class, o.dialError());
    assertTrue(
        o.acceptError().getMessage().contains("versions 3..5, this node 3..3"),
        o.acceptError().getMessage());
    assertAgreed(handshake(Versions.SUPPORTED, true, OLD), 3);
    // An upgraded listener still reads the legacy hello of a node that has not been upgraded.
    assertAgreed(handshake(OLD, true, Versions.SUPPORTED), 3);
    // A release that no longer speaks version 3 refuses it.
    o = handshake(OLD, true, new Versions(4, 4));
    assertInstanceOf(Handshake.Refused.class, o.dialError());
    assertTrue(o.acceptError().getMessage().contains("versions 3,"), o.acceptError().getMessage());
  }

  @Test
  void theLegacyTranscriptIsTheOneVersionThreeNodesCompute() throws Exception {
    // The key of a legacy session is the one a version-3 node derives: HMAC over the transcript
    // without versions. Recompute it from the frames to pin that the legacy path is unchanged.
    AtomicReference<byte[]> helloFrame = new AtomicReference<>();
    AtomicReference<byte[]> replyFrame = new AtomicReference<>();
    Outcome o =
        handshake(
            OLD,
            true,
            Versions.SUPPORTED,
            h -> {
              helloFrame.set(h);
              return h;
            },
            r -> {
              replyFrame.set(r);
              return r;
            });
    assertAgreed(o, 3);
    byte[] h = helloFrame.get();
    byte[] r = replyFrame.get();
    byte[] nonceD = Arrays.copyOfRange(h, h.length - Handshake.NONCE_BYTES, h.length);
    byte[] nonceL = Arrays.copyOfRange(r, r.length - 32 - Handshake.NONCE_BYTES, r.length - 32);
    byte[] id = Handshake.secretId(SECRET);
    byte[] transcript =
        new io.github.laiwf94.keel.codec.ByteWriter()
            .writeString("c1")
            .writeString("c1")
            .writeString("a")
            .writeString("b")
            .writeByte(1)
            .writeRaw(id)
            .writeRaw(id)
            .writeRaw(nonceD)
            .writeRaw(nonceL)
            .toByteArray();
    assertTrue(Arrays.equals(Handshake.hmac(SECRET, "keel-session", transcript), o.dialer().key()));
    assertEquals(3, h[4]);
  }

  @Test
  void aPartyInTheMiddleCannotLowerTheVersion() throws Exception {
    // Rewriting the dialer's highest version from 6 to 5 makes the listener choose 5, but its
    // proof covers the rewritten range, so the dialer refuses it.
    Outcome o =
        handshake(
            NEXT,
            false,
            NEXT,
            h -> {
              byte[] c = h.clone();
              c[4] = 5;
              return c;
            },
            UnaryOperator.identity());
    assertTrue(o.dialError().getMessage().contains("does not know"), o.dialError().getMessage());
    assertNull(o.listener());
    // Rewriting the listener's choice from 6 to 5 breaks its proof in the same way.
    o =
        handshake(
            NEXT,
            false,
            NEXT,
            UnaryOperator.identity(),
            r -> {
              byte[] c = r.clone();
              c[0] = 5;
              return c;
            });
    assertTrue(o.dialError().getMessage().contains("does not know"), o.dialError().getMessage());
    assertNull(o.listener());
    // Stripping the negotiation to make a negotiating dialer's hello look like a legacy one
    // leaves a frame that no longer parses.
    o =
        handshake(
            Versions.SUPPORTED,
            false,
            Versions.SUPPORTED,
            h -> {
              byte[] c = new byte[h.length - 1];
              System.arraycopy(h, 0, c, 0, 4);
              c[4] = 3;
              System.arraycopy(h, 6, c, 5, h.length - 6);
              return c;
            },
            UnaryOperator.identity());
    assertNotNull(o.dialError());
    assertNull(o.listener());
  }

  @Test
  void aListenerMustChooseAVersionTheDialerOffered() throws Exception {
    for (int bad : new int[] {3, 6}) {
      Outcome o =
          handshake(
              Versions.SUPPORTED,
              false,
              Versions.SUPPORTED,
              UnaryOperator.identity(),
              r -> {
                byte[] c = r.clone();
                c[0] = (byte) bad;
                return c;
              });
      assertTrue(
          o.dialError().getMessage().contains("chose protocol version " + bad),
          o.dialError().getMessage());
    }
  }

  @Test
  void malformedVersionBytesAreRefused() throws Exception {
    // Highest version 2 (below anything ever spoken), and a lowest version above the highest.
    for (byte[] versions : new byte[][] {{2, 2}, {4, 5}, {4, 0}}) {
      Outcome o =
          handshake(
              Versions.SUPPORTED,
              false,
              Versions.SUPPORTED,
              h -> {
                byte[] c = h.clone();
                c[4] = versions[0];
                c[5] = versions[1];
                return c;
              },
              UnaryOperator.identity());
      assertInstanceOf(Handshake.Refused.class, o.dialError());
      assertInstanceOf(Handshake.AuthenticationException.class, o.acceptError());
    }
  }

  @Test
  void versionRangesAreChecked() {
    assertThrows(IllegalArgumentException.class, () -> new Versions(0, 3));
    assertThrows(IllegalArgumentException.class, () -> new Versions(4, 3));
    assertThrows(IllegalArgumentException.class, () -> new Versions(3, 256));
    assertTrue(Versions.SUPPORTED.speaksLegacy());
    assertFalse(new Versions(4, 5).speaksLegacy());
    assertEquals(-1, OLD.highestCommon(3, 3));
    assertEquals(Handshake.MAX_VERSION, Versions.SUPPORTED.highestCommon(3, 9));
    assertEquals(4, Versions.SUPPORTED.highestCommon(3, 4));
    // The legacy hello needs a range with version 3; a negotiating one needs a version above it.
    assertThrows(IllegalArgumentException.class, () -> handshakeArgs(new Versions(4, 4), true));
    assertThrows(IllegalArgumentException.class, () -> handshakeArgs(OLD, false));
  }

  private static void handshakeArgs(Versions v, boolean legacy) throws IOException {
    Handshake.dial(
        new DataInputStream(java.io.InputStream.nullInputStream()),
        new DataOutputStream(java.io.OutputStream.nullOutputStream()),
        ClusterId.of("c1"),
        "a",
        "b",
        List.of(SECRET),
        v,
        legacy,
        Handshake.nonce());
  }

  @Test
  void helloFramesMatchTheirGoldenFiles() {
    byte[] nonce = new byte[Handshake.NONCE_BYTES];
    for (int i = 0; i < nonce.length; i++) {
      nonce[i] = (byte) i;
    }
    List<byte[]> ids = List.of(Handshake.secretId(SECRET));
    Golden.check(
        "handshake/hello-v3-legacy.hex",
        Handshake.hello(Versions.SUPPORTED, true, "c1", "a", "b", ids, nonce));
    // The previous release's hello, which this one must keep reading.
    Golden.check(
        "handshake/hello-v3-to-v4.hex",
        Handshake.hello(PREVIOUS, false, "c1", "a", "b", ids, nonce));
    Golden.check(
        "handshake/hello-v3-to-v5.hex",
        Handshake.hello(Versions.SUPPORTED, false, "c1", "a", "b", ids, nonce));
  }

  // --- Transports of different releases on one cluster ---

  PeerTransport transport(String id, Versions versions, List<Message> inbox) throws IOException {
    PeerTransport t =
        new PeerTransport(
            id,
            "c1",
            SECRET,
            new InetSocketAddress(LOOPBACK, 0),
            p -> Optional.ofNullable(addresses.get(p)),
            inbox::add,
            PeerTransport.Options.DEFAULTS);
    t.useVersions(versions);
    t.start();
    addresses.put(id, new InetSocketAddress(LOOPBACK, t.port()));
    open.add(t);
    return t;
  }

  static Message vote(String from, String to, long term) {
    return new Message.VoteRequest(from, to, term, 0, 0, false);
  }

  /**
   * Sends until {@code inbox} holds a message, since messages sent before a connection is made may
   * be dropped.
   */
  static void deliver(PeerTransport from, String self, String to, List<Message> inbox)
      throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    for (int term = 1; inbox.isEmpty() && System.nanoTime() < deadline; term++) {
      from.send(vote(self, to, term));
      Thread.sleep(20);
    }
    assertFalse(inbox.isEmpty(), self + " reached " + to);
  }

  static void await(BooleanSupplier condition, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
      Thread.sleep(10);
    }
  }

  @Test
  void anUpgradedNodeAndAnOldOneTalkInBothDirections() throws Exception {
    List<Message> newIn = new CopyOnWriteArrayList<>();
    List<Message> oldIn = new CopyOnWriteArrayList<>();
    PeerTransport upgraded = transport("a", Versions.SUPPORTED, newIn);
    PeerTransport old = transport("b", OLD, oldIn);
    // The upgraded node's negotiating hello is refused once; its next connection uses the legacy
    // hello and stays on version 3.
    deliver(upgraded, "a", "b", oldIn);
    deliver(old, "b", "a", newIn);
    assertEquals(OptionalInt.of(3), upgraded.protocolVersion("b"));
    assertEquals(OptionalInt.of(3), old.protocolVersion("a"));
    assertEquals(OptionalInt.empty(), upgraded.protocolVersion("c"));
    assertEquals(Map.of("b", 3), upgraded.protocolVersions());
  }

  @Test
  void nodesOfAdjacentReleasesSettleOnTheOlderOnesVersion() throws Exception {
    List<Message> aIn = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    List<Message> cIn = new CopyOnWriteArrayList<>();
    List<Message> pIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", Versions.SUPPORTED, aIn);
    PeerTransport b = transport("b", NEXT, bIn);
    PeerTransport c = transport("c", NEXT, cIn);
    PeerTransport p = transport("p", PREVIOUS, pIn);
    deliver(a, "a", "b", bIn);
    deliver(b, "b", "a", aIn);
    deliver(b, "b", "c", cIn);
    deliver(a, "a", "p", pIn);
    aIn.clear();
    deliver(p, "p", "a", aIn);
    assertEquals(OptionalInt.of(5), a.protocolVersion("b"));
    assertEquals(OptionalInt.of(5), b.protocolVersion("a"));
    assertEquals(OptionalInt.of(6), b.protocolVersion("c"));
    assertEquals(OptionalInt.of(4), a.protocolVersion("p"));
    assertEquals(OptionalInt.of(4), p.protocolVersion("a"));
    assertEquals(Map.of("b", 5, "p", 4), a.protocolVersions());
    assertEquals(Map.of("a", 5, "c", 6), b.protocolVersions());
    assertEquals(0, a.rejectedCount() + b.rejectedCount() + c.rejectedCount() + p.rejectedCount());
  }

  @Test
  void aNodeUpgradedWhileConnectedIsOfferedNegotiationOnTheNextConnection() throws Exception {
    List<Message> aIn = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", Versions.SUPPORTED, aIn);
    PeerTransport old = transport("b", OLD, bIn);
    deliver(a, "a", "b", bIn);
    assertEquals(OptionalInt.of(3), a.protocolVersion("b"));
    // b is replaced by an upgraded node on the same id; a's connection breaks and its next one
    // negotiates the newest version instead of staying on the legacy hello.
    old.close();
    bIn.clear();
    transport("b", Versions.SUPPORTED, bIn);
    deliver(a, "a", "b", bIn);
    await(
        () -> a.protocolVersion("b").equals(OptionalInt.of(Handshake.MAX_VERSION)),
        "the newest version to the new b");
  }

  @Test
  void aConnectionMadeWithTheLegacyHelloNegotiatesAgainOnceThePeerCan() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", Versions.SUPPORTED, new CopyOnWriteArrayList<>());
    a.renegotiateLegacyAfter(Duration.ofMillis(200));
    // b is stopping for its upgrade: its port still takes connections and closes them unread, as a
    // node from before negotiation does with the new hello. So a's next dial sends the legacy one.
    Thread refuser;
    try (ServerSocket stopping = new ServerSocket(0, 50, LOOPBACK)) {
      addresses.put("b", new InetSocketAddress(LOOPBACK, stopping.getLocalPort()));
      refuser =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket c = stopping.accept()) {
                      c.getInputStream().read();
                    } catch (IOException ignored) {
                      // Closed: the refusal is the point.
                    }
                  });
      a.send(vote("a", "b", 1));
      refuser.join(Duration.ofSeconds(10));
    }
    // b comes back on the new release, and a reaches it with the legacy hello: version 3.
    transport("b", Versions.SUPPORTED, bIn);
    deliver(a, "a", "b", bIn);
    assertEquals(OptionalInt.of(3), a.protocolVersion("b"));
    // Past the renegotiation delay, the next send offers negotiation and moves to the newest
    // version.
    for (int term = 2;
        !a.protocolVersion("b").equals(OptionalInt.of(Handshake.MAX_VERSION));
        term++) {
      assertTrue(term < 500, "a stayed on version " + a.protocolVersion("b") + " to the new b");
      a.send(vote("a", "b", term));
      Thread.sleep(20);
    }
    bIn.clear();
    deliver(a, "a", "b", bIn);
  }

  @Test
  void aNodeFromBeforeNegotiationKeepsItsLegacyConnectionThroughRenegotiationAttempts()
      throws Exception {
    List<Message> oldIn = new CopyOnWriteArrayList<>();
    PeerTransport upgraded = transport("a", Versions.SUPPORTED, new CopyOnWriteArrayList<>());
    upgraded.renegotiateLegacyAfter(Duration.ofMillis(50));
    transport("b", OLD, oldIn);
    deliver(upgraded, "a", "b", oldIn);
    long sentBefore = upgraded.sentCount();
    long droppedBefore = upgraded.droppedCount();
    // Every send past the delay tries a negotiating connection, which b refuses; the legacy
    // connection carries every message meanwhile.
    for (int term = 100; term < 130; term++) {
      upgraded.send(vote("a", "b", term));
      Thread.sleep(20);
    }
    await(() -> upgraded.sentCount() >= sentBefore + 30, "30 more messages sent");
    assertEquals(droppedBefore, upgraded.droppedCount(), "no message dropped");
    assertEquals(OptionalInt.of(3), upgraded.protocolVersion("b"));
  }

  /** Sends AppendEntries replies reporting feature version 2 until one arrives. */
  static Message.AppendResponse deliverReply(
      PeerTransport from, String self, String to, List<Message> inbox) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (inbox.isEmpty() && System.nanoTime() < deadline) {
      from.send(new Message.AppendResponse(self, to, 1, true, 5, 0, 0, 0, 1, 2));
      Thread.sleep(20);
    }
    assertFalse(inbox.isEmpty(), self + " reached " + to);
    return (Message.AppendResponse) inbox.get(0);
  }

  @Test
  void aFeatureVersionCrossesOnlyAConnectionThatCarriesIt() throws Exception {
    List<Message> aIn = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    List<Message> pIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", Versions.SUPPORTED, aIn);
    PeerTransport b = transport("b", Versions.SUPPORTED, bIn);
    PeerTransport p = transport("p", PREVIOUS, pIn);
    // Between two nodes of this release the reply carries the sender's version.
    assertEquals(2, deliverReply(b, "b", "a", aIn).features());
    assertEquals(OptionalInt.of(5), b.protocolVersion("a"));
    // To and from the previous release the field is left out, and the reply reads as the base
    // version, as one from a node of that release would.
    aIn.clear();
    assertEquals(1, deliverReply(a, "a", "p", pIn).features());
    assertEquals(1, deliverReply(p, "p", "a", aIn).features());
    assertEquals(OptionalInt.of(4), a.protocolVersion("p"));
    assertEquals(0, a.rejectedCount() + b.rejectedCount() + p.rejectedCount());
  }
}
