package io.github.laiwf94.keel.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.raft.Message;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeerTransportTest {
  static final byte[] SECRET = "correct horse battery staple".getBytes(StandardCharsets.UTF_8);
  static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
  static final InetSocketAddress ANY = new InetSocketAddress(LOOPBACK, 0);

  @TempDir static Path pkiDir;

  // Nodes a and b, plus certificates that must be refused, all from CA "one"; node x from CA
  // "two", which "one" does not trust.
  static Tls.Files certA;
  static Tls.Files certB;
  static Tls.Files expired;
  static Tls.Files notYetValid;
  static Tls.Files otherCa;
  static Tls.Files selfSigned;

  @BeforeAll
  static void makeCertificates() throws IOException {
    TestPki one = TestPki.ca(pkiDir.resolve("one"), "one");
    certA = one.issue("a");
    certB = one.issue("b");
    expired = one.issue("old", "-10d", 1);
    notYetValid = one.issue("early", "+5d", 30);
    TestPki two = TestPki.ca(pkiDir.resolve("two"), "two");
    otherCa = two.issue("x");
    // A certificate signed by nobody one trusts, presented with one's CA as its trust anchor.
    selfSigned = TestPki.ca(pkiDir.resolve("self"), "self").selfSigned(one.caCert());
  }

  final Map<String, InetSocketAddress> addresses = new ConcurrentHashMap<>();
  final List<PeerTransport> open = new CopyOnWriteArrayList<>();

  PeerTransport transport(String id, String cluster, byte[] secret, List<Message> inbox)
      throws IOException {
    return transport(id, cluster, secret, inbox, PeerTransport.Options.DEFAULTS);
  }

  PeerTransport transport(
      String id, String cluster, byte[] secret, List<Message> inbox, PeerTransport.Options o)
      throws IOException {
    PeerTransport t =
        new PeerTransport(
            id, cluster, secret, ANY, p -> Optional.ofNullable(addresses.get(p)), inbox::add, o);
    t.start();
    addresses.put(id, new InetSocketAddress(LOOPBACK, t.port()));
    open.add(t);
    return t;
  }

  PeerTransport tlsTransport(String id, Tls.Files files, List<Message> inbox) throws IOException {
    PeerTransport t =
        new PeerTransport(
            id,
            "c1",
            SECRET,
            ANY,
            p -> Optional.ofNullable(addresses.get(p)),
            inbox::add,
            PeerTransport.Options.DEFAULTS,
            Optional.of(Tls.load(files)));
    t.start();
    addresses.put(id, new InetSocketAddress(LOOPBACK, t.port()));
    open.add(t);
    return t;
  }

  @AfterEach
  void closeAll() {
    open.forEach(PeerTransport::close);
  }

  static void await(BooleanSupplier cond, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!cond.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for " + what);
      }
      Thread.sleep(5);
    }
  }

  static Message vote(String from, String to, long term) {
    return new Message.VoteRequest(from, to, term, 0, 0, false);
  }

  @Test
  void peersExchangeMessagesInBothDirections() throws Exception {
    List<Message> aIn = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", "c1", SECRET, aIn);
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    for (int i = 1; i <= 500; i++) {
      a.send(vote("a", "b", i));
    }
    b.send(vote("b", "a", 1));
    await(() -> bIn.size() == 500 && aIn.size() == 1, "delivery");
    for (int i = 0; i < 500; i++) {
      assertEquals(i + 1, bIn.get(i).term(), "order within a connection is kept");
    }
    assertEquals(501, a.sentCount() + b.sentCount());
    assertEquals(500, b.receivedCount());
  }

  @Test
  void wrongSecretOrClusterIsRefused() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    PeerTransport wrongSecret =
        transport(
            "a", "c1", "another sixteen byte secret".getBytes(StandardCharsets.UTF_8), List.of());
    wrongSecret.send(vote("a", "b", 1));
    await(() -> b.rejectedCount() >= 1, "rejection");
    addresses.remove("a");
    PeerTransport wrongCluster = transport("x", "c2", SECRET, List.of());
    wrongCluster.send(vote("x", "b", 1));
    await(() -> b.rejectedCount() >= 2, "rejection");
    Thread.sleep(100);
    assertTrue(bIn.isEmpty());
    await(() -> wrongSecret.droppedCount() >= 1, "drop on the sender");
  }

  PeerTransport transport(String id, ClusterId cluster, List<Message> inbox) throws IOException {
    PeerTransport t =
        new PeerTransport(
            id,
            cluster,
            List.of(SECRET),
            ANY,
            p -> Optional.ofNullable(addresses.get(p)),
            inbox::add,
            PeerTransport.Options.DEFAULTS,
            Optional.empty());
    t.start();
    addresses.put(id, new InetSocketAddress(LOOPBACK, t.port()));
    open.add(t);
    return t;
  }

  @Test
  void aClusterMismatchIsCountedOnTheListener() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    PeerTransport x = transport("x", "c2", SECRET, List.of());
    x.send(vote("x", "b", 1));
    await(() -> b.clusterMismatchCount() == 1, "mismatch on the listener");
    await(() -> x.droppedCount() >= 1, "drop on the dialer");
    assertEquals(Optional.of("c1"), b.clusterId());
    assertEquals(Optional.of("c2"), x.clusterId());
    assertTrue(bIn.isEmpty());
  }

  @Test
  void anUnboundListenerAdoptsTheDialersClusterAndThenRefusesOthers() throws Exception {
    List<String> stored = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", ClusterId.of(Optional.empty(), stored::add), bIn);
    assertEquals(Optional.empty(), b.clusterId());
    PeerTransport a = transport("a", "c1", SECRET, List.of());
    a.send(vote("a", "b", 1));
    await(() -> bIn.size() == 1, "delivery to the unbound node");
    assertEquals(Optional.of("c1"), b.clusterId());
    assertEquals(List.of("c1"), stored, "the id is stored once, before any message is accepted");

    // Bound now: a node of another cluster that knows the secret is refused.
    PeerTransport x = transport("x", "c2", SECRET, List.of());
    x.send(vote("x", "b", 1));
    await(() -> b.clusterMismatchCount() == 1, "mismatch");
    // And b dials others as a member of c1.
    List<Message> cIn = new CopyOnWriteArrayList<>();
    transport("c", "c1", SECRET, cIn);
    b.send(vote("b", "c", 1));
    await(() -> cIn.size() == 1, "b reaches c");
    assertEquals(1, bIn.size());
    assertEquals(List.of("c1"), stored);
  }

  @Test
  void anUnboundDialerAdoptsTheListenersCluster() throws Exception {
    List<String> stored = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    transport("b", "c1", SECRET, bIn);
    PeerTransport a = transport("a", ClusterId.of(Optional.empty(), stored::add), List.of());
    a.send(vote("a", "b", 1));
    await(() -> bIn.size() == 1, "delivery from the unbound node");
    assertEquals(Optional.of("c1"), a.clusterId());
    assertEquals(List.of("c1"), stored);
  }

  @Test
  void twoUnboundNodesTalkAndStayUnbound() throws Exception {
    List<String> stored = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", ClusterId.of(Optional.empty(), stored::add), bIn);
    PeerTransport a = transport("a", ClusterId.of(Optional.empty(), stored::add), List.of());
    a.send(vote("a", "b", 1));
    await(() -> bIn.size() == 1, "delivery");
    assertEquals(Optional.empty(), a.clusterId());
    assertEquals(Optional.empty(), b.clusterId());
    assertTrue(stored.isEmpty());
  }

  @Test
  void aNodeThatCannotStoreTheIdRefusesThePeerAndStaysUnbound() throws Exception {
    java.util.concurrent.atomic.AtomicInteger attempts =
        new java.util.concurrent.atomic.AtomicInteger();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b =
        transport(
            "b",
            ClusterId.of(
                Optional.empty(),
                id -> {
                  if (attempts.incrementAndGet() == 1) {
                    throw new IOException("disk full");
                  }
                }),
            bIn);
    PeerTransport a = transport("a", "c1", SECRET, List.of());
    a.send(vote("a", "b", 1));
    await(() -> b.rejectedCount() >= 1, "refusal while the id cannot be stored");
    assertTrue(attempts.get() >= 1);
    // The dialer only learns of the refusal when its next write fails, so messages are lost until
    // it reconnects, as with any dropped connection; Raft resends. Keep sending until one arrives.
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    for (int term = 2; bIn.isEmpty() && System.nanoTime() < deadline; term++) {
      a.send(vote("a", "b", term));
      Thread.sleep(20);
    }
    assertFalse(bIn.isEmpty(), "delivery after a reconnect");
    assertEquals(Optional.of("c1"), b.clusterId());
    assertEquals(2, attempts.get());
    assertEquals(0, b.clusterMismatchCount());
  }

  @Test
  void aListenerRefusesAReplyFromAnotherCluster() throws Exception {
    // A fake listener that ignores the dialer's cluster id and answers as a member of c2.
    try (java.net.ServerSocket server = new java.net.ServerSocket(0, 1, LOOPBACK)) {
      Thread fake =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket s = server.accept()) {
                      DataInputStream in = new DataInputStream(s.getInputStream());
                      in.readFully(new byte[in.readInt()]);
                      byte[] reply =
                          new io.github.laiwf94.keel.codec.ByteWriter()
                              .writeByte(Handshake.MAX_VERSION)
                              .writeString("b")
                              .writeString("c2")
                              .writeRaw(Handshake.secretId(SECRET))
                              .writeRaw(new byte[Handshake.NONCE_BYTES])
                              .writeRaw(new byte[32])
                              .toByteArray();
                      DataOutputStream out = new DataOutputStream(s.getOutputStream());
                      out.writeInt(reply.length);
                      out.write(reply);
                      out.flush();
                      in.read();
                    } catch (IOException ignored) {
                      // The dialer hangs up, as it should.
                    }
                  });
      try (Socket s = new Socket(LOOPBACK, server.getLocalPort())) {
        IOException e =
            assertThrows(
                ClusterId.ClusterMismatchException.class,
                () ->
                    Handshake.dial(
                        new DataInputStream(s.getInputStream()),
                        new DataOutputStream(s.getOutputStream()),
                        "c1",
                        "a",
                        "b",
                        SECRET));
        assertTrue(e.getMessage().contains("cluster c2"), e.getMessage());
      }
      fake.join();
    }
  }

  @Test
  void theClusterIdsAreCoveredByTheProofs() throws Exception {
    // A party in the middle rewrites the dialer's cluster id from c1 to c2 on its way to an
    // unbound listener, hoping the listener adopts c2. The listener's proof covers c2, so the
    // dialer refuses it, never sends its own proof, and the listener adopts nothing.
    List<String> stored = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", ClusterId.of(Optional.empty(), stored::add), bIn);
    try (Socket s = new Socket(LOOPBACK, b.port())) {
      DataInputStream in = new DataInputStream(s.getInputStream());
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      // Run a genuine dialer for c1 against a pipe, capture its hello, and forward it rewritten.
      java.io.PipedInputStream fromDialer = new java.io.PipedInputStream(4096);
      java.io.PipedOutputStream dialerOut = new java.io.PipedOutputStream(fromDialer);
      java.io.PipedInputStream toDialer = new java.io.PipedInputStream(4096);
      java.io.PipedOutputStream dialerIn = new java.io.PipedOutputStream(toDialer);
      Thread dialer =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      Handshake.dial(
                          new DataInputStream(toDialer),
                          new DataOutputStream(dialerOut),
                          "c1",
                          "a",
                          "b",
                          SECRET);
                    } catch (IOException expected) {
                      // The listener's proof covers c2, so the dialer refuses it.
                    }
                  });
      DataInputStream hello = new DataInputStream(fromDialer);
      byte[] h = new byte[hello.readInt()];
      hello.readFully(h);
      // magic (4), highest and lowest versions (1 each), then the cluster id as a
      // length-prefixed string.
      int len = java.nio.ByteBuffer.wrap(h, 6, 4).getInt();
      assertEquals("c1", new String(h, 10, len, StandardCharsets.UTF_8));
      h[11] = '2';
      out.writeInt(h.length);
      out.write(h);
      out.flush();
      // Pass the listener's reply back to the dialer, and the dialer's answer (if any) on.
      byte[] reply = new byte[in.readInt()];
      in.readFully(reply);
      DataOutputStream back = new DataOutputStream(dialerIn);
      back.writeInt(reply.length);
      back.write(reply);
      back.flush();
      dialer.join();
      dialerOut.close();
      int n = hello.read();
      if (n >= 0) {
        out.write(n);
        out.flush();
      }
    }
    Thread.sleep(100);
    assertTrue(stored.isEmpty(), "no id is adopted from a tampered handshake");
    assertEquals(Optional.empty(), b.clusterId());
    assertTrue(bIn.isEmpty());
  }

  @Test
  void dialerChecksItReachedTheRightNode() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    transport("b", "c1", SECRET, bIn);
    PeerTransport a = transport("a", "c1", SECRET, List.of());
    // c's address points at b: b refuses a connection meant for someone else.
    addresses.put("c", addresses.get("b"));
    a.send(vote("a", "c", 1));
    await(() -> a.droppedCount() >= 1, "drop");
    assertTrue(bIn.isEmpty());
  }

  @Test
  void spoofedSenderIsRefused() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    try (Socket s = new Socket(LOOPBACK, b.port())) {
      DataInputStream in = new DataInputStream(s.getInputStream());
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      Handshake.Session session = Handshake.dial(in, out, "c1", "a", "b", SECRET);
      PeerTransport.FrameWriter w = new PeerTransport.FrameWriter(out, session.key());
      w.write(MessageCodec.encode(vote("a", "b", 1)));
      w.write(MessageCodec.encode(vote("z", "b", 2)));
      w.flush();
      await(() -> b.rejectedCount() >= 1, "rejection");
    }
    assertEquals(1, bIn.size());
  }

  @Test
  void tamperedReplayedAndOversizedFramesCloseTheConnection() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    byte[] payload = MessageCodec.encode(vote("a", "b", 1));
    // A frame whose tag was computed for another sequence number (a replay) is refused.
    try (Socket s = new Socket(LOOPBACK, b.port())) {
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      Handshake.Session session =
          Handshake.dial(new DataInputStream(s.getInputStream()), out, "c1", "a", "b", SECRET);
      java.io.ByteArrayOutputStream first = new java.io.ByteArrayOutputStream();
      PeerTransport.FrameWriter w =
          new PeerTransport.FrameWriter(new DataOutputStream(first), session.key());
      w.write(payload);
      w.flush();
      out.write(first.toByteArray());
      out.write(first.toByteArray());
      out.flush();
      await(() -> b.rejectedCount() >= 1, "replay rejection");
    }
    assertEquals(1, bIn.size());
    try (Socket s = new Socket(LOOPBACK, b.port())) {
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      Handshake.dial(new DataInputStream(s.getInputStream()), out, "c1", "a", "b", SECRET);
      out.writeInt(Integer.MAX_VALUE);
      out.flush();
      await(() -> b.rejectedCount() >= 2, "oversize rejection");
    }
    try (Socket s = new Socket(LOOPBACK, b.port())) {
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      Handshake.Session session =
          Handshake.dial(new DataInputStream(s.getInputStream()), out, "c1", "a", "b", SECRET);
      out.writeInt(payload.length);
      out.write(payload);
      out.write(new byte[32]);
      out.flush();
      await(() -> b.rejectedCount() >= 3, "bad tag rejection");
      assertTrue(session.peerId().equals("b"));
    }
    // The transport still works for honest peers afterwards.
    PeerTransport a = transport("a", "c1", SECRET, List.of());
    a.send(vote("a", "b", 9));
    await(() -> bIn.size() == 2, "delivery after attacks");
  }

  @Test
  void garbageOnThePeerPortIsRefused() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    for (byte[] junk :
        List.of(
            "GET / HTTP/1.1\r\n\r\n".getBytes(StandardCharsets.US_ASCII),
            new byte[] {0, 0, 0, 5, 1, 2, 3, 4, 5},
            new byte[] {0x7f, 0, 0, 0},
            new byte[] {0, 0, 0, 30, 0x4b, 0x45, 0x45, 0x4c, 9})) {
      try (Socket s = new Socket(LOOPBACK, b.port())) {
        OutputStream out = s.getOutputStream();
        out.write(junk);
        out.flush();
        s.shutdownOutput();
        s.getInputStream().readAllBytes();
      }
    }
    await(() -> b.rejectedCount() >= 4, "rejections");
    assertTrue(bIn.isEmpty());
  }

  @Test
  void reconnectsAfterThePeerRestarts() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport a = transport("a", "c1", SECRET, List.of());
    PeerTransport b = transport("b", "c1", SECRET, bIn);
    a.send(vote("a", "b", 1));
    await(() -> bIn.size() == 1, "first delivery");
    b.close();
    List<Message> bIn2 = new CopyOnWriteArrayList<>();
    transport("b", "c1", SECRET, bIn2);
    await(
        () -> {
          a.send(vote("a", "b", 2));
          return !bIn2.isEmpty();
        },
        "delivery after restart");
  }

  @Test
  void fullQueuesAndUnknownPeersDrop() throws Exception {
    PeerTransport.Options tiny =
        new PeerTransport.Options(
            1, 1, Duration.ofSeconds(1), Duration.ofMillis(200), Duration.ofSeconds(5), 1024);
    PeerTransport a = transport("a", "c1", SECRET, List.of(), tiny);
    for (int i = 0; i < 100; i++) {
      a.send(vote("a", "nowhere", i));
    }
    await(() -> a.droppedCount() >= 99, "drops");
    a.close();
    a.send(vote("a", "b", 1));
  }

  @Test
  void inboundConnectionsAreCapped() throws Exception {
    PeerTransport.Options one =
        new PeerTransport.Options(
            16, 1, Duration.ofSeconds(1), Duration.ofMillis(200), Duration.ofSeconds(5), 1024);
    PeerTransport b = transport("b", "c1", SECRET, List.of(), one);
    try (Socket first = new Socket(LOOPBACK, b.port());
        Socket second = new Socket(LOOPBACK, b.port())) {
      await(() -> b.rejectedCount() >= 1, "second connection refused");
      assertTrue(first.isConnected() && second.isConnected());
    }
  }

  @Test
  void thePeerPortCanBeBoundAgainAsSoonAsCloseReturns() throws Exception {
    // Keep every carrier thread of the virtual-thread scheduler busy for a moment, so the thread
    // blocked accepting on the listener cannot run. Closing a socket a virtual thread is blocked
    // on only releases the port when that thread runs, so close() must wait for it.
    PeerTransport t = transport("a", "c1", SECRET, List.of());
    int port = t.port();
    Thread.sleep(100); // until the listener's thread is blocked accepting
    long until = System.nanoTime() + Duration.ofMillis(300).toNanos();
    List<Thread> busy = new java.util.ArrayList<>();
    for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
      busy.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    while (System.nanoTime() < until) {
                      Thread.onSpinWait();
                    }
                  }));
    }
    t.close();
    try (java.net.ServerSocket again = new java.net.ServerSocket()) {
      again.setReuseAddress(true);
      again.bind(new InetSocketAddress(LOOPBACK, port));
      assertEquals(port, again.getLocalPort());
    } finally {
      for (Thread b : busy) {
        b.join();
      }
    }
  }

  @Test
  void shortSecretsAreRefused() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new PeerTransport(
                "a",
                "c",
                new byte[8],
                ANY,
                p -> Optional.empty(),
                m -> {},
                PeerTransport.Options.DEFAULTS));
  }

  static final byte[] NEXT = "the next secret, also long".getBytes(StandardCharsets.UTF_8);

  PeerTransport transport(String id, List<byte[]> secrets, List<Message> inbox) throws IOException {
    PeerTransport t =
        new PeerTransport(
            id,
            "c1",
            secrets,
            ANY,
            p -> Optional.ofNullable(addresses.get(p)),
            inbox::add,
            PeerTransport.Options.DEFAULTS,
            Optional.empty());
    t.start();
    addresses.put(id, new InetSocketAddress(LOOPBACK, t.port()));
    open.add(t);
    return t;
  }

  /** Sends a vote each way and waits until both arrive. */
  static void exchange(
      PeerTransport x,
      String xId,
      List<Message> xIn,
      PeerTransport y,
      String yId,
      List<Message> yIn)
      throws InterruptedException {
    int xBefore = xIn.size();
    int yBefore = yIn.size();
    x.send(vote(xId, yId, 1));
    y.send(vote(yId, xId, 1));
    await(() -> xIn.size() > xBefore && yIn.size() > yBefore, xId + " <-> " + yId);
  }

  @Test
  void nodesTalkWhileTheyShareTheCurrentOrTheNextSecret() throws Exception {
    // A rotation from SECRET to NEXT, node by node: first every node also accepts NEXT, then
    // every node drops SECRET. Any two nodes in neighbouring stages share a secret.
    List<Message> oldIn = new CopyOnWriteArrayList<>();
    List<Message> bothIn = new CopyOnWriteArrayList<>();
    List<Message> newIn = new CopyOnWriteArrayList<>();
    PeerTransport old = transport("a", List.of(SECRET), oldIn);
    PeerTransport both = transport("b", List.of(SECRET, NEXT), bothIn);
    PeerTransport fresh = transport("c", List.of(NEXT), newIn);

    // Old and both agree on the current secret, which both prefers: no session uses NEXT.
    exchange(old, "a", oldIn, both, "b", bothIn);
    assertEquals(0, both.nextSecretSessionCount());
    assertEquals(0, old.nextSecretSessionCount());

    // A node that has moved to NEXT reaches one that holds both, in each direction, keyed by
    // the second secret of the node that holds both.
    exchange(fresh, "c", newIn, both, "b", bothIn);
    assertEquals(2, both.nextSecretSessionCount(), "one dial and one accept used NEXT");
    assertEquals(0, fresh.nextSecretSessionCount(), "NEXT is the only secret c holds");

    // Nodes two stages apart share nothing and are refused in both directions.
    old.send(vote("a", "c", 2));
    fresh.send(vote("c", "a", 2));
    await(
        () -> old.rejectedCount() >= 1 && fresh.rejectedCount() >= 1,
        "refusal both ways between a and c");
    Thread.sleep(200);
    assertTrue(oldIn.stream().noneMatch(m -> m.from().equals("c")));
    assertTrue(newIn.stream().noneMatch(m -> m.from().equals("a")));
  }

  @Test
  void aNodeHoldsOneOrTwoDistinctLongSecrets() {
    for (List<byte[]> bad :
        List.of(
            List.<byte[]>of(),
            List.of(SECRET, NEXT, "a third secret of length".getBytes(StandardCharsets.UTF_8)),
            List.of(SECRET, new byte[8]),
            List.of(SECRET, SECRET.clone()))) {
      assertThrows(IllegalArgumentException.class, () -> transport("a", bad, List.of()));
    }
    assertEquals(8, Handshake.secretId(SECRET).length);
    assertFalse(
        java.util.Arrays.equals(Handshake.secretId(SECRET), Handshake.secretId(NEXT)),
        "different secrets have different ids");
  }

  @Test
  void aListenerMustPickASecretTheDialerOffered() throws Exception {
    // A fake listener answers with the id of a secret the dialer never offered.
    try (java.net.ServerSocket server = new java.net.ServerSocket(0, 1, LOOPBACK)) {
      Thread fake =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try (Socket s = server.accept()) {
                      DataInputStream in = new DataInputStream(s.getInputStream());
                      in.readFully(new byte[in.readInt()]);
                      byte[] reply =
                          new io.github.laiwf94.keel.codec.ByteWriter()
                              .writeByte(Handshake.MAX_VERSION)
                              .writeString("b")
                              .writeString("c1")
                              .writeRaw(Handshake.secretId(NEXT))
                              .writeRaw(new byte[Handshake.NONCE_BYTES])
                              .writeRaw(new byte[32])
                              .toByteArray();
                      DataOutputStream out = new DataOutputStream(s.getOutputStream());
                      out.writeInt(reply.length);
                      out.write(reply);
                      out.flush();
                      in.read();
                    } catch (IOException ignored) {
                      // The dialer hangs up, as it should.
                    }
                  });
      try (Socket s = new Socket(LOOPBACK, server.getLocalPort())) {
        IOException e =
            assertThrows(
                IOException.class,
                () ->
                    Handshake.dial(
                        new DataInputStream(s.getInputStream()),
                        new DataOutputStream(s.getOutputStream()),
                        ClusterId.of("c1"),
                        "a",
                        "b",
                        List.of(SECRET)));
        assertTrue(e.getMessage().contains("not offered"), e.getMessage());
      }
      fake.join();
    }
  }

  @Test
  void aDialerMustOfferOneOrTwoSecrets() throws Exception {
    PeerTransport b = transport("b", "c1", SECRET, List.of());
    for (int count : new int[] {0, 3}) {
      long before = b.rejectedCount();
      try (Socket s = new Socket(LOOPBACK, b.port())) {
        io.github.laiwf94.keel.codec.ByteWriter hello =
            new io.github.laiwf94.keel.codec.ByteWriter()
                .writeInt(Handshake.MAGIC)
                .writeByte(Handshake.LEGACY_VERSION)
                .writeString("c1")
                .writeString("a")
                .writeString("b")
                .writeByte(count);
        for (int i = 0; i < count; i++) {
          hello.writeRaw(Handshake.secretId(SECRET));
        }
        byte[] frame = hello.writeRaw(new byte[Handshake.NONCE_BYTES]).toByteArray();
        DataOutputStream out = new DataOutputStream(s.getOutputStream());
        out.writeInt(frame.length);
        out.write(frame);
        out.flush();
        // The listener hangs up without answering.
        assertEquals(-1, s.getInputStream().read());
      }
      await(() -> b.rejectedCount() > before, count + " offered secrets refused");
    }
  }

  @Test
  void tlsPeersExchangeMessagesInBothDirections() throws Exception {
    List<Message> aIn = new CopyOnWriteArrayList<>();
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport a = tlsTransport("a", certA, aIn);
    PeerTransport b = tlsTransport("b", certB, bIn);
    assertTrue(a.tlsEnabled());
    for (int i = 1; i <= 500; i++) {
      a.send(vote("a", "b", i));
    }
    b.send(vote("b", "a", 1));
    await(() -> bIn.size() == 500 && aIn.size() == 1, "delivery");
    for (int i = 0; i < 500; i++) {
      assertEquals(i + 1, bIn.get(i).term());
    }
    assertEquals(0, a.rejectedCount() + b.rejectedCount());
    assertEquals(0, a.droppedCount() + b.droppedCount());
  }

  /** A dialer with {@code bad} is refused by b, and b with {@code bad} is refused by a dialer. */
  void refusedBothWays(Tls.Files bad) throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = tlsTransport("b", certB, bIn);
    PeerTransport dialer = tlsTransport("a", bad, List.of());
    dialer.send(vote("a", "b", 1));
    await(() -> b.rejectedCount() >= 1, "listener refuses the dialer's certificate");
    await(() -> dialer.droppedCount() >= 1, "drop on the dialer");
    assertTrue(bIn.isEmpty());

    List<Message> badIn = new CopyOnWriteArrayList<>();
    PeerTransport badListener = tlsTransport("c", bad, badIn);
    PeerTransport good = tlsTransport("d", certA, List.of());
    good.send(vote("d", "c", 1));
    await(() -> good.droppedCount() >= 1, "dialer refuses the listener's certificate");
    Thread.sleep(100);
    assertTrue(badIn.isEmpty());
    assertEquals(0, badListener.receivedCount());
  }

  @Test
  void expiredCertificatesAreRefused() throws Exception {
    refusedBothWays(expired);
  }

  @Test
  void certificatesNotYetValidAreRefused() throws Exception {
    refusedBothWays(notYetValid);
  }

  @Test
  void certificatesFromAnotherCaAreRefused() throws Exception {
    refusedBothWays(otherCa);
  }

  @Test
  void selfSignedCertificatesAreRefused() throws Exception {
    refusedBothWays(selfSigned);
  }

  @Test
  void tlsListenerRefusesPlainTextAndCertificateLessDialers() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = tlsTransport("b", certB, bIn);
    // A plain-text peer that knows the cluster secret still cannot get in.
    PeerTransport plain = transport("a", "c1", SECRET, List.of());
    plain.send(vote("a", "b", 1));
    await(() -> b.rejectedCount() >= 1, "plain-text dialer refused");

    // A TLS client that trusts the CA but presents no certificate of its own.
    KeyStore anchors = KeyStore.getInstance("PKCS12");
    anchors.load(null, null);
    anchors.setCertificateEntry("ca", Tls.certificates(certB.ca(), "ca").get(0));
    TrustManagerFactory tmf = TrustManagerFactory.getInstance("PKIX");
    tmf.init(anchors);
    SSLContext ctx = SSLContext.getInstance("TLSv1.3");
    ctx.init(null, tmf.getTrustManagers(), null);
    try (SSLSocket s = (SSLSocket) ctx.getSocketFactory().createSocket(LOOPBACK, b.port())) {
      SSLParameters p = s.getSSLParameters();
      p.setProtocols(new String[] {"TLSv1.3"});
      s.setSSLParameters(p);
      s.setSoTimeout(5_000);
      assertThrows(
          IOException.class,
          () -> {
            s.startHandshake();
            Handshake.dial(
                new DataInputStream(s.getInputStream()),
                new DataOutputStream(s.getOutputStream()),
                "c1",
                "a",
                "b",
                SECRET);
          });
    }
    await(() -> b.rejectedCount() >= 2, "certificate-less dialer refused");
    assertTrue(bIn.isEmpty());

    // And a TLS dialer cannot talk to a plain-text listener.
    List<Message> cIn = new CopyOnWriteArrayList<>();
    PeerTransport c = transport("c", "c1", SECRET, cIn);
    PeerTransport tlsDialer = tlsTransport("e", certA, List.of());
    tlsDialer.send(vote("e", "c", 1));
    await(() -> c.rejectedCount() >= 1 && tlsDialer.droppedCount() >= 1, "mismatch refused");
    assertTrue(cIn.isEmpty());
  }

  @Test
  void tlsStillRequiresTheClusterSecret() throws Exception {
    List<Message> bIn = new CopyOnWriteArrayList<>();
    PeerTransport b = tlsTransport("b", certB, bIn);
    PeerTransport a =
        new PeerTransport(
            "a",
            "c1",
            "a different secret entirely".getBytes(StandardCharsets.UTF_8),
            ANY,
            p -> Optional.ofNullable(addresses.get(p)),
            m -> {},
            PeerTransport.Options.DEFAULTS,
            Optional.of(Tls.load(certA)));
    open.add(a);
    a.start();
    a.send(vote("a", "b", 1));
    await(() -> b.rejectedCount() >= 1, "rejection");
    assertTrue(bIn.isEmpty());
    assertFalse(transport("p", "c1", SECRET, List.of()).tlsEnabled());
  }

  @Test
  void tlsFilesAreChecked() throws Exception {
    Path d = pkiDir.resolve("bad");
    Files.createDirectories(d);
    Path missing = d.resolve("missing.pem");
    Path empty = Files.writeString(d.resolve("empty.pem"), "nothing here\n");
    Path garbled =
        Files.writeString(
            d.resolve("garbled.pem"),
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n");
    Path unterminated =
        Files.writeString(d.resolve("unterminated.pem"), "-----BEGIN CERTIFICATE-----\nAAAA\n");
    Path badBase64 =
        Files.writeString(
            d.resolve("base64.pem"), "-----BEGIN PRIVATE KEY-----\nA\n-----END PRIVATE KEY-----\n");
    Path notAKey =
        Files.writeString(
            d.resolve("notakey.pem"), TestPki.pem("PRIVATE KEY", new byte[] {1, 2, 3, 4}));
    Path rsaPkcs1 =
        Files.writeString(
            d.resolve("rsa.pem"),
            "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----\n");
    Path twoKeys =
        Files.writeString(
            d.resolve("two.pem"), Files.readString(certA.key()) + Files.readString(certB.key()));

    for (Tls.Files bad :
        List.of(
            new Tls.Files(missing, certA.key(), certA.ca()),
            new Tls.Files(empty, certA.key(), certA.ca()),
            new Tls.Files(garbled, certA.key(), certA.ca()),
            new Tls.Files(unterminated, certA.key(), certA.ca()),
            new Tls.Files(certA.cert(), missing, certA.ca()),
            new Tls.Files(certA.cert(), empty, certA.ca()),
            new Tls.Files(certA.cert(), badBase64, certA.ca()),
            new Tls.Files(certA.cert(), notAKey, certA.ca()),
            new Tls.Files(certA.cert(), rsaPkcs1, certA.ca()),
            new Tls.Files(certA.cert(), twoKeys, certA.ca()),
            new Tls.Files(certA.cert(), certB.key(), certA.ca()),
            new Tls.Files(certA.cert(), certA.key(), empty))) {
      IOException e = assertThrows(IOException.class, () -> Tls.load(bad), bad.toString());
      assertFalse(e.getMessage().isBlank());
    }
    IOException mismatch =
        assertThrows(
            IOException.class,
            () -> Tls.load(new Tls.Files(certA.cert(), certB.key(), certA.ca())));
    assertTrue(mismatch.getMessage().contains("does not belong"), mismatch.getMessage());
    assertEquals("CN=a", Tls.load(certA).certificate().getSubjectX500Principal().getName());
  }
}
