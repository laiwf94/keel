package io.github.laiwf94.keel.net;

import io.github.laiwf94.keel.codec.ByteWriter;
import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.raft.Member;
import io.github.laiwf94.keel.raft.Message;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.SSLSocket;

/**
 * Sends Raft messages to peers over TCP and receives theirs.
 *
 * <p>Each node dials one connection to each peer and only writes on it; it only reads on the
 * connections peers dial to it. Every connection starts with the {@link Handshake}, and every frame
 * after that carries an HMAC over a per-connection sequence number and the payload, so a frame
 * cannot be forged, altered, replayed or reordered within the connection.
 *
 * <p>With {@link Tls} configured, every connection is first wrapped in TLS 1.3 with mutual
 * certificate authentication, so traffic is also encrypted and a peer must hold a certificate the
 * cluster's CA issued before it can even attempt the handshake. The handshake and frame HMACs stay
 * on inside TLS as defence in depth.
 *
 * <p>Sending never blocks the caller: messages go into a bounded queue per peer and are dropped
 * when it is full or the peer is unreachable. Raft already tolerates lost messages, and a slow peer
 * must not stall the leader's event loop. Each peer's queue is drained by its own virtual thread,
 * which reconnects with exponential backoff.
 */
public final class PeerTransport implements AutoCloseable {
  /** Limits; see the field names. */
  public record Options(
      int queueCapacity,
      int maxInboundConnections,
      Duration handshakeTimeout,
      Duration connectTimeout,
      Duration idleTimeout,
      int maxFrameBytes) {
    public static final Options DEFAULTS =
        new Options(
            8192,
            64,
            Duration.ofSeconds(5),
            Duration.ofSeconds(2),
            Duration.ofSeconds(30),
            300 << 20);
  }

  private static final int TAG_BYTES = 32;

  private final String selfId;
  private final ClusterId clusterId;
  private final List<byte[]> secrets;
  private final Options opts;
  private final Optional<Tls> tls;
  private final Function<String, Optional<InetSocketAddress>> resolver;
  private final Consumer<Message> inbound;
  private final ServerSocket server;
  private final Semaphore inboundSlots;
  private final Map<String, Peer> peers = new ConcurrentHashMap<>();
  private final List<Socket> inboundSockets = new ArrayList<>();
  private final Map<String, Integer> outboundVersions = new ConcurrentHashMap<>();
  private volatile Handshake.Versions versions = Handshake.Versions.SUPPORTED;

  /**
   * How long a connection made with the legacy hello is used before the dialer offers negotiation
   * again. A listener that closes a connection on the negotiating hello is not always of a release
   * from before negotiation: a node that is shutting down, as it is stopped for its upgrade, does
   * the same. Without a second try the connection to the upgraded node would stay on version 3,
   * whose AppendEntries replies carry no feature version, for as long as it stays up.
   */
  static final Duration LEGACY_RENEGOTIATE = Duration.ofSeconds(5);

  private volatile long legacyRenegotiateNanos = LEGACY_RENEGOTIATE.toNanos();
  private volatile boolean closed;
  private Thread acceptor;

  final AtomicLong sent = new AtomicLong();
  final AtomicLong dropped = new AtomicLong();
  final AtomicLong received = new AtomicLong();
  final AtomicLong rejected = new AtomicLong();
  final AtomicLong nextSecretSessions = new AtomicLong();
  final AtomicLong clusterMismatches = new AtomicLong();

  /**
   * Binds the peer port. Call {@link #start()} to begin accepting connections.
   *
   * @param resolver maps a peer id to its address, from the current configuration
   * @param inbound receives every authenticated message addressed to this node; it is called from
   *     transport threads and must be thread-safe
   */
  public PeerTransport(
      String selfId,
      String clusterId,
      byte[] secret,
      InetSocketAddress bind,
      Function<String, Optional<InetSocketAddress>> resolver,
      Consumer<Message> inbound,
      Options opts)
      throws IOException {
    this(selfId, clusterId, secret, bind, resolver, inbound, opts, Optional.empty());
  }

  /**
   * As above, with every connection in both directions wrapped in mutual TLS when {@code tls} is
   * present. All nodes of a cluster must agree: a TLS node and a plain one cannot talk.
   */
  public PeerTransport(
      String selfId,
      String clusterId,
      byte[] secret,
      InetSocketAddress bind,
      Function<String, Optional<InetSocketAddress>> resolver,
      Consumer<Message> inbound,
      Options opts,
      Optional<Tls> tls)
      throws IOException {
    this(selfId, clusterId, List.of(secret), bind, resolver, inbound, opts, tls);
  }

  /** As below, for a node that knows its cluster id. */
  public PeerTransport(
      String selfId,
      String clusterId,
      List<byte[]> secrets,
      InetSocketAddress bind,
      Function<String, Optional<InetSocketAddress>> resolver,
      Consumer<Message> inbound,
      Options opts,
      Optional<Tls> tls)
      throws IOException {
    this(selfId, ClusterId.of(clusterId), secrets, bind, resolver, inbound, opts, tls);
  }

  /**
   * As above, with the cluster secrets this node holds: its current secret first and, while the
   * cluster secret is being rotated, the next one. Connections are dialed offering both, current
   * first, and two nodes talk as long as they hold one secret in common. Peers that know a
   * different {@code clusterId} are refused; if this node does not know its id yet, it adopts the
   * id of the first peer it completes a handshake with.
   *
   * @throws IllegalArgumentException unless there are one or two distinct secrets of at least 16
   *     bytes each
   */
  public PeerTransport(
      String selfId,
      ClusterId clusterId,
      List<byte[]> secrets,
      InetSocketAddress bind,
      Function<String, Optional<InetSocketAddress>> resolver,
      Consumer<Message> inbound,
      Options opts,
      Optional<Tls> tls)
      throws IOException {
    Handshake.checkSecrets(secrets);
    this.selfId = Member.validateId(selfId);
    this.clusterId = clusterId;
    this.secrets = secrets.stream().map(byte[]::clone).toList();
    this.resolver = resolver;
    this.inbound = inbound;
    this.opts = opts;
    this.tls = tls;
    this.inboundSlots = new Semaphore(opts.maxInboundConnections());
    this.server = new ServerSocket();
    server.setReuseAddress(true);
    server.bind(bind);
  }

  /** Speaks only the protocol versions in {@code v}, to stand in for an older or newer release. */
  void useVersions(Handshake.Versions v) {
    versions = v;
  }

  /** Sets how long a connection made with the legacy hello is kept before negotiating again. */
  void renegotiateLegacyAfter(Duration d) {
    legacyRenegotiateNanos = d.toNanos();
  }

  /**
   * The protocol version this node and {@code peer} chose on this node's current connection to the
   * peer, or empty if it has not connected yet.
   */
  public OptionalInt protocolVersion(String peer) {
    Integer v = outboundVersions.get(peer);
    return v == null ? OptionalInt.empty() : OptionalInt.of(v);
  }

  /**
   * The protocol version of this node's current connection to each peer it is connected to, by peer
   * id. During a rolling upgrade this shows which peers are still on the previous release.
   */
  public Map<String, Integer> protocolVersions() {
    return Map.copyOf(outboundVersions);
  }

  public void start() {
    acceptor = Thread.ofVirtual().name("keel-peer-accept").start(this::acceptLoop);
  }

  public int port() {
    return server.getLocalPort();
  }

  public long sentCount() {
    return sent.get();
  }

  public long droppedCount() {
    return dropped.get();
  }

  public long receivedCount() {
    return received.get();
  }

  /** Connections or frames refused: failed handshakes, bad tags, malformed or misaddressed. */
  public long rejectedCount() {
    return rejected.get();
  }

  /**
   * Handshakes in either direction that were keyed by this node's next secret: the peer did not
   * hold its current one. During a rotation this shows which nodes still have to move.
   */
  public long nextSecretSessionCount() {
    return nextSecretSessions.get();
  }

  /** Peer handshakes refused because the two nodes belong to different clusters. */
  public long clusterMismatchCount() {
    return clusterMismatches.get();
  }

  /** This node's cluster id; empty until a node that joins learns it from its first peer. */
  public Optional<String> clusterId() {
    return clusterId.get();
  }

  /** Queues a message for its peer. Never blocks; drops the message if the queue is full. */
  public void send(Message m) {
    if (closed) {
      return;
    }
    Peer p = peers.computeIfAbsent(m.to(), Peer::new);
    if (!p.queue.offer(m)) {
      dropped.incrementAndGet();
    }
  }

  private void acceptLoop() {
    while (!closed) {
      Socket s;
      try {
        s = server.accept();
      } catch (IOException e) {
        if (closed) {
          return;
        }
        continue;
      }
      if (!inboundSlots.tryAcquire()) {
        rejected.incrementAndGet();
        closeQuietly(s);
        continue;
      }
      synchronized (inboundSockets) {
        inboundSockets.add(s);
      }
      Thread.ofVirtual().name("keel-peer-in").start(() -> serveInbound(s));
    }
  }

  /** Whether peer connections are wrapped in TLS. */
  public boolean tlsEnabled() {
    return tls.isPresent();
  }

  private void serveInbound(Socket raw) {
    try (raw) {
      // The handshake timeout covers the TLS handshake and the cluster-secret handshake together.
      raw.setSoTimeout((int) opts.handshakeTimeout().toMillis());
      raw.setTcpNoDelay(true);
      Socket s = raw;
      if (tls.isPresent()) {
        SSLSocket ssl = tls.get().accept(raw);
        ssl.startHandshake();
        s = ssl;
      }
      DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 65536));
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      Handshake.Session session = Handshake.accept(in, out, clusterId, selfId, secrets, versions);
      countSecret(session);
      s.setSoTimeout((int) opts.idleTimeout().toMillis());
      FrameReader frames = new FrameReader(in, session.key(), opts.maxFrameBytes());
      while (!closed) {
        Message m = MessageCodec.decode(frames.next(), layout(session.version()));
        // The peer may only speak for itself, and only to us.
        if (!m.from().equals(session.peerId()) || !m.to().equals(selfId)) {
          throw new IOException("misaddressed message from " + session.peerId());
        }
        received.incrementAndGet();
        inbound.accept(m);
      }
    } catch (IOException | CodecException e) {
      if (!closed && !(e instanceof SocketException && "Socket closed".equals(e.getMessage()))) {
        rejected.incrementAndGet();
        if (e instanceof ClusterId.ClusterMismatchException) {
          clusterMismatches.incrementAndGet();
        }
      }
    } finally {
      synchronized (inboundSockets) {
        inboundSockets.remove(raw);
      }
      inboundSlots.release();
    }
  }

  /**
   * The message layout for a connection in protocol {@code version}: the version itself, or this
   * release's newest for a version above it, which only a transport that {@linkplain #useVersions
   * stands in for a newer release} can agree on.
   */
  private static int layout(int version) {
    return Math.min(version, Handshake.MAX_VERSION);
  }

  private void countSecret(Handshake.Session session) {
    if (session.secretIndex() > 0) {
      nextSecretSessions.incrementAndGet();
    }
  }

  /** Reads authenticated frames: [length][payload][HMAC(key, sequence | payload)]. */
  static final class FrameReader {
    private final DataInputStream in;
    private final Mac mac;
    private final int maxFrame;
    private long seq;

    FrameReader(DataInputStream in, byte[] key, int maxFrame) {
      this.in = in;
      this.mac = newMac(key);
      this.maxFrame = maxFrame;
    }

    byte[] next() throws IOException {
      int len = in.readInt();
      if (len < 1 || len > maxFrame) {
        throw new IOException("frame of " + len + " bytes is outside [1, " + maxFrame + "]");
      }
      byte[] payload = new byte[len];
      in.readFully(payload);
      byte[] tag = new byte[TAG_BYTES];
      in.readFully(tag);
      if (!MessageDigest.isEqual(tag, tag(mac, seq++, payload))) {
        throw new IOException("frame failed authentication");
      }
      return payload;
    }
  }

  /** Writes frames in the format {@link FrameReader} reads. */
  static final class FrameWriter {
    private final DataOutputStream out;
    private final Mac mac;
    private long seq;

    FrameWriter(DataOutputStream out, byte[] key) {
      this.out = out;
      this.mac = newMac(key);
    }

    void write(byte[] payload) throws IOException {
      out.writeInt(payload.length);
      out.write(payload);
      out.write(tag(mac, seq++, payload));
    }

    void flush() throws IOException {
      out.flush();
    }
  }

  private static Mac newMac(byte[] key) {
    try {
      Mac m = Mac.getInstance("HmacSHA256");
      m.init(new SecretKeySpec(key, "HmacSHA256"));
      return m;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("HmacSHA256 is unavailable", e);
    }
  }

  private static byte[] tag(Mac mac, long seq, byte[] payload) {
    mac.update(new ByteWriter(8).writeLong(seq).toByteArray());
    return mac.doFinal(payload);
  }

  /** An outbound connection whose handshake completed. */
  private record Connection(Socket socket, FrameWriter writer, Handshake.Session session) {}

  /** The outbound side of one peer: a queue and the virtual thread that drains it. */
  private final class Peer {
    final String id;
    final BlockingQueue<Message> queue = new ArrayBlockingQueue<>(opts.queueCapacity());
    final Thread thread;
    Socket socket;
    FrameWriter writer;
    // The message layout of the current connection's protocol version.
    int version;
    long backoffMs;
    // Set after a peer closed the connection on the negotiating hello, so the next attempt sends
    // the legacy hello that a node from before negotiation reads. Cleared by that attempt either
    // way, so every new connection offers negotiation first and a node that was upgraded meanwhile
    // is not held to the legacy version.
    boolean legacyNext;
    // When the current connection was made with the legacy hello, or 0 if it negotiated. Once it is
    // older than legacyRenegotiateNanos, the next send first dials a negotiating connection, and
    // keeps the legacy one if that is refused.
    long legacySince;

    Peer(String id) {
      this.id = id;
      this.thread = Thread.ofVirtual().name("keel-peer-out-" + id).start(this::run);
    }

    void run() {
      List<Message> batch = new ArrayList<>();
      while (!closed) {
        try {
          batch.add(queue.take());
        } catch (InterruptedException e) {
          return;
        }
        queue.drainTo(batch, 1024);
        try {
          FrameWriter w = connection();
          for (Message m : batch) {
            w.write(MessageCodec.encode(m, version));
          }
          w.flush();
          sent.addAndGet(batch.size());
          backoffMs = 0;
        } catch (IOException | RuntimeException e) {
          if (e instanceof ClusterId.ClusterMismatchException && !closed) {
            clusterMismatches.incrementAndGet();
          }
          dropped.addAndGet(batch.size());
          disconnect();
          if (!backoff()) {
            return;
          }
        }
        batch.clear();
      }
    }

    private FrameWriter connection() throws IOException {
      if (writer != null) {
        if (legacySince != 0 && System.nanoTime() - legacySince >= legacyRenegotiateNanos) {
          renegotiate();
        }
        return writer;
      }
      boolean legacy =
          (legacyNext && versions.speaksLegacy()) || versions.max() <= Handshake.LEGACY_VERSION;
      Connection c;
      try {
        c = dial(legacy);
      } catch (Handshake.Refused e) {
        legacyNext = !legacy && versions.speaksLegacy();
        throw e;
      } catch (IOException | RuntimeException e) {
        legacyNext = false;
        throw e;
      }
      legacyNext = false;
      use(c, legacy);
      return writer;
    }

    /**
     * Dials a negotiating connection beside the current legacy one and moves to it if the peer
     * takes it. A peer of a release from before negotiation refuses it, and the legacy connection
     * carries on untouched, so nothing queued is lost either way.
     */
    private void renegotiate() {
      if (!versions.speaksLegacy() || versions.max() <= Handshake.LEGACY_VERSION) {
        legacySince = 0;
        return;
      }
      Connection c;
      try {
        c = dial(false);
      } catch (IOException | RuntimeException e) {
        legacySince = System.nanoTime();
        return;
      }
      Socket old = socket;
      use(c, false);
      if (old != null) {
        closeQuietly(old);
      }
    }

    private void use(Connection c, boolean legacy) {
      countSecret(c.session());
      outboundVersions.put(id, c.session().version());
      version = layout(c.session().version());
      socket = c.socket();
      writer = c.writer();
      legacySince = legacy && c.session().version() <= Handshake.LEGACY_VERSION ? nanoNow() : 0;
    }

    private static long nanoNow() {
      long t = System.nanoTime();
      // 0 means a negotiated connection.
      return t == 0 ? 1 : t;
    }

    private Connection dial(boolean legacy) throws IOException {
      InetSocketAddress addr =
          resolver.apply(id).orElseThrow(() -> new IOException("no address for " + id));
      Socket s = new Socket();
      try {
        s.setTcpNoDelay(true);
        s.connect(addr, (int) opts.connectTimeout().toMillis());
        s.setSoTimeout((int) opts.handshakeTimeout().toMillis());
        Socket stream = s;
        if (tls.isPresent()) {
          SSLSocket ssl = tls.get().dial(s, addr);
          ssl.startHandshake();
          stream = ssl;
        }
        DataInputStream in = new DataInputStream(stream.getInputStream());
        DataOutputStream out =
            new DataOutputStream(new BufferedOutputStream(stream.getOutputStream(), 65536));
        Handshake.Session session =
            Handshake.dial(
                in, out, clusterId, selfId, id, secrets, versions, legacy, Handshake.nonce());
        return new Connection(s, new FrameWriter(out, session.key()), session);
      } catch (IOException | RuntimeException e) {
        closeQuietly(s);
        throw e;
      }
    }

    private void disconnect() {
      writer = null;
      legacySince = 0;
      outboundVersions.remove(id);
      if (socket != null) {
        closeQuietly(socket);
        socket = null;
      }
    }

    /** Sleeps 50 ms, doubling up to 1 s, and drops what queued meanwhile. False if closing. */
    private boolean backoff() {
      backoffMs = backoffMs == 0 ? 50 : Math.min(1_000, backoffMs * 2);
      try {
        Thread.sleep(backoffMs);
      } catch (InterruptedException e) {
        return false;
      }
      List<Message> stale = new ArrayList<>();
      queue.drainTo(stale);
      dropped.addAndGet(stale.size());
      return !closed;
    }
  }

  private static void closeQuietly(Socket s) {
    try {
      s.close();
    } catch (IOException ignored) {
      // Nothing useful to do; the socket is being discarded.
    }
  }

  /**
   * Closes the listener and every connection. Returns once the peer port is free to bind again:
   * closing a socket that a virtual thread is blocked accepting on only releases the port when that
   * thread next runs, so this waits for the accepting thread to finish, for up to the handshake
   * timeout.
   */
  @Override
  public void close() {
    closed = true;
    try {
      server.close();
    } catch (IOException ignored) {
      // Closing anyway.
    }
    if (acceptor != null) {
      acceptor.interrupt();
    }
    for (Peer p : peers.values()) {
      p.thread.interrupt();
      p.disconnect();
    }
    synchronized (inboundSockets) {
      inboundSockets.forEach(PeerTransport::closeQuietly);
    }
    if (acceptor != null) {
      try {
        if (!acceptor.join(opts.handshakeTimeout())) {
          throw new IllegalStateException("the peer listener did not stop");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
