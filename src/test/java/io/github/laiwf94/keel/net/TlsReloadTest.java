package io.github.laiwf94.keel.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Replacing certificate, key and CA files under a running {@link Tls}. */
class TlsReloadTest {
  @TempDir static Path pkiDir;
  @TempDir Path live;

  static TestPki one;
  static Tls.Files serverA;
  static Tls.Files serverB;
  static Tls.Files client;
  static Tls.Files fromTwo;

  @BeforeAll
  static void makeCertificates() throws IOException {
    one = TestPki.ca(pkiDir.resolve("one"), "one");
    serverA = one.issue("server-a");
    serverB = one.issue("server-b");
    client = one.issue("client");
    fromTwo = TestPki.ca(pkiDir.resolve("two"), "two").issue("x");
  }

  final List<AutoCloseable> open = new CopyOnWriteArrayList<>();

  @AfterEach
  void closeAll() throws Exception {
    for (AutoCloseable c : open) {
      c.close();
    }
  }

  /** Copies {@code from} to the files a node is configured with in {@link #live}. */
  Tls.Files install(Tls.Files from) throws IOException {
    Tls.Files to = files();
    copy(from.cert(), to.cert());
    copy(from.key(), to.key());
    copy(from.ca(), to.ca());
    return to;
  }

  Tls.Files files() {
    return new Tls.Files(
        live.resolve("node.crt"), live.resolve("node.key"), live.resolve("ca.crt"));
  }

  static void copy(Path from, Path to) throws IOException {
    Files.copy(from, to, StandardCopyOption.REPLACE_EXISTING);
  }

  /**
   * A listener that wraps every connection with {@code tls.accept} and echoes each int it reads, so
   * a test can tell whether a connection opened before a reload still works after it.
   */
  int echoServer(Tls tls) throws IOException {
    ServerSocket ss = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    open.add(ss);
    Thread.ofVirtual()
        .start(
            () -> {
              while (!ss.isClosed()) {
                try {
                  Socket raw = ss.accept();
                  open.add(raw);
                  Thread.ofVirtual()
                      .start(
                          () -> {
                            try (SSLSocket s = tls.accept(raw)) {
                              s.startHandshake();
                              DataInputStream in = new DataInputStream(s.getInputStream());
                              DataOutputStream out = new DataOutputStream(s.getOutputStream());
                              while (true) {
                                out.writeInt(in.readInt());
                                out.flush();
                              }
                            } catch (IOException e) {
                              // The connection ended or was refused.
                            }
                          });
                } catch (IOException e) {
                  return;
                }
              }
            });
    return ss.getLocalPort();
  }

  /** A connection from {@code from} to the echo server, handshake done. */
  SSLSocket connect(Tls from, int port) throws IOException {
    InetSocketAddress addr = new InetSocketAddress(InetAddress.getLoopbackAddress(), port);
    Socket raw = new Socket();
    raw.connect(addr, 5_000);
    raw.setSoTimeout(5_000);
    SSLSocket s = from.dial(raw, addr);
    open.add(s);
    s.startHandshake();
    return s;
  }

  static int echo(SSLSocket s, int v) throws IOException {
    DataOutputStream out = new DataOutputStream(s.getOutputStream());
    out.writeInt(v);
    out.flush();
    return new DataInputStream(s.getInputStream()).readInt();
  }

  static BigInteger serial(SSLSocket s) throws IOException {
    return ((X509Certificate) s.getSession().getPeerCertificates()[0]).getSerialNumber();
  }

  static BigInteger serialOf(Tls.Files f) throws IOException {
    return Tls.certificates(f.cert(), "cert").get(0).getSerialNumber();
  }

  @Test
  void unchangedFilesAreNotReloaded() throws IOException {
    Tls tls = Tls.load(install(serverA));
    assertFalse(tls.reload());
    // Rewriting the same bytes is not a change either.
    install(serverA);
    assertFalse(tls.reload());
    assertEquals(serialOf(serverA), tls.certificate().getSerialNumber());
  }

  @Test
  void newConnectionsGetTheNewCertificateAndOpenOnesKeepWorking() throws IOException {
    Tls server = Tls.load(install(serverA));
    Tls dialer = Tls.load(client);
    int port = echoServer(server);
    SSLSocket before = connect(dialer, port);
    assertEquals(serialOf(serverA), serial(before));
    assertEquals(1, echo(before, 1));

    install(serverB);
    assertTrue(server.reload());
    assertEquals(serialOf(serverB), server.certificate().getSerialNumber());

    SSLSocket after = connect(dialer, port);
    assertEquals(serialOf(serverB), serial(after), "a new connection sees the new certificate");
    for (int i = 0; i < 100; i++) {
      assertEquals(i, echo(before, i), "the connection opened before the reload is not dropped");
      assertEquals(-i, echo(after, -i));
    }
    assertEquals(serialOf(serverA), serial(before));
  }

  @Test
  void aHalfWrittenRotationKeepsTheOldIdentityUntilThePairIsComplete() throws IOException {
    Tls.Files f = install(serverA);
    Tls server = Tls.load(f);
    Tls dialer = Tls.load(client);
    int port = echoServer(server);

    // The new certificate lands before its key: the pair does not match.
    copy(serverB.cert(), f.cert());
    IOException e = assertThrows(IOException.class, server::reload);
    assertTrue(e.getMessage().contains("does not belong"), e.getMessage());
    assertEquals(serialOf(serverA), server.certificate().getSerialNumber());
    assertEquals(serialOf(serverA), serial(connect(dialer, port)), "still serving the old pair");

    copy(serverB.key(), f.key());
    assertTrue(server.reload());
    assertEquals(serialOf(serverB), serial(connect(dialer, port)));

    // A truncated or deleted file is refused the same way.
    Files.writeString(f.ca(), "");
    assertThrows(IOException.class, server::reload);
    Files.delete(f.key());
    assertThrows(IOException.class, server::reload);
    assertEquals(serialOf(serverB), serial(connect(dialer, port)));
  }

  @Test
  void aNewCaRefusesOldPeersOnTheirNextConnectionEvenWithATicketToResume() throws IOException {
    Tls.Files f = install(serverA);
    Tls server = Tls.load(f);
    Tls dialer = Tls.load(client);
    int port = echoServer(server);
    SSLSocket before = connect(dialer, port);
    assertEquals(7, echo(before, 7));
    // A second connection, so the dialer holds a resumable session for this server.
    SSLSocket second = connect(dialer, port);
    assertEquals(8, echo(second, 8));

    // The server keeps its certificate but now trusts only CA two.
    copy(fromTwo.ca(), f.ca());
    assertTrue(server.reload());

    // A refused client certificate surfaces after the dialer's handshake, on the first exchange.
    IOException refused =
        assertThrows(
            IOException.class,
            () -> {
              SSLSocket s = connect(dialer, port);
              echo(s, 9);
            });
    assertNotNull(refused);
    assertEquals(10, echo(before, 10), "connections made under the old CA stay up");
    assertEquals(11, echo(second, 11));

    Tls stranger = Tls.load(new Tls.Files(fromTwo.cert(), fromTwo.key(), serverA.ca()));
    assertEquals(12, echo(connect(stranger, port), 12), "a peer from the new CA is accepted");
  }

  @Test
  void theHttpsContextFollowsReloads() throws IOException {
    Tls.Files f = install(serverA);
    Tls tls = Tls.load(f);
    SSLContext ctx = tls.httpsConfigurator().getSSLContext();
    assertEquals("TLSv1.3", ctx.getProtocol());
    SSLEngine engine = ctx.createSSLEngine("localhost", 443);
    assertFalse(engine.getUseClientMode());
    assertNotNull(ctx.createSSLEngine());
    assertNotNull(ctx.getSocketFactory());
    assertNotNull(ctx.getServerSocketFactory());
    assertNotNull(ctx.getDefaultSSLParameters());
    assertTrue(List.of(ctx.getSupportedSSLParameters().getProtocols()).contains("TLSv1.3"));
    var serverSessions = ctx.getServerSessionContext();
    var clientSessions = ctx.getClientSessionContext();
    install(serverB);
    assertTrue(tls.reload());
    assertNotEquals(
        serverSessions, ctx.getServerSessionContext(), "sessions start afresh after a reload");
    assertNotEquals(clientSessions, ctx.getClientSessionContext());
    assertThrows(UnsupportedOperationException.class, () -> ctx.init(null, null, null));
  }

  @Test
  void anIdentityBuiltInMemoryCannotReload() throws IOException {
    Tls tls =
        Tls.of(
            Tls.certificates(serverA.cert(), "cert"),
            Tls.privateKey(serverA.key()),
            Tls.certificates(serverA.ca(), "ca"));
    assertTrue(tls.files().isEmpty());
    assertThrows(IllegalStateException.class, tls::reload);
    assertEquals(
        Tls.load(serverA).files().orElseThrow(), serverA, "a loaded identity knows its files");
  }
}
