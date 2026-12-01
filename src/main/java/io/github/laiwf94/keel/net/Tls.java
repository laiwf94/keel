package io.github.laiwf94.keel.net;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * TLS 1.3 with mutual certificate authentication, from PEM files and the JDK alone.
 *
 * <p>A node presents the certificate chain in {@code cert} with the private key in {@code key}, and
 * accepts a peer only if the peer's chain leads to one of the certificates in {@code ca} and every
 * certificate in it is within its validity period. Peer names are not checked against the
 * certificate: any certificate the CA issued is accepted, and the cluster-secret {@link Handshake}
 * that runs inside the TLS session then binds the connection to a node id.
 *
 * <p>The files can be replaced while the node runs: {@link #reload()} reads them again and, if they
 * changed and still form a valid identity, makes every new connection use them. Connections that
 * are already open keep the session they negotiated, so nothing is dropped. Each reload builds a
 * fresh JDK context, so sessions and resumption tickets issued under the old certificates or CA
 * cannot be resumed: a peer the new CA no longer trusts is refused on its next connection.
 */
public final class Tls {
  /** The three PEM files a node is configured with. */
  public record Files(Path cert, Path key, Path ca) {}

  private static final String[] PROTOCOLS = {"TLSv1.3"};
  private static final char[] NO_PASSWORD = new char[0];

  /** The context and certificate in use, and a digest of the file contents they came from. */
  private record Current(SSLContext context, X509Certificate certificate, String digest) {}

  private final Optional<Files> files;
  private final SSLContext live;
  private volatile Current current;

  private Tls(Optional<Files> files, Current first) {
    this.files = files;
    this.current = first;
    this.live = new LiveContext(this);
  }

  /**
   * Reads and checks the files: the chain must be non-empty, the key must be an unencrypted PKCS#8
   * key that belongs to the first certificate, and the CA file must hold at least one certificate.
   *
   * @throws IOException if a file cannot be read or does not hold what it should
   */
  public static Tls load(Files f) throws IOException {
    return new Tls(Optional.of(f), read(f));
  }

  static Tls of(List<X509Certificate> chain, PrivateKey key, List<X509Certificate> cas)
      throws IOException {
    return new Tls(Optional.empty(), build(chain, key, cas, ""));
  }

  /**
   * Reads the files again. If their contents differ from what is in use and they pass every check
   * {@link #load} makes, new connections use them from now on and this returns true. If nothing
   * changed it returns false. If the new files are bad it throws and the old certificates stay in
   * use, so a half-written rotation (a new certificate next to the old key) is harmless: the next
   * reload picks the pair up once both are in place.
   *
   * @throws IOException if a file cannot be read or does not hold what it should
   * @throws IllegalStateException if this instance was not loaded from files
   */
  public synchronized boolean reload() throws IOException {
    Files f = files.orElseThrow(() -> new IllegalStateException("not loaded from files"));
    String digest = digest(f);
    if (digest.equals(current.digest())) {
      return false;
    }
    current = read(f, digest);
    return true;
  }

  /** The files this instance reloads from; empty if it was built in memory. */
  public Optional<Files> files() {
    return files;
  }

  private static Current read(Files f) throws IOException {
    return read(f, digest(f));
  }

  private static Current read(Files f, String digest) throws IOException {
    List<X509Certificate> chain = certificates(f.cert(), "--tls-cert");
    PrivateKey key = privateKey(f.key());
    List<X509Certificate> cas = certificates(f.ca(), "--tls-ca");
    return build(chain, key, cas, digest);
  }

  /** SHA-256 over the three files' lengths and contents, to tell whether any of them changed. */
  private static String digest(Files f) throws IOException {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      Path[] paths = {f.cert(), f.key(), f.ca()};
      String[] flags = {"--tls-cert", "--tls-key", "--tls-ca"};
      for (int i = 0; i < paths.length; i++) {
        byte[] b;
        try {
          b = java.nio.file.Files.readAllBytes(paths[i]);
        } catch (IOException e) {
          throw new IOException(
              "cannot read " + flags[i] + " " + paths[i] + ": " + e.getMessage(), e);
        }
        md.update(java.nio.ByteBuffer.allocate(8).putLong(b.length).array());
        md.update(b);
      }
      return java.util.HexFormat.of().formatHex(md.digest());
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("SHA-256 is unavailable", e);
    }
  }

  private static Current build(
      List<X509Certificate> chain, PrivateKey key, List<X509Certificate> cas, String digest)
      throws IOException {
    if (!matches(key, chain.get(0))) {
      throw new IOException(
          "the --tls-key does not belong to the first certificate in --tls-cert ("
              + chain.get(0).getSubjectX500Principal().getName()
              + ")");
    }
    try {
      KeyStore identity = KeyStore.getInstance("PKCS12");
      identity.load(null, null);
      identity.setKeyEntry("node", key, NO_PASSWORD, chain.toArray(new Certificate[0]));
      KeyManagerFactory kmf = KeyManagerFactory.getInstance("PKIX");
      kmf.init(identity, NO_PASSWORD);

      KeyStore anchors = KeyStore.getInstance("PKCS12");
      anchors.load(null, null);
      for (int i = 0; i < cas.size(); i++) {
        anchors.setCertificateEntry("ca-" + i, cas.get(i));
      }
      TrustManagerFactory tmf = TrustManagerFactory.getInstance("PKIX");
      tmf.init(anchors);

      SSLContext ctx = SSLContext.getInstance("TLSv1.3");
      ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
      return new Current(ctx, chain.get(0), digest);
    } catch (GeneralSecurityException e) {
      throw new IOException("cannot set up TLS: " + e.getMessage(), e);
    }
  }

  /**
   * A context for a client of the HTTPS API that trusts only the CA certificates in {@code caFile}
   * (the CA is pinned: the JDK's default trust store is not consulted) and speaks only TLS 1.3. The
   * server's certificate must also name the host the client dials, which the JDK's HTTP client
   * checks.
   *
   * @throws IOException if the file cannot be read or holds no certificate
   */
  public static SSLContext trusting(Path caFile) throws IOException {
    List<X509Certificate> cas = certificates(caFile, "--tls-ca");
    try {
      KeyStore anchors = KeyStore.getInstance("PKCS12");
      anchors.load(null, null);
      for (int i = 0; i < cas.size(); i++) {
        anchors.setCertificateEntry("ca-" + i, cas.get(i));
      }
      TrustManagerFactory tmf = TrustManagerFactory.getInstance("PKIX");
      tmf.init(anchors);
      SSLContext ctx = SSLContext.getInstance("TLSv1.3");
      ctx.init(null, tmf.getTrustManagers(), new SecureRandom());
      return ctx;
    } catch (GeneralSecurityException e) {
      throw new IOException("cannot set up TLS: " + e.getMessage(), e);
    }
  }

  /**
   * Configures the JDK's HTTPS server to present this node's certificate over TLS 1.3. Clients are
   * not asked for a certificate: they authenticate with bearer tokens inside the session.
   */
  public HttpsConfigurator httpsConfigurator() {
    // The JDK's HTTPS server keeps the context it is given for its whole life, so it gets the live
    // context, which hands out engines from whatever context is current when a client connects.
    return new HttpsConfigurator(live) {
      @Override
      public void configure(HttpsParameters params) {
        SSLParameters p = getSSLContext().getDefaultSSLParameters();
        p.setProtocols(PROTOCOLS.clone());
        p.setNeedClientAuth(false);
        params.setSSLParameters(p);
      }
    };
  }

  /** The certificate this node presents on new connections. */
  public X509Certificate certificate() {
    return current.certificate();
  }

  /**
   * Layers the listening side of a TLS session over an accepted connection. The handshake runs on
   * the first read or write, or on {@link SSLSocket#startHandshake()}, and fails unless the dialer
   * presents a certificate the CA issued. Closing the returned socket closes {@code raw}.
   */
  SSLSocket accept(Socket raw) throws IOException {
    SSLSocket s =
        (SSLSocket)
            current
                .context()
                .getSocketFactory()
                .createSocket(raw, raw.getInetAddress().getHostAddress(), raw.getPort(), true);
    s.setUseClientMode(false);
    SSLParameters p = s.getSSLParameters();
    p.setProtocols(PROTOCOLS);
    p.setNeedClientAuth(true);
    s.setSSLParameters(p);
    return s;
  }

  /** Layers the dialing side of a TLS session over a connected socket. */
  SSLSocket dial(Socket raw, InetSocketAddress peer) throws IOException {
    SSLSocket s =
        (SSLSocket)
            current
                .context()
                .getSocketFactory()
                .createSocket(raw, peer.getHostString(), peer.getPort(), true);
    s.setUseClientMode(true);
    SSLParameters p = s.getSSLParameters();
    p.setProtocols(PROTOCOLS);
    s.setSSLParameters(p);
    return s;
  }

  static List<X509Certificate> certificates(Path file, String flag) throws IOException {
    List<byte[]> blocks = pem(read(file, flag), "CERTIFICATE");
    if (blocks.isEmpty()) {
      throw new IOException(flag + " " + file + " holds no PEM CERTIFICATE block");
    }
    List<X509Certificate> out = new ArrayList<>();
    try {
      CertificateFactory cf = CertificateFactory.getInstance("X.509");
      for (byte[] der : blocks) {
        out.add((X509Certificate) cf.generateCertificate(new ByteArrayInputStream(der)));
      }
    } catch (GeneralSecurityException e) {
      throw new IOException(flag + " " + file + " holds a malformed certificate", e);
    }
    return out;
  }

  static PrivateKey privateKey(Path file) throws IOException {
    String text = read(file, "--tls-key");
    for (String other : List.of("ENCRYPTED PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY")) {
      if (text.contains("-----BEGIN " + other + "-----")) {
        throw new IOException(
            "--tls-key "
                + file
                + " holds an "
                + other
                + "; convert it to an unencrypted PKCS#8 key with"
                + " openssl pkcs8 -topk8 -nocrypt");
      }
    }
    List<byte[]> blocks = pem(text, "PRIVATE KEY");
    if (blocks.size() != 1) {
      throw new IOException(
          "--tls-key "
              + file
              + " must hold exactly one PEM PRIVATE KEY block, not "
              + blocks.size());
    }
    PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(blocks.get(0));
    for (String alg : List.of("RSA", "EC", "Ed25519", "Ed448")) {
      try {
        return KeyFactory.getInstance(alg).generatePrivate(spec);
      } catch (GeneralSecurityException e) {
        // Not this algorithm; try the next.
      }
    }
    throw new IOException("--tls-key " + file + " is not an RSA, EC or EdDSA PKCS#8 key");
  }

  /** Whether {@code key} is the private half of the certificate's public key. */
  private static boolean matches(PrivateKey key, X509Certificate cert) throws IOException {
    String alg =
        switch (key.getAlgorithm().toUpperCase(Locale.ROOT)) {
          case "RSA" -> "SHA256withRSA";
          case "EC" -> "SHA256withECDSA";
          default -> "EdDSA";
        };
    byte[] probe = "keel key check".getBytes(StandardCharsets.US_ASCII);
    try {
      Signature signer = Signature.getInstance(alg);
      signer.initSign(key);
      signer.update(probe);
      byte[] sig = signer.sign();
      Signature verifier = Signature.getInstance(alg);
      verifier.initVerify(cert.getPublicKey());
      verifier.update(probe);
      return verifier.verify(sig);
    } catch (GeneralSecurityException e) {
      // A key of another type than the certificate's: they cannot match.
      return false;
    }
  }

  private static String read(Path file, String flag) throws IOException {
    try {
      return java.nio.file.Files.readString(file, StandardCharsets.US_ASCII);
    } catch (IOException e) {
      throw new IOException("cannot read " + flag + " " + file + ": " + e.getMessage(), e);
    }
  }

  /** The decoded bodies of every {@code -----BEGIN type-----} block, in order. */
  static List<byte[]> pem(String text, String type) throws IOException {
    String begin = "-----BEGIN " + type + "-----";
    String end = "-----END " + type + "-----";
    List<byte[]> out = new ArrayList<>();
    int at = 0;
    while ((at = text.indexOf(begin, at)) >= 0) {
      int body = at + begin.length();
      int stop = text.indexOf(end, body);
      if (stop < 0) {
        throw new IOException("PEM " + type + " block without its END line");
      }
      try {
        out.add(Base64.getMimeDecoder().decode(text.substring(body, stop)));
      } catch (IllegalArgumentException e) {
        throw new IOException("PEM " + type + " block is not valid base64", e);
      }
      at = stop + end.length();
    }
    return out;
  }

  /**
   * An {@link SSLContext} whose every operation goes to the context that is current at the time,
   * for holders such as the JDK's HTTPS server that keep one context forever.
   */
  private static final class LiveContext extends SSLContext {
    LiveContext(Tls tls) {
      super(new Spi(tls), tls.current.context().getProvider(), "TLSv1.3");
    }
  }

  private static final class Spi extends SSLContextSpi {
    private final Tls tls;

    Spi(Tls tls) {
      this.tls = tls;
    }

    private SSLContext now() {
      return tls.current.context();
    }

    @Override
    protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom sr) {
      throw new UnsupportedOperationException("a live TLS context is initialised from its files");
    }

    @Override
    protected SSLSocketFactory engineGetSocketFactory() {
      return now().getSocketFactory();
    }

    @Override
    protected SSLServerSocketFactory engineGetServerSocketFactory() {
      return now().getServerSocketFactory();
    }

    @Override
    protected SSLEngine engineCreateSSLEngine() {
      return now().createSSLEngine();
    }

    @Override
    protected SSLEngine engineCreateSSLEngine(String host, int port) {
      return now().createSSLEngine(host, port);
    }

    @Override
    protected SSLSessionContext engineGetServerSessionContext() {
      return now().getServerSessionContext();
    }

    @Override
    protected SSLSessionContext engineGetClientSessionContext() {
      return now().getClientSessionContext();
    }

    @Override
    protected SSLParameters engineGetDefaultSSLParameters() {
      return now().getDefaultSSLParameters();
    }

    @Override
    protected SSLParameters engineGetSupportedSSLParameters() {
      return now().getSupportedSSLParameters();
    }
  }
}
