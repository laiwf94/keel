package io.github.laiwf94.keel.net;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Certificate authorities and node certificates for tests, made with the JDK's keytool so no test
 * dependency is needed. Each identity is written as the three PEM files a node is configured with.
 */
public final class TestPki {
  private static final String PASS = "testpass";

  private final Path dir;
  private final String caAlias;

  private TestPki(Path dir, String caAlias) {
    this.dir = dir;
    this.caAlias = caAlias;
  }

  /** A new self-signed EC P-256 CA in {@code dir}. */
  public static TestPki ca(Path dir, String name) throws IOException {
    Files.createDirectories(dir);
    TestPki pki = new TestPki(dir, name);
    pki.keytool(
        "-genkeypair",
        "-alias",
        name,
        "-keyalg",
        "EC",
        "-groupname",
        "secp256r1",
        "-dname",
        "CN=" + name,
        "-validity",
        "30",
        "-ext",
        "bc:c",
        "-keystore",
        pki.store(name));
    pki.keytool(
        "-exportcert",
        "-rfc",
        "-alias",
        name,
        "-keystore",
        pki.store(name),
        "-file",
        pki.dir.resolve(name + ".crt").toString());
    return pki;
  }

  /** The CA certificate as a PEM file. */
  public Path caCert() {
    return dir.resolve(caAlias + ".crt");
  }

  /** This CA's own self-signed certificate and key, as a node would present them. */
  Tls.Files selfSigned(Path trust) throws IOException {
    Path key = dir.resolve(caAlias + ".key");
    Files.writeString(key, pem("PRIVATE KEY", privateKey(caAlias).getEncoded()));
    return new Tls.Files(caCert(), key, trust);
  }

  /** A node certificate valid from now for 30 days. */
  public Tls.Files issue(String name) throws IOException {
    return issue(name, null, 30);
  }

  /**
   * A node certificate whose validity starts at {@code startDate} (keytool syntax, such as {@code
   * -10d}; null for now) and lasts {@code days}.
   */
  public Tls.Files issue(String name, String startDate, int days) throws IOException {
    return issue(name, startDate, days, "ip:127.0.0.1,dns:localhost");
  }

  /** A node certificate valid from now for 30 days that names only the hosts in {@code san}. */
  public Tls.Files issueFor(String name, String san) throws IOException {
    return issue(name, null, 30, san);
  }

  private Tls.Files issue(String name, String startDate, int days, String san) throws IOException {
    keytool(
        "-genkeypair",
        "-alias",
        name,
        "-keyalg",
        "EC",
        "-groupname",
        "secp256r1",
        "-dname",
        "CN=" + name,
        "-validity",
        "30",
        "-keystore",
        store(name));
    Path csr = dir.resolve(name + ".csr");
    keytool("-certreq", "-alias", name, "-keystore", store(name), "-file", csr.toString());
    List<String> gen = new ArrayList<>();
    gen.addAll(
        List.of(
            "-gencert",
            "-rfc",
            "-alias",
            caAlias,
            "-keystore",
            store(caAlias),
            "-infile",
            csr.toString(),
            "-outfile",
            dir.resolve(name + ".crt").toString(),
            "-validity",
            Integer.toString(days),
            "-ext",
            "ku:c=digitalSignature",
            "-ext",
            "eku=serverAuth,clientAuth",
            "-ext",
            "san=" + san));
    if (startDate != null) {
      gen.add("-startdate");
      gen.add(startDate);
    }
    keytool(gen.toArray(new String[0]));
    Path key = dir.resolve(name + ".key");
    Files.writeString(key, pem("PRIVATE KEY", privateKey(name).getEncoded()));
    return new Tls.Files(dir.resolve(name + ".crt"), key, caCert());
  }

  private Key privateKey(String alias) throws IOException {
    try (InputStream in = Files.newInputStream(Path.of(store(alias)))) {
      KeyStore ks = KeyStore.getInstance("PKCS12");
      ks.load(in, PASS.toCharArray());
      return ks.getKey(alias, PASS.toCharArray());
    } catch (GeneralSecurityException e) {
      throw new IOException(e);
    }
  }

  static String pem(String type, byte[] der) {
    return "-----BEGIN "
        + type
        + "-----\n"
        + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der)
        + "\n-----END "
        + type
        + "-----\n";
  }

  private String store(String alias) {
    return dir.resolve(alias + ".p12").toString();
  }

  private void keytool(String... args) throws IOException {
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
    cmd.addAll(List.of(args));
    cmd.addAll(List.of("-storetype", "PKCS12", "-storepass", PASS, "-noprompt"));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String output;
    try (InputStream out = p.getInputStream()) {
      output = new String(out.readAllBytes(), StandardCharsets.UTF_8);
    }
    try {
      if (!p.waitFor(60, TimeUnit.SECONDS) || p.exitValue() != 0) {
        throw new IOException("keytool " + String.join(" ", args) + " failed:\n" + output);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }
}
