package io.github.laiwf94.keel.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;

/**
 * Golden files: the exact bytes of a format, kept as hex under src/test/resources/golden, so that a
 * change to a wire or disk format fails a test instead of passing unnoticed. Run the tests with
 * {@code -Dkeel.golden.update=true} to rewrite the files after a deliberate change, and bump the
 * format's version with it.
 */
public final class Golden {
  static final Path ROOT = Path.of("src", "test", "resources", "golden");
  private static final int BYTES_PER_LINE = 32;

  private Golden() {}

  /** Checks {@code actual} against the golden file {@code name}, or writes it in update mode. */
  public static void check(String name, byte[] actual) {
    Path file = ROOT.resolve(name);
    try {
      if (Boolean.getBoolean("keel.golden.update")) {
        Files.createDirectories(file.getParent());
        Files.writeString(file, hex(actual), StandardCharsets.US_ASCII);
        return;
      }
      assertTrue(
          Files.exists(file),
          "no golden file " + file + "; create it with -Dkeel.golden.update=true");
      assertArrayEquals(
          read(name),
          actual,
          "the bytes of "
              + name
              + " changed. A change to a format needs a new version; once it has one, rewrite the"
              + " file with -Dkeel.golden.update=true");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The bytes in the golden file {@code name}. */
  public static byte[] read(String name) {
    try {
      String text = Files.readString(ROOT.resolve(name), StandardCharsets.US_ASCII);
      return HexFormat.of().parseHex(text.replaceAll("\\s", ""));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String hex(byte[] b) {
    StringBuilder s = new StringBuilder();
    for (int i = 0; i < b.length; i += BYTES_PER_LINE) {
      s.append(HexFormat.of().formatHex(b, i, Math.min(b.length, i + BYTES_PER_LINE)));
      s.append('\n');
    }
    return s.toString();
  }
}
