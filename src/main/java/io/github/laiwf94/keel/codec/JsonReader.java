package io.github.laiwf94.keel.codec;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A strict JSON reader (RFC 8259) for request bodies, bounded so that a hostile body cannot make it
 * use much more memory or stack than its own size.
 *
 * <p>Objects become a {@code Map<String, Object>} that keeps field order, arrays a {@code
 * List<Object>}, strings a {@code String}, {@code true} and {@code false} a {@code Boolean}, {@code
 * null} a {@link #NULL} marker, and numbers a {@code Long} when they are integers that fit in one.
 * A number with a fraction or exponent, or an integer outside the range of a long, is refused: no
 * keel request needs one, and refusing it is safer than rounding a version.
 *
 * <p>Beyond the grammar it refuses invalid UTF-8, duplicate field names, strings with a lone
 * surrogate (they would not encode back to UTF-8), nesting deeper than {@code maxDepth}, and more
 * than {@code maxValues} values in all, which caps the objects built for a body of any size.
 */
public final class JsonReader {
  /** The value of a JSON {@code null}, since collections here cannot hold Java's null. */
  public static final Object NULL =
      new Object() {
        @Override
        public String toString() {
          return "null";
        }
      };

  private final String text;
  private final int maxDepth;
  private final int maxValues;
  private int pos;
  private int values;

  private JsonReader(String text, int maxDepth, int maxValues) {
    this.text = text;
    this.maxDepth = maxDepth;
    this.maxValues = maxValues;
  }

  /**
   * Parses {@code utf8} as one JSON value, optionally surrounded by whitespace.
   *
   * @param maxDepth how deeply arrays and objects may nest; 1 allows one level of either
   * @param maxValues how many values, counting every container, member and element, the text may
   *     hold
   * @throws CodecException if the text is not valid JSON or exceeds a limit; the message says where
   */
  public static Object parse(byte[] utf8, int maxDepth, int maxValues) {
    if (maxDepth < 0 || maxValues < 1) {
      throw new IllegalArgumentException("bad limits");
    }
    String text;
    try {
      text =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .decode(ByteBuffer.wrap(utf8))
              .toString();
    } catch (CharacterCodingException e) {
      throw new CodecException("JSON is not valid UTF-8");
    }
    JsonReader r = new JsonReader(text, maxDepth, maxValues);
    r.skipSpace();
    Object v = r.value(0);
    r.skipSpace();
    if (r.pos != text.length()) {
      throw r.error("unexpected text after the value");
    }
    return v;
  }

  private CodecException error(String what) {
    return new CodecException("invalid JSON at character " + pos + ": " + what);
  }

  private void skipSpace() {
    while (pos < text.length()) {
      char c = text.charAt(pos);
      if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
        return;
      }
      pos++;
    }
  }

  private Object value(int depth) {
    if (++values > maxValues) {
      throw error("more than " + maxValues + " values");
    }
    if (pos >= text.length()) {
      throw error("unexpected end");
    }
    char c = text.charAt(pos);
    return switch (c) {
      case '{' -> object(depth + 1);
      case '[' -> array(depth + 1);
      case '"' -> string();
      case 't' -> literal("true", true);
      case 'f' -> literal("false", false);
      case 'n' -> literal("null", NULL);
      default -> {
        if (c == '-' || (c >= '0' && c <= '9')) {
          yield number();
        }
        throw error("unexpected character");
      }
    };
  }

  private Object literal(String word, Object v) {
    if (!text.startsWith(word, pos)) {
      throw error("unexpected character");
    }
    pos += word.length();
    return v;
  }

  private Map<String, Object> object(int depth) {
    if (depth > maxDepth) {
      throw error("nested deeper than " + maxDepth);
    }
    pos++;
    Map<String, Object> m = new LinkedHashMap<>();
    skipSpace();
    if (pos < text.length() && text.charAt(pos) == '}') {
      pos++;
      return m;
    }
    while (true) {
      skipSpace();
      if (pos >= text.length() || text.charAt(pos) != '"') {
        throw error("expected a field name");
      }
      int at = pos;
      String name = string();
      skipSpace();
      expect(':');
      skipSpace();
      Object v = value(depth);
      if (m.putIfAbsent(name, v) != null) {
        pos = at;
        throw error("duplicate field " + name);
      }
      skipSpace();
      if (pos < text.length() && text.charAt(pos) == ',') {
        pos++;
        continue;
      }
      expect('}');
      return m;
    }
  }

  private List<Object> array(int depth) {
    if (depth > maxDepth) {
      throw error("nested deeper than " + maxDepth);
    }
    pos++;
    List<Object> l = new ArrayList<>();
    skipSpace();
    if (pos < text.length() && text.charAt(pos) == ']') {
      pos++;
      return l;
    }
    while (true) {
      skipSpace();
      l.add(value(depth));
      skipSpace();
      if (pos < text.length() && text.charAt(pos) == ',') {
        pos++;
        continue;
      }
      expect(']');
      return l;
    }
  }

  private void expect(char c) {
    if (pos >= text.length() || text.charAt(pos) != c) {
      throw error("expected '" + c + "'");
    }
    pos++;
  }

  private String string() {
    pos++; // the opening quote
    StringBuilder sb = new StringBuilder();
    while (true) {
      if (pos >= text.length()) {
        throw error("unterminated string");
      }
      char c = text.charAt(pos);
      if (c == '"') {
        pos++;
        break;
      }
      if (c < 0x20) {
        throw error("control character in a string");
      }
      if (c != '\\') {
        sb.append(c);
        pos++;
        continue;
      }
      if (pos + 1 >= text.length()) {
        throw error("unterminated string");
      }
      char e = text.charAt(pos + 1);
      pos += 2;
      switch (e) {
        case '"' -> sb.append('"');
        case '\\' -> sb.append('\\');
        case '/' -> sb.append('/');
        case 'b' -> sb.append('\b');
        case 'f' -> sb.append('\f');
        case 'n' -> sb.append('\n');
        case 'r' -> sb.append('\r');
        case 't' -> sb.append('\t');
        case 'u' -> sb.append(hex4());
        default -> {
          pos -= 2;
          throw error("bad escape");
        }
      }
    }
    // Escapes can spell a lone surrogate, which no UTF-8 text holds.
    for (int i = 0; i < sb.length(); i++) {
      char c = sb.charAt(i);
      if (Character.isHighSurrogate(c)
          && i + 1 < sb.length()
          && Character.isLowSurrogate(sb.charAt(i + 1))) {
        i++;
      } else if (Character.isSurrogate(c)) {
        throw error("string holds a lone surrogate");
      }
    }
    return sb.toString();
  }

  private char hex4() {
    if (pos + 4 > text.length()) {
      throw error("bad \\u escape");
    }
    int v = 0;
    for (int i = 0; i < 4; i++) {
      int d = Character.digit(text.charAt(pos + i), 16);
      if (d < 0 || text.charAt(pos + i) > 'f') {
        throw error("bad \\u escape");
      }
      v = v * 16 + d;
    }
    pos += 4;
    return (char) v;
  }

  private Long number() {
    int start = pos;
    if (text.charAt(pos) == '-') {
      pos++;
    }
    int digits = pos;
    while (pos < text.length() && text.charAt(pos) >= '0' && text.charAt(pos) <= '9') {
      pos++;
    }
    if (pos == digits) {
      throw error("expected a digit");
    }
    if (text.charAt(digits) == '0' && pos - digits > 1) {
      pos = digits;
      throw error("leading zero");
    }
    if (pos < text.length()) {
      char c = text.charAt(pos);
      if (c == '.' || c == 'e' || c == 'E') {
        throw error("only integers are accepted");
      }
    }
    try {
      return Long.parseLong(text, start, pos, 10);
    } catch (NumberFormatException e) {
      pos = start;
      throw error("integer out of range");
    }
  }
}
