package io.github.laiwf94.keel.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.laiwf94.keel.obs.Json;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class JsonReaderTest {
  static Object parse(String s) {
    return JsonReader.parse(s.getBytes(StandardCharsets.UTF_8), 16, 10_000);
  }

  static String fails(String s) {
    return assertThrows(CodecException.class, () -> parse(s), s).getMessage();
  }

  @Test
  void readsEveryKindOfValue() {
    assertEquals(
        Map.of("a", List.of(1L, -2L, 0L), "b", "x", "c", true, "d", false, "e", Map.of()),
        parse(" {\"a\" : [1, -2,0], \"b\":\"x\",\"c\":true,\"d\":false,\"e\":{}}\r\n\t"));
    assertSame(JsonReader.NULL, parse("null"));
    assertEquals("null", JsonReader.NULL.toString());
    assertEquals(List.of(), parse("[ ]"));
    assertEquals(Long.MAX_VALUE, parse("9223372036854775807"));
    assertEquals(Long.MIN_VALUE, parse("-9223372036854775808"));
    assertEquals(List.of(JsonReader.NULL, List.of(List.of())), parse("[null,[[]]]"));
  }

  @Test
  void objectsKeepTheirFieldOrder() {
    Object o = parse("{\"z\":1,\"a\":2,\"m\":3}");
    assertEquals(List.of("z", "a", "m"), new ArrayList<>(((Map<?, ?>) o).keySet()));
  }

  @Test
  void decodesEveryEscape() {
    assertEquals("\"\\/\b\f\n\r\t", parse("\"\\\"\\\\\\/\\b\\f\\n\\r\\t\""));
    assertEquals("é€", parse("\"\\u00e9\\u20AC\""));
    assertEquals("\uD83D\uDE00", parse("\"\\ud83d\\ude00\""));
    assertEquals("\uD83D\uDE00 café", parse("\"\uD83D\uDE00 café\""));
  }

  @Test
  void refusesWhatIsNotJson() {
    String[] bad = {
      "",
      " ",
      "{",
      "[1,]",
      "[1 2]",
      "{\"a\":1,}",
      "{\"a\" 1}",
      "{a:1}",
      "{\"a\":1}x",
      "1 2",
      "tru",
      "nul",
      "falsy",
      "'x'",
      "\"abc",
      "\"a\\\"",
      "\"\\x\"",
      "\"\\u12\"",
      "\"\\u12g4\"",
      "\"\\u００１\"",
      "\"tab\there\"",
      "\"\\ud83d\"",
      "\"\\ude00\\ud83d\"",
      "01",
      "-",
      "-01",
      "+1",
      "1.5",
      "1e3",
      "1E3",
      "9223372036854775808",
      "-9223372036854775809",
      "[1]]",
      "{\"a\":1,\"a\":2}",
    };
    for (String s : bad) {
      String msg = fails(s);
      assertTrue(msg.startsWith("invalid JSON at character "), s + ": " + msg);
    }
    assertTrue(fails("{\"a\":1,\"a\":2}").contains("duplicate field a"));
    assertTrue(fails("1.5").contains("only integers"));
  }

  @Test
  void refusesInvalidUtf8() {
    byte[] bad = {'"', (byte) 0xC3, (byte) 0x28, '"'};
    assertEquals(
        "JSON is not valid UTF-8",
        assertThrows(CodecException.class, () -> JsonReader.parse(bad, 4, 10)).getMessage());
  }

  @Test
  void enforcesDepthAndValueLimits() {
    byte[] three = "{\"a\":[{\"b\":1}]}".getBytes(StandardCharsets.UTF_8);
    assertEquals(Map.of("a", List.of(Map.of("b", 1L))), JsonReader.parse(three, 3, 4));
    assertTrue(
        assertThrows(CodecException.class, () -> JsonReader.parse(three, 2, 100))
            .getMessage()
            .contains("nested deeper than 2"));
    assertTrue(
        assertThrows(CodecException.class, () -> JsonReader.parse(three, 3, 3))
            .getMessage()
            .contains("more than 3 values"));
    assertEquals(5L, JsonReader.parse("5".getBytes(StandardCharsets.UTF_8), 0, 1));
    assertThrows(
        CodecException.class, () -> JsonReader.parse("[]".getBytes(StandardCharsets.UTF_8), 0, 1));
    // Deep nesting fails on the limit, long before the stack.
    byte[] deep = "[".repeat(100_000).getBytes(StandardCharsets.UTF_8);
    assertThrows(CodecException.class, () -> JsonReader.parse(deep, 16, 1_000_000));
    // A long flat array stops at the value limit, before building a million elements.
    byte[] flat = ("[" + "0,".repeat(1_000_000) + "0]").getBytes(StandardCharsets.UTF_8);
    assertTrue(
        assertThrows(CodecException.class, () -> JsonReader.parse(flat, 4, 2048))
            .getMessage()
            .contains("more than 2048 values"));
    assertThrows(IllegalArgumentException.class, () -> JsonReader.parse(three, -1, 10));
    assertThrows(IllegalArgumentException.class, () -> JsonReader.parse(three, 3, 0));
  }

  /** What {@link Json} writes, this reads back unchanged, for any string and nesting. */
  @Test
  void readsBackWhatJsonWrites() {
    Random rnd = new Random(42);
    for (int i = 0; i < 2_000; i++) {
      Object v = randomValue(rnd, 0);
      assertEquals(v, parse(Json.toJson(v)), Json.toJson(v));
    }
  }

  private static Object randomValue(Random rnd, int depth) {
    int kind = rnd.nextInt(depth >= 4 ? 4 : 6);
    return switch (kind) {
      case 0 -> rnd.nextLong();
      case 1 -> rnd.nextBoolean();
      case 2, 3 -> randomString(rnd);
      case 4 -> {
        List<Object> l = new ArrayList<>();
        for (int n = rnd.nextInt(4); n > 0; n--) {
          l.add(randomValue(rnd, depth + 1));
        }
        yield l;
      }
      default -> {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int n = rnd.nextInt(4); n > 0; n--) {
          m.put(randomString(rnd), randomValue(rnd, depth + 1));
        }
        yield m;
      }
    };
  }

  private static String randomString(Random rnd) {
    StringBuilder sb = new StringBuilder();
    for (int n = rnd.nextInt(8); n > 0; n--) {
      int cp;
      do {
        cp =
            switch (rnd.nextInt(4)) {
              case 0 -> rnd.nextInt(0x80);
              case 1 -> rnd.nextInt(0x800);
              case 2 -> rnd.nextInt(0x10000);
              default -> 0x10000 + rnd.nextInt(0x100000);
            };
      } while (cp >= 0xD800 && cp <= 0xDFFF);
      sb.appendCodePoint(cp);
    }
    return sb.toString();
  }
}
