package io.github.laiwf94.keel.client;

import java.util.List;
import java.util.Map;

/** Checks on the shape of a parsed response; each throws IllegalArgumentException naming what. */
final class Wire {
  private Wire() {}

  static Map<?, ?> object(Object o, String what) {
    if (o instanceof Map<?, ?> m) {
      return m;
    }
    throw new IllegalArgumentException(what + " is not an object");
  }

  static List<?> list(Object o, String what) {
    if (o instanceof List<?> l) {
      return l;
    }
    throw new IllegalArgumentException(what + " is not an array");
  }

  static String string(Object o, String what) {
    if (o instanceof String s) {
      return s;
    }
    throw new IllegalArgumentException(what + " is not a string");
  }

  static long number(Object o, String what) {
    if (o instanceof Long l) {
      return l;
    }
    throw new IllegalArgumentException(what + " is not an integer");
  }
}
