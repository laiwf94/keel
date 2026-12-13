package io.github.laiwf94.keel.client;

import java.nio.charset.StandardCharsets;

/** A key read by a scan, with its value (empty for a keys-only scan) and version. */
public final class KeyValue {
  private final String key;
  private final byte[] value;
  private final long version;

  KeyValue(String key, byte[] value, long version) {
    this.key = key;
    this.value = value;
    this.version = version;
  }

  public String key() {
    return key;
  }

  public byte[] value() {
    return value.clone();
  }

  public String text() {
    return new String(value, StandardCharsets.UTF_8);
  }

  public long version() {
    return version;
  }

  @Override
  public String toString() {
    return key + "@" + version;
  }
}
