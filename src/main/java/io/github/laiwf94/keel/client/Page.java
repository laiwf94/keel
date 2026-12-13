package io.github.laiwf94.keel.client;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * One page of a scan.
 *
 * @param kvs the entries, in key order
 * @param nextPageToken present when more entries follow; pass it back with the same scan
 * @param appliedIndex the node's applied index when it read the page. A watch from this index plus
 *     one sees every change after the page.
 */
public record Page(List<KeyValue> kvs, Optional<String> nextPageToken, long appliedIndex) {
  /** A page of 10,000 entries has four values each: the object and its three fields. */
  private static final int MAX_JSON_VALUES = 4 * Scan.MAX_LIMIT + 16;

  public Page {
    kvs = List.copyOf(kvs);
  }

  static Page parse(byte[] body, long appliedIndex) throws KeelException {
    try {
      Map<?, ?> top = Wire.object(JsonReader.parse(body, 3, MAX_JSON_VALUES), "scan");
      List<KeyValue> kvs = new ArrayList<>();
      Base64.Decoder base64 = Base64.getDecoder();
      for (Object o : Wire.list(top.get("kvs"), "kvs")) {
        Map<?, ?> m = Wire.object(o, "kvs entry");
        Object v = m.get("value");
        byte[] value = v == null ? new byte[0] : base64.decode(Wire.string(v, "value"));
        kvs.add(
            new KeyValue(
                Wire.string(m.get("key"), "key"), value, Wire.number(m.get("version"), "version")));
      }
      Optional<String> token = Optional.empty();
      if (Boolean.TRUE.equals(top.get("more"))) {
        token = Optional.of(Wire.string(top.get("next_page_token"), "next_page_token"));
      }
      return new Page(kvs, token, appliedIndex);
    } catch (CodecException | IllegalArgumentException e) {
      throw new KeelException("unreadable scan response: " + e.getMessage(), 200, false);
    }
  }
}
