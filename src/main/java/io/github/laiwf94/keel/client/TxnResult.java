package io.github.laiwf94.keel.client;

import io.github.laiwf94.keel.codec.CodecException;
import io.github.laiwf94.keel.codec.JsonReader;
import java.util.Map;
import java.util.Optional;

/**
 * What a transaction did.
 *
 * @param succeeded every condition held and every write applied
 * @param version the log index the writes applied at, which is the new version of every key put; 0
 *     if the transaction failed
 * @param failedCompare the position of the first condition that failed, or -1
 * @param failedKey that condition's key. It is empty when a retry under a session returned the
 *     result of a first attempt that the server could not match to this body's conditions.
 */
public record TxnResult(
    boolean succeeded, long version, int failedCompare, Optional<String> failedKey) {
  static TxnResult parse(int status, byte[] body) throws KeelException {
    try {
      Map<?, ?> m = Wire.object(JsonReader.parse(body, 1, 16), "transaction result");
      if (status == 412) {
        Optional<String> key =
            m.containsKey("key") ? Optional.of(Wire.string(m.get("key"), "key")) : Optional.empty();
        return new TxnResult(
            false, 0, (int) Wire.number(m.get("failed_compare"), "failed_compare"), key);
      }
      return new TxnResult(true, Wire.number(m.get("version"), "version"), -1, Optional.empty());
    } catch (CodecException | IllegalArgumentException e) {
      throw new KeelException("unreadable transaction response: " + e.getMessage(), status, true);
    }
  }
}
