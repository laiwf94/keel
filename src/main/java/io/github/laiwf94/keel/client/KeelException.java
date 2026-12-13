package io.github.laiwf94.keel.client;

/** A request that failed. {@link #outcomeUnknown()} says whether a write may still have applied. */
public class KeelException extends Exception {
  private static final long serialVersionUID = 1L;
  private final int status;
  private final boolean outcomeUnknown;

  public KeelException(String message, int status, boolean outcomeUnknown) {
    super(message);
    this.status = status;
    this.outcomeUnknown = outcomeUnknown;
  }

  /** The HTTP status of the last response, or 0 if no response arrived. */
  public int status() {
    return status;
  }

  public boolean outcomeUnknown() {
    return outcomeUnknown;
  }

  /** A conditional write found a different version; nothing changed. */
  public static final class Conflict extends KeelException {
    private static final long serialVersionUID = 1L;
    private final long currentVersion;

    public Conflict(long currentVersion) {
      super("version conflict; current version " + currentVersion, 412, false);
      this.currentVersion = currentVersion;
    }

    public long currentVersion() {
      return currentVersion;
    }
  }

  /**
   * A watch asked for changes older than the node still holds, or fell that far behind. Read the
   * keys again and watch from the read's applied index plus one.
   */
  public static final class Compacted extends KeelException {
    private static final long serialVersionUID = 1L;
    private final long oldestVersion;

    public Compacted(long oldestVersion) {
      super("watch history compacted; oldest version held is " + oldestVersion, 410, false);
      this.oldestVersion = oldestVersion;
    }

    public long oldestVersion() {
      return oldestVersion;
    }
  }
}
