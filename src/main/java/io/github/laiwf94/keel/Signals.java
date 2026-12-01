package io.github.laiwf94.keel;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;

/**
 * POSIX signal handling through the JDK's {@code sun.misc.Signal}, reached by reflection so the
 * build needs no internal API at compile time. It lives in the {@code jdk.unsupported} module,
 * which every JDK since 9 ships and exports.
 */
final class Signals {
  private Signals() {}

  /**
   * Runs {@code action} whenever the process receives SIGHUP, in place of the JVM's default of
   * shutting down. The action runs on the JVM's signal thread and should return quickly.
   *
   * @return false if the handler could not be installed (no {@code jdk.unsupported}, a platform
   *     without SIGHUP, or a JVM started with {@code -Xrs}); SIGHUP then keeps its default
   */
  static boolean onHangup(Runnable action) {
    return on("HUP", action);
  }

  // The proxy's equals is identity, as Object's is; calling proxy.equals would recurse.
  @SuppressWarnings("ReferenceEquality")
  static boolean on(String name, Runnable action) {
    try {
      Class<?> signal = Class.forName("sun.misc.Signal");
      Class<?> handler = Class.forName("sun.misc.SignalHandler");
      Object sig = signal.getConstructor(String.class).newInstance(name);
      InvocationHandler h =
          (proxy, method, args) ->
              switch (method.getName()) {
                case "handle" -> {
                  action.run();
                  yield null;
                }
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                default -> "keel SIG" + name + " handler";
              };
      Object proxy = Proxy.newProxyInstance(handler.getClassLoader(), new Class<?>[] {handler}, h);
      signal.getMethod("handle", signal, handler).invoke(null, sig, proxy);
      return true;
    } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
      return false;
    }
  }
}
