package clutch.jdbc;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;

/**
 * Shared dynamic-proxy and JDBC driver-registration helpers for unit tests.
 */
public final class JdbcTestSupport {

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    private JdbcTestSupport() {}

    /** Create a dynamic proxy implementing {@code iface} backed by {@code handler}. */
    @SuppressWarnings("unchecked")
    public static <T> T proxy(Class<T> iface, InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(
            iface.getClassLoader(), new Class<?>[]{iface}, handler);
    }

    /** Register {@code driver} for the duration of {@code action}, always deregistering afterward. */
    public static void withDriver(Driver driver, ThrowingRunnable action) throws Exception {
        DriverManager.registerDriver(driver);
        try {
            action.run();
        } finally {
            DriverManager.deregisterDriver(driver);
        }
    }

    /** Register {@code driver} and disconnect {@code mgr} cleanly after {@code action}. */
    public static void withDriver(Driver driver, ConnectionManager mgr,
                                  ThrowingRunnable action) throws Exception {
        withDriver(driver, () -> {
            try {
                action.run();
            } finally {
                mgr.disconnectAll();
            }
        });
    }

    /** Return a one-column {@link ResultSetMetaData} proxy with the given name and SQL type. */
    public static ResultSetMetaData oneColumnMetadata(String name, String type) {
        return proxy(ResultSetMetaData.class, (_proxy, method, _args) -> switch (method.getName()) {
            case "getColumnCount" -> 1;
            case "getColumnLabel", "getColumnName" -> name;
            case "getColumnTypeName" -> type;
            case "unwrap" -> null;
            case "isWrapperFor" -> false;
            default -> throw new UnsupportedOperationException(method.getName());
        });
    }
}
