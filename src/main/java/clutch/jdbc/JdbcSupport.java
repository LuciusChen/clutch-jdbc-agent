package clutch.jdbc;

import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Shared low-level JDBC and runtime utilities used across agent packages.
 */
public final class JdbcSupport {

    private JdbcSupport() {}

    /** Return a daemon {@link ThreadFactory} naming threads {@code threadName}. */
    public static ThreadFactory daemonThreadFactory(String threadName) {
        return runnable -> {
            Thread thread = new Thread(runnable, threadName);
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * Create a bounded, non-queuing daemon thread pool whose idle threads time
     * out after 60 seconds.
     */
    public static ExecutorService newBoundedDaemonPool(int maxThreads, String threadName) {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(
            maxThreads,
            maxThreads,
            60L,
            TimeUnit.SECONDS,
            new SynchronousQueue<>(),
            daemonThreadFactory(threadName));
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /** Return whether {@code productName} identifies an Oracle database. */
    public static boolean isOracleProduct(String productName) {
        return productName != null
            && productName.toLowerCase(Locale.ROOT).contains("oracle");
    }

    /** Return whether {@code conn} is connected to an Oracle database. */
    public static boolean isOracle(Connection conn) throws SQLException {
        return isOracleProduct(conn.getMetaData().getDatabaseProductName());
    }

    /**
     * Build an insertion-ordered map from alternating key/value pairs, omitting
     * entries whose value is {@code null}.
     */
    public static Map<String, Object> entryMap(Object... kvs) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kvs.length; i += 2) {
            Object value = kvs[i + 1];
            if (value != null) {
                map.put((String) kvs[i], value);
            }
        }
        return map;
    }

    /** Apply an optional JDBC prefetch hint to {@code stmt}, ignoring unsupported drivers. */
    public static void setFetchSizeQuietly(Statement stmt, int fetchSize) {
        try {
            stmt.setFetchSize(fetchSize);
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError ignored) {
            // Optional prefetch hint; callers still bound rows per batch.
        }
    }

    /** Apply an optional JDBC prefetch hint to {@code rs}, ignoring unsupported drivers. */
    public static void setFetchSizeQuietly(ResultSet rs, int fetchSize) {
        try {
            rs.setFetchSize(fetchSize);
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError ignored) {
            // Optional driver hint; callers still bound rows per batch.
        }
    }

    /** Free an optional JDBC 4 {@link Clob} locator, ignoring unsupported drivers. */
    public static void freeQuietly(Clob clob) {
        if (clob == null) {
            return;
        }
        try {
            clob.free();
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError ignored) {
            // Optional JDBC 4 cleanup; drivers without locator free() ignore it.
        }
    }

    /** Free an optional JDBC 4 {@link Blob} locator, ignoring unsupported drivers. */
    public static void freeQuietly(Blob blob) {
        freeQuietly(blob, null);
    }

    /**
     * Free a {@link Blob} locator, logging unexpected failures to {@code log}
     * when provided and ignoring unsupported JDBC 4 {@code free()} calls.
     */
    public static void freeQuietly(Blob blob, System.Logger log) {
        if (blob == null) {
            return;
        }
        try {
            blob.free();
        } catch (SQLFeatureNotSupportedException | UnsupportedOperationException
                 | AbstractMethodError ignored) {
            // Optional JDBC 4 cleanup; drivers without locator free() ignore it.
        } catch (Exception e) {
            if (log != null) {
                log.log(System.Logger.Level.WARNING,
                    "Failed to free JDBC BLOB during cleanup", e);
            }
        }
    }

    /**
     * Close a JDBC resource without propagating failures. For a {@link Connection},
     * skips {@code close()} when {@link Connection#isClosed()} already reports true.
     */
    public static void closeQuietly(AutoCloseable resource, System.Logger log, String label) {
        if (resource == null) {
            return;
        }
        try {
            if (resource instanceof Connection connection) {
                if (!connection.isClosed()) {
                    connection.close();
                }
            } else {
                resource.close();
            }
        } catch (Exception e) {
            if (log != null) {
                log.log(System.Logger.Level.WARNING,
                    "Failed to close " + label + " during cleanup", e);
            }
        }
    }
}
