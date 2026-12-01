package clutch.jdbc.handler;

import clutch.jdbc.ConnectionManager;
import clutch.jdbc.CursorManager;
import clutch.jdbc.model.Request;
import clutch.jdbc.model.Response;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLRecoverableException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DispatcherTest {

    private static final String DRIVER_CLASS = "com.example.Driver";

    private record ConnectRedactionCase(
            String name, SQLException failure, String url, String user, String password,
            Map<String, String> props, List<String> visibleError,
            List<String> visibleDiagnostics, List<String> hidden) {
        @Override
        public String toString() {
            return name;
        }
    }

    @ParameterizedTest
    @MethodSource("connectCases")
    void connectForwardsExplicitTimeouts(String url, String user, String password,
                                         Map<String, String> props,
                                         int connectTimeoutSeconds,
                                         int networkTimeoutSeconds,
                                         boolean autoCommit,
                                         int returnedConnId) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.returnedConnId = returnedConnId;
        Response response = dispatch(connMgr, 1, "connect",
            "url", url,
            "driver-class", DRIVER_CLASS,
            "user", user,
            "password", password,
            "props", props,
            "connect-timeout-seconds", connectTimeoutSeconds,
            "network-timeout-seconds", networkTimeoutSeconds,
            "validate-after-idle-seconds", 300,
            "auto-commit", autoCommit);

        assertTrue(response.ok);
        assertEquals(url, connMgr.url);
        assertEquals(user, connMgr.user);
        assertEquals(DRIVER_CLASS, connMgr.driverClass);
        assertEquals(password, connMgr.password);
        assertEquals(props, connMgr.props);
        assertEquals(connectTimeoutSeconds, connMgr.connectTimeoutSeconds);
        assertEquals(networkTimeoutSeconds, connMgr.networkTimeoutSeconds);
        assertEquals(300, connMgr.validateAfterIdleSeconds);
        assertEquals(autoCommit, connMgr.autoCommit);
        assertEquals(returnedConnId, ((Number) ((Map<?, ?>) response.result).get("conn-id")).intValue());
    }

    @Test
    void connectRequiresDriverClass() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        Response response = dispatch(connMgr, 81, "connect",
            "url", "jdbc:test:demo");

        assertFalse(response.ok);
        assertEquals("connect: 'driver-class' is required", response.error);
    }

    @Test
    void connectReturnsDiagnosticErrorWhenConnectionFails() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connectFailure = new java.sql.SQLNonTransientConnectionException(
            "reason-61",
            "08061",
            new java.net.ConnectException("root-61"));

        Response response = dispatch(connMgr, 61, "connect",
            "url", "jdbc:clickhouse://127.0.0.1:8123/testdb?password=secret-61&ssl=true",
            "driver-class", DRIVER_CLASS,
            "user", "test",
            "password", "test",
            "props", Map.of("http_header_COOKIE", "cookie-secret-61", "socket_timeout", "10"));

        assertFalse(response.ok);
        assertNotNull(response.error);
        assertTrue(response.error.contains("SQLNonTransientConnectionException"));
        assertTrue(response.error.contains("08061"));
        assertTrue(response.error.contains("reason-61"));
        assertTrue(response.error.contains("ConnectException"));
        assertTrue(response.error.contains("root-61"));
        Object diagObject = response.getClass().getField("diag").get(response);
        assertTrue(diagObject instanceof Map<?, ?>);
        Map<?, ?> diag = (Map<?, ?>) diagObject;
        assertEquals("connect", diag.get("category"));
        assertEquals("connect", diag.get("op"));
        assertEquals(61, ((Number) diag.get("request-id")).intValue());
        assertEquals("java.sql.SQLNonTransientConnectionException", diag.get("exception-class"));
        assertEquals("08061", diag.get("sql-state"));
        assertTrue(diag.get("cause-chain") instanceof List<?>);
        @SuppressWarnings("unchecked")
        Map<String, Object> context = (Map<String, Object>) diag.get("context");
        assertEquals("test", context.get("user"));
        String redactedUrl61 = (String) context.get("redacted-url");
        assertTrue(redactedUrl61.contains("?password=<redacted>"),
            "redacted URL must preserve '?' delimiter");
        assertFalse(redactedUrl61.contains("secret-61"));
        assertTrue(redactedUrl61.contains("ssl=true"),
            "non-secret URL parameter 'ssl=true' must be preserved");
        assertFalse(context.containsKey("password"));
        assertEquals(List.of("http_header_COOKIE", "socket_timeout"), context.get("property-keys"));
        assertFalse(diag.toString().contains("cookie-secret-61"));
    }

    @Test
    void connectDoesNotReturnDebugPayloadByDefault() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connectFailure = new java.sql.SQLNonTransientConnectionException(
            "reason-61",
            "08061",
            new java.net.ConnectException("root-61"));

        Response response = dispatch(connMgr, 76, "connect",
            "url", "jdbc:clickhouse://127.0.0.1:8123/testdb?password=secret-76&ssl=true",
            "driver-class", DRIVER_CLASS,
            "user", "test",
            "password", "test",
            "props", Map.of("http_header_COOKIE", "cookie-secret-76", "socket_timeout", "10"));

        assertFalse(response.ok);
        assertNull(response.getClass().getField("debug").get(response));
    }

    @Test
    void connectDebugPayloadIsOptInAndRedacted() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connectFailure = new java.sql.SQLNonTransientConnectionException(
            "reason-77 http_header_COOKIE=abc123",
            "08061",
            new java.net.ConnectException("root-77 secret-77"));

        Response response = dispatch(connMgr, 77, "connect",
            "url", "jdbc:clickhouse://127.0.0.1:8123/testdb?password=secret-77&ssl=true",
            "driver-class", DRIVER_CLASS,
            "user", "test",
            "password", "test",
            "props", Map.of("http_header_COOKIE", "abc123", "socket_timeout", "10"),
            "debug", true);

        assertFalse(response.ok);
        @SuppressWarnings("unchecked")
        Map<String, Object> debug = (Map<String, Object>) response.getClass().getField("debug").get(response);
        assertNotNull(debug);
        assertTrue(debug.get("thread") instanceof String);
        assertFalse(((String) debug.get("thread")).isBlank());
        @SuppressWarnings("unchecked")
        Map<String, Object> requestContext = (Map<String, Object>) debug.get("request-context");
        assertEquals("test", requestContext.get("user"));
        assertTrue(Objects.toString(requestContext.get("redacted-url"), "").contains("<redacted>"));
        String stackTrace = Objects.toString(debug.get("stack-trace"), "");
        assertTrue(stackTrace.contains("SQLNonTransientConnectionException"));
        assertFalse(stackTrace.contains("secret-77"));
        assertFalse(stackTrace.contains("abc123"));
    }

    @Test
    void connectDiagnosticsRedactSemicolonStyleUrlAndSecretMessages() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        String url =
            "jdbc:sqlserver://db.local:1433;encrypt=true;user=sa;password=secret-62;accessToken=token-62";
        connMgr.connectFailure = new java.sql.SQLNonTransientConnectionException(
            "connect failed for " + url + " cookie cookie-secret-62",
            "08001",
            new SQLException("root cause " + url + " cookie cookie-secret-62"));

        Response response = dispatch(connMgr, 62, "connect",
            "url", url,
            "driver-class", DRIVER_CLASS,
            "user", "sa",
            "password", "password-param-62",
            "props", Map.of("http_header_COOKIE", "cookie-secret-62", "socket_timeout", "10"));

        assertFalse(response.ok);
        assertFalse(response.error.contains("secret-62"));
        assertFalse(response.error.contains("token-62"));
        assertFalse(response.error.contains("cookie-secret-62"));
        Map<String, Object> diag = diagMap(response);
        @SuppressWarnings("unchecked")
        Map<String, Object> context = (Map<String, Object>) diag.get("context");
        String redactedUrl = (String) context.get("redacted-url");
        assertTrue(redactedUrl.startsWith("jdbc:sqlserver://db.local:1433;"),
            "redacted URL must preserve ';' delimiter after host");
        assertTrue(redactedUrl.contains(";password=<redacted>"));
        assertTrue(redactedUrl.contains(";accessToken=<redacted>"));
        assertTrue(redactedUrl.contains("encrypt=true"),
            "non-secret URL parameter 'encrypt=true' must be preserved");
        assertTrue(redactedUrl.contains("user=sa"),
            "non-secret URL parameter 'user=sa' must be preserved");
        assertFalse(redactedUrl.contains("secret-62"));
        assertFalse(redactedUrl.contains("token-62"));
        assertFalse(Objects.toString(diag.get("raw-message"), "").contains("secret-62"));
        assertFalse(Objects.toString(diag.get("raw-message"), "").contains("token-62"));
        assertFalse(Objects.toString(diag.get("raw-message"), "").contains("cookie-secret-62"));
        assertFalse(Objects.toString(diag.get("cause-chain"), "").contains("secret-62"));
        assertFalse(Objects.toString(diag.get("cause-chain"), "").contains("token-62"));
        assertFalse(Objects.toString(diag.get("cause-chain"), "").contains("cookie-secret-62"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("connectRedactionCases")
    void connectDiagnosticsRedactSecretsWithoutHidingIdentifiers(
            ConnectRedactionCase testCase) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connectFailure = testCase.failure();

        Response response = dispatch(connMgr, 70, "connect",
            "url", testCase.url(),
            "driver-class", DRIVER_CLASS,
            "user", testCase.user(),
            "password", testCase.password(),
            "props", testCase.props());

        assertFalse(response.ok);
        for (String visible : testCase.visibleError()) {
            assertTrue(response.error.contains(visible),
                testCase.name() + ": expected visible error text " + visible);
        }
        String rendered = response.error + " " + diagMap(response);
        for (String visible : testCase.visibleDiagnostics()) {
            assertTrue(rendered.contains(visible),
                testCase.name() + ": expected visible diagnostic text " + visible);
        }
        for (String hidden : testCase.hidden()) {
            assertFalse(rendered.contains(hidden),
                testCase.name() + ": leaked secret " + hidden);
        }
    }

    private static Stream<ConnectRedactionCase> connectRedactionCases() {
        String db2Url =
            "jdbc:db2://db.local:50000/sample:user=report;password=db2-secret-63;sslConnection=true;";
        String oracleUrl =
            "jdbc:oracle:thin:report/oracle-secret-63@//db.local:1521/ORCL";
        String mysqlUrl =
            "jdbc:mysql://db:3306/app?password=secret-71&token=tok-71-value&ssl=true";
        return Stream.of(
            new ConnectRedactionCase(
                "DB2 credential URL",
                new java.sql.SQLNonTransientConnectionException("connect failed for " + db2Url, "08001"),
                db2Url, "report", null, Map.of(), List.of(), List.of("<redacted>"),
                List.of("db2-secret-63")),
            new ConnectRedactionCase(
                "Oracle credential URL",
                new java.sql.SQLNonTransientConnectionException("connect failed for " + oracleUrl, "08001"),
                oracleUrl, "report", null, Map.of(), List.of(), List.of("<redacted>"),
                List.of("oracle-secret-63")),
            new ConnectRedactionCase(
                "short password and URL secret",
                new java.sql.SQLNonTransientConnectionException(
                    "test connection refused by testdb host", "08001",
                    new java.net.ConnectException("Connection to test-server timed out")),
                "jdbc:postgresql://localhost:5432/testdb?password=secret-70&sslmode=require",
                "testuser", "test", Map.of(),
                List.of("test connection refused", "testdb", "test-server"),
                List.of("?password=<redacted>", "sslmode=require"), List.of("secret-70")),
            new ConnectRedactionCase(
                "URL query secrets",
                new java.sql.SQLNonTransientConnectionException("Access denied: " + mysqlUrl, "28000"),
                mysqlUrl, "admin", "admin-pass-71", Map.of(), List.of(),
                List.of("<redacted>", "ssl=true"), List.of("secret-71", "tok-71-value")),
            new ConnectRedactionCase(
                "header property secrets",
                new java.sql.SQLNonTransientConnectionException(
                    "auth failed cookie session-cookie-72 token: header-token-72", "28000",
                    new SQLException("root cookie session-cookie-72")),
                "jdbc:clickhouse://127.0.0.1:8123/db", "user", "pw-72-longenough",
                Map.of("http_header_COOKIE", "session-cookie-72",
                       "http_header_Authorization", "header-token-72", "socket_timeout", "10"),
                List.of(), List.of("socket_timeout"),
                List.of("session-cookie-72", "header-token-72")),
            new ConnectRedactionCase(
                "secret-like metadata identifiers",
                new java.sql.SQLNonTransientConnectionException(
                    "Cannot find catalog 'tokenizer_db' schema 'auth_service' table 'credentials_log'",
                    "42000"),
                "jdbc:postgresql://localhost/tokenizer_db", "app", "real-secret-73-pwd",
                Map.of(), List.of("tokenizer_db", "auth_service", "credentials_log"),
                List.of(), List.of("real-secret-73-pwd")),
            new ConnectRedactionCase(
                "secret inside identifier boundaries",
                new java.sql.SQLNonTransientConnectionException(
                    "Cannot find table 'warehouse01_orders' on host warehouse01-db.local", "42000"),
                "jdbc:postgresql://warehouse01-db.local/app", "app", "warehouse01", Map.of(),
                List.of("warehouse01_orders", "warehouse01-db"), List.of(), List.of()),
            new ConnectRedactionCase(
                "short prefixed property secrets",
                new java.sql.SQLNonTransientConnectionException(
                    "connect failed http_header_COOKIE=abc123 proxyAuthorization: xyz789", "28000",
                    new SQLException("root http_header_COOKIE=abc123 proxyAuthorization: xyz789")),
                "jdbc:clickhouse://127.0.0.1:8123/db", "user", "pw-75-longenough",
                Map.of("http_header_COOKIE", "abc123", "proxyAuthorization", "xyz789",
                       "socket_timeout", "10"),
                List.of(), List.of("<redacted>"), List.of("abc123", "xyz789"))
        );
    }

    @Test
    void commitCallsConnectionCommit() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] committed = {false};
        connMgr.connection = connectionWithNoArgCall("commit", () -> committed[0] = true);
        Response response = dispatch(connMgr, 7, "commit", "conn-id", 7);

        assertTrue(response.ok);
        assertTrue(committed[0]);
    }

    @Test
    void rollbackCallsConnectionRollback() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] rolledBack = {false};
        connMgr.connection = connectionWithNoArgCall("rollback", () -> rolledBack[0] = true);
        Response response = dispatch(connMgr, 8, "rollback", "conn-id", 7);

        assertTrue(response.ok);
        assertTrue(rolledBack[0]);
    }

    @Test
    void setAutoCommitTrueCallsConnectionSetAutoCommit() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        Boolean[] capturedValue = {null};
        connMgr.connection = connectionWithBooleanCall("setAutoCommit", value -> capturedValue[0] = value);
        Response response = dispatch(connMgr, 9, "set-auto-commit",
            "conn-id", 7,
            "auto-commit", true);

        assertTrue(response.ok);
        assertTrue(capturedValue[0]);
        assertEquals(true, resultMap(response).get("auto-commit"));
    }

    @Test
    void setAutoCommitFalseCallsConnectionSetAutoCommit() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        Boolean[] capturedValue = {null};
        connMgr.connection = connectionWithBooleanCall("setAutoCommit", value -> capturedValue[0] = value);
        Response response = dispatch(connMgr, 10, "set-auto-commit",
            "conn-id", 7,
            "auto-commit", false);

        assertTrue(response.ok);
        assertFalse(capturedValue[0]);
        assertEquals(false, resultMap(response).get("auto-commit"));
    }

    @Test
    void setAutoCommitRejectsNonBooleanValues() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] called = {false};
        connMgr.connection = connectionWithBooleanCall(
            "setAutoCommit", _value -> called[0] = true);
        Response response = dispatch(connMgr, 82, "set-auto-commit",
            "conn-id", 7,
            "auto-commit", "clutch-jdbc-json-false");

        assertFalse(response.ok);
        assertTrue(response.error.contains("auto-commit"));
        assertFalse(called[0]);
    }

    @Test
    void savepointOpsRouteOpaqueIdsThroughConnectionManager() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.returnedSavepointId = 73;

        Response created = dispatch(connMgr, 83, "create-savepoint", "conn-id", 7);
        Response rolledBack = dispatch(
            connMgr, 84, "rollback-savepoint", "conn-id", 7, "savepoint-id", 73);
        Response released = dispatch(
            connMgr, 85, "release-savepoint", "conn-id", 7, "savepoint-id", 74);

        assertTrue(created.ok);
        assertEquals(73, resultMap(created).get("savepoint-id"));
        assertTrue(rolledBack.ok);
        assertTrue(released.ok);
        assertEquals(List.of(73), connMgr.rolledBackSavepointIds);
        assertEquals(List.of(74), connMgr.releasedSavepointIds);
    }

    @ParameterizedTest
    @MethodSource("nonExactIntegerParams")
    void foregroundOpsRejectFractionalAndOverflowingConnectionIds(Object connId) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();

        Response response = dispatch(connMgr, 820, "commit", "conn-id", connId);

        assertFalse(response.ok);
        assertTrue(response.error.contains("conn-id"), response.error);
        assertEquals(0, connMgr.primaryConnectionCalls);
    }

    @ParameterizedTest
    @MethodSource("nonExactIntegerParams")
    void connectRejectsFractionalAndOverflowingOptionalTimeouts(Object timeout) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();

        Response response = dispatch(connMgr, 821, "connect",
            "url", "jdbc:test:demo",
            "driver-class", DRIVER_CLASS,
            "connect-timeout-seconds", timeout);

        assertFalse(response.ok);
        assertTrue(response.error.contains("connect-timeout-seconds"), response.error);
        assertNull(connMgr.url, "invalid timeout must fail before ConnectionManager.connect");
    }

    @Test
    void connectRejectsNegativeValidationIdleThreshold() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();

        Response response = dispatch(connMgr, 823, "connect",
            "url", "jdbc:test:demo",
            "driver-class", DRIVER_CLASS,
            "validate-after-idle-seconds", -1);

        assertFalse(response.ok);
        assertTrue(response.error.contains("validate-after-idle-seconds"), response.error);
        assertNull(connMgr.url, "invalid threshold must fail before ConnectionManager.connect");
    }

    @ParameterizedTest
    @MethodSource("nonExactIntegerParams")
    void connectRejectsNonExactValidationIdleThreshold(Object threshold) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();

        Response response = dispatch(connMgr, 825, "connect",
            "url", "jdbc:test:demo",
            "driver-class", DRIVER_CLASS,
            "validate-after-idle-seconds", threshold);

        assertFalse(response.ok);
        assertTrue(response.error.contains("validate-after-idle-seconds"), response.error);
        assertNull(connMgr.url, "invalid threshold must fail before ConnectionManager.connect");
    }

    @Test
    void connectAcceptsDisabledValidationIdleThreshold() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();

        Response response = dispatch(connMgr, 826, "connect",
            "url", "jdbc:test:demo",
            "driver-class", DRIVER_CLASS,
            "validate-after-idle-seconds", 0);

        assertTrue(response.ok);
        assertEquals(0, connMgr.validateAfterIdleSeconds);
    }

    @ParameterizedTest
    @MethodSource("nonExactIntegerParams")
    void metadataOpsRejectFractionalAndOverflowingConnectionIds(Object connId) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = metadataConnectionWithSchemas(List.of("APP"));
        MetadataOps metadataOps = new MetadataOps(
            connMgr, new CursorManager(), new ThreadLocal<>());
        Request request = request(822, "get-schemas", "conn-id", connId);

        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> metadataOps.dispatch(request, CursorManager.Lane.METADATA));

        assertTrue(error.getMessage().contains("conn-id"), error.getMessage());
    }

    @Test
    void getSchemasUsesMetadataConnection() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> throw new AssertionError("primary connection should not serve metadata");
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.metadataConnection = metadataConnectionWithSchemas(List.of("APP", "REPORTING"));
        Response response = dispatch(connMgr, 11, "get-schemas", "conn-id", 7);

        assertTrue(response.ok);
        assertEquals(List.of("APP", "REPORTING"), resultMap(response).get("schemas"));
    }

    @Test
    void metadataRequestRetriesOnceAndPreparesDeadRetryReplacement() throws Exception {
        for (boolean retryFails : List.of(false, true)) {
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            AtomicInteger initialCalls = new AtomicInteger();
            AtomicInteger retryCalls = new AtomicInteger();
            AtomicInteger recoveredCalls = new AtomicInteger();
            Connection recovered = metadataConnection(recoveredCalls, null, "RECOVERED");
            connMgr.metadataConnection = metadataConnection(initialCalls,
                new SQLException("metadata connection closed", "08006"), null);
            connMgr.metadataReplacements = retryFails
                ? List.of(metadataConnection(retryCalls,
                              new SQLException("unclassified dead connection", "42000"), null),
                          recovered)
                : List.of(recovered);

            Response response = dispatch(connMgr, 84, "get-schemas", "conn-id", 7);

            if (retryFails) {
                assertFalse(response.ok);
                assertTrue(response.error.contains("unclassified dead connection"), response.error);
                assertFalse(diagMap(response).containsKey("connection-invalidated"),
                    "metadata-only recovery must not invalidate the logical connection");
                assertEquals(1, retryCalls.get());
                assertEquals(2, connMgr.metadataReconnects,
                    "retry failure must be offered to liveness-aware recovery");
                response = dispatch(connMgr, 85, "get-schemas", "conn-id", 7);
            }
            assertTrue(response.ok);
            assertEquals(List.of("RECOVERED"), resultMap(response).get("schemas"));
            assertEquals(1, initialCalls.get());
            assertEquals(1, recoveredCalls.get());
            assertEquals(retryFails ? 2 : 1, connMgr.metadataReconnects);
        }
    }

    @Test
    void metadataRestoreFailuresInvalidateReplacementForNextRequest() throws Exception {
        for (int failedRestore = 1; failedRestore <= 2; failedRestore++) {
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            AtomicInteger failedCalls = new AtomicInteger();
            AtomicInteger wrongSchemaCalls = new AtomicInteger();
            AtomicInteger recoveredCalls = new AtomicInteger();
            Connection failed = metadataConnection(failedCalls,
                new SQLException("ORA-12592: TNS:bad packet", "66000", 12592), null);
            Connection wrongSchema = metadataConnection(wrongSchemaCalls, null, "WRONG");
            Connection recovered = metadataConnection(recoveredCalls, null, "RECOVERED");
            connMgr.metadataConnection = failed;
            connMgr.metadataReplacements = failedRestore == 1
                ? List.of(wrongSchema, recovered)
                : List.of(failed, wrongSchema, recovered);
            connMgr.currentSchemaFailureAtReconnect = failedRestore;
            connMgr.currentSchemaFailure = new SQLException("schema restore failed", "42000");

            Response response = dispatch(connMgr, 840 + failedRestore,
                "get-schemas", "conn-id", 7);

            assertFalse(response.ok);
            assertTrue(response.error.contains(
                failedRestore == 1 ? "schema restore failed" : "ORA-12592"), response.error);
            assertFalse(diagMap(response).containsKey("connection-invalidated"),
                "invalidating metadata alone must keep the logical connection live");
            assertEquals(failedRestore, failedCalls.get(),
                "one request may run at most before and after one recovery");
            assertEquals(failedRestore, connMgr.metadataReconnects);
            assertEquals(0, wrongSchemaCalls.get(), "restore failure must precede dispatch");
            assertEquals(1, connMgr.metadataInvalidations);

            connMgr.currentSchemaFailure = null;
            Response nextResponse = dispatch(connMgr, 850 + failedRestore,
                "get-schemas", "conn-id", 7);

            assertTrue(nextResponse.ok);
            assertEquals(List.of("RECOVERED"), resultMap(nextResponse).get("schemas"));
            assertEquals(0, wrongSchemaCalls.get(), "invalidated metadata must not be reused");
            assertEquals(1, recoveredCalls.get());
            assertEquals(failedRestore + 1, connMgr.metadataReconnects);
        }
    }

    @Test
    void metadataRequestsDoNotBlockForegroundExecute() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        RecordingStatementHandler stmt = new RecordingStatementHandler();
        connMgr.connection = proxyConnection(stmt);
        CountDownLatch metadataStarted = new CountDownLatch(1);
        CountDownLatch releaseMetadata = new CountDownLatch(1);
        connMgr.metadataConnection = blockingMetadataConnectionWithSchemas(
            List.of("APP"), metadataStarted, releaseMetadata);
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Response> metadataFuture = executor.submit(
            () -> dispatcher.dispatch(request(78, "get-schemas", "conn-id", 7)));
        try {
            assertTrue(metadataStarted.await(1, TimeUnit.SECONDS));
            Response executeResponse = dispatcher.dispatch(request(
                79, "execute", "conn-id", 7, "sql", "DELETE FROM t WHERE 1=0"));

            assertTrue(executeResponse.ok);
            assertEquals("DELETE FROM t WHERE 1=0", stmt.executedSql);
            releaseMetadata.countDown();
            assertTrue(metadataFuture.get(1, TimeUnit.SECONDS).ok);
        } finally {
            releaseMetadata.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void bulkListingDoesNotBlockMetadataLookupOnBulkEligibleConnection() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch bulkStarted = new CountDownLatch(1);
        CountDownLatch releaseBulk = new CountDownLatch(1);
        CountDownLatch alreadyReleased = new CountDownLatch(0);
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = connectionBlockingOnGetTables(bulkStarted, releaseBulk);
        connMgr.metadataConnection = blockingMetadataConnectionWithSchemas(
            List.of("APP"), new CountDownLatch(1), alreadyReleased);
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Response> listing = executor.submit(
            () -> dispatcher.dispatch(request(880, "get-indexes", "conn-id", 7)));
        try {
            assertTrue(bulkStarted.await(1, TimeUnit.SECONDS));
            Response lookup = dispatcher.dispatch(request(881, "get-schemas", "conn-id", 7));

            assertTrue(lookup.ok, "a metadata lookup must not queue behind a bulk listing");
            assertEquals(List.of("APP"), resultMap(lookup).get("schemas"));
            releaseBulk.countDown();
            assertTrue(listing.get(1, TimeUnit.SECONDS).ok);
        } finally {
            releaseBulk.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void schemaWideListingStaysOnMetadataSessionWithoutBulkEligibility() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = false;
        connMgr.bulkConnection = null;
        connMgr.metadataConnection = connectionBlockingOnGetTables(
            new CountDownLatch(1), new CountDownLatch(0));
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response listing = dispatcher.dispatch(request(882, "get-indexes", "conn-id", 7));

            assertTrue(listing.ok, "other products keep listing on the metadata session");
            assertEquals(List.of(), resultMap(listing).get("indexes"));
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void tableScopedIndexLookupStaysOnMetadataLane() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = null;
        connMgr.metadataConnection = connectionWithEmptyIndexInfo();
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response lookup = dispatcher.dispatch(
                request(884, "get-indexes", "conn-id", 7, "table", "ORDERS"));

            assertTrue(lookup.ok, "a lookup naming a table is not a listing and keeps the metadata session");
            assertEquals(List.of(), resultMap(lookup).get("indexes"));
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "TEST_POSTGRES_URL", matches = ".+")
    void postgresMetadataDescribesTheRequestedObject() throws Exception {
        try (Connection conn = DriverManager.getConnection(System.getenv("TEST_POSTGRES_URL"));
             Statement sql = conn.createStatement()) {
            conn.setAutoCommit(false);
            sql.execute("CREATE SCHEMA meta_a");
            sql.execute("CREATE SCHEMA meta_b");
            sql.execute("SET LOCAL search_path TO meta_a");
            sql.execute("CREATE FUNCTION f(i int) RETURNS int LANGUAGE sql AS 'SELECT i'");
            sql.execute("CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'");
            for (String schema : List.of("meta_a", "meta_b")) {
                sql.execute("CREATE VIEW " + schema + ".\"Mixed View\" AS SELECT '" + schema + "'::text AS owner");
                sql.execute("CREATE TABLE " + schema + ".items (id int)");
                sql.execute("CREATE TRIGGER changed BEFORE INSERT ON " + schema + ".items "
                    + "FOR EACH ROW EXECUTE FUNCTION touch()");
            }

            RecordingConnectionManager manager = new RecordingConnectionManager();
            manager.metadataConnection = conn;
            Response view = dispatch(manager, 1, "get-object-ddl", "conn-id", 7,
                "schema", "meta_b", "type", "VIEW", "name", "Mixed View");
            assertTrue(view.ok, view.error);
            assertTrue(resultMap(view).get("ddl").toString().contains("'meta_b'"));
            Response function = dispatch(manager, 2, "get-function-params", "conn-id", 7,
                "schema", "meta_a", "name", "f");
            assertTrue(function.ok, function.error);
            List<Map<String, Object>> params = resultList(function, "params");
            assertEquals("RETURN", params.get(0).get("mode"));
            for (String schema : List.of("meta_a", "meta_b")) {
                Response triggers = dispatch(manager, 3, "get-triggers", "conn-id", 7,
                    "schema", schema, "table", "items");
                assertTrue(triggers.ok, triggers.error);
                List<Map<String, Object>> entries = resultList(triggers, "triggers");
                try (ResultSet rs = sql.executeQuery("SELECT oid FROM pg_trigger WHERE tgname = 'changed'"
                        + " AND tgrelid = '" + schema + ".items'::regclass")) {
                    assertTrue(rs.next());
                    assertEquals("OID:" + rs.getLong(1),
                        entries.get(0).get("identity"));
                }
            }
        }
    }

    @Test
    void connectReportsSqlServerCapabilitiesAndCatalog() throws Exception {
        RecordingConnectionManager sqlServer = new RecordingConnectionManager();
        sqlServer.returnedConnId = 7;
        sqlServer.sqlServerCatalog = "sales";
        Response ok = dispatch(sqlServer, 890, "connect",
            "url", "jdbc:sqlserver://db.local:1433;databaseName=sales",
            "driver-class", DRIVER_CLASS);
        assertTrue(ok.ok, ok.error);
        assertEquals(Boolean.TRUE, resultMap(ok).get("describe-source-columns"));
        assertEquals("sales", resultMap(ok).get("catalog"));
        assertFalse(sqlServer.disconnected);

        RecordingConnectionManager nonSqlServer = new RecordingConnectionManager();
        nonSqlServer.returnedConnId = 7;
        Response other = dispatch(nonSqlServer, 891, "connect",
            "url", "jdbc:postgresql://db.local:5432/app",
            "driver-class", DRIVER_CLASS);
        assertTrue(other.ok, other.error);
        assertNull(resultMap(other).get("describe-source-columns"));
        assertNull(resultMap(other).get("catalog"));

        RecordingConnectionManager failing = new RecordingConnectionManager();
        failing.returnedConnId = 7;
        failing.sqlServerCatalogFailure = new SQLException("catalog lookup failed");
        Response err = dispatch(failing, 892, "connect",
            "url", "jdbc:sqlserver://db.local:1433",
            "driver-class", DRIVER_CLASS);
        assertFalse(err.ok);
        assertTrue(failing.disconnected, "failed catalog probe during connect must disconnect");
    }

    @Test
    void foregroundRequestsReportSqlServerCatalogAndPoisonOnConnectionFailure() throws Exception {
        Connection okConn = proxyConnection(new RecordingStatementHandler());
        Statement failingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "setQueryTimeout", "close", "unwrap" -> null;
                case "isWrapperFor" -> false;
                case "execute" -> throw new SQLException("Session killed by server", "S0001", 50000);
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Connection failingConn = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> failingStmt;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = okConn;
        connMgr.sqlServerCatalog = "reporting";
        Response okReply = dispatch(connMgr, 893, "execute", "conn-id", 7, "sql", "USE reporting");
        assertTrue(okReply.ok, okReply.error);
        assertEquals("reporting", okReply.catalog);
        assertNull(okReply.connectionInvalidated);

        connMgr.connection = failingConn;
        Response errReply = dispatch(connMgr, 894, "execute", "conn-id", 7, "sql", "RAISERROR('x', 16, 1)");
        assertFalse(errReply.ok);
        assertEquals("reporting", errReply.catalog);
        assertNull(diagMap(errReply).get("connection-invalidated"));

        // A non-connection catalog failure keeps the reply and leaves the session alive.
        connMgr.sqlServerCatalogFailure = new SQLException("catalog unavailable", "S1000");
        connMgr.connection = okConn;
        Response okDespiteProbeFailure = dispatch(connMgr, 895, "execute", "conn-id", 7, "sql", "SELECT 1");
        assertTrue(okDespiteProbeFailure.ok, okDespiteProbeFailure.error);
        assertNull(okDespiteProbeFailure.catalog);
        assertNull(okDespiteProbeFailure.connectionInvalidated);
        assertFalse(connMgr.disconnected);

        connMgr.connection = failingConn;
        Response errDespiteProbeFailure = dispatch(connMgr, 896, "execute", "conn-id", 7, "sql", "SELECT 1");
        assertFalse(errDespiteProbeFailure.ok);
        assertTrue(errDespiteProbeFailure.error.contains("Session killed by server"), errDespiteProbeFailure.error);
        assertNull(diagMap(errDespiteProbeFailure).get("connection-invalidated"));
        assertFalse(connMgr.disconnected);

        // A 08S01 catalog failure retires the session while keeping original error diagnostics.
        connMgr.sqlServerCatalogFailure = new SQLException("The connection is closed.", "08S01");
        Response killedReply = dispatch(connMgr, 897, "execute", "conn-id", 7, "sql", "RAISERROR('boom', 20, 1)");
        assertFalse(killedReply.ok);
        assertTrue(killedReply.error.contains("Session killed by server"), killedReply.error);
        assertEquals("S0001", diagMap(killedReply).get("sql-state"));
        assertEquals(50000, diagMap(killedReply).get("vendor-code"));
        assertEquals(Boolean.TRUE, diagMap(killedReply).get("connection-invalidated"));
        assertNull(killedReply.catalog);
        assertTrue(connMgr.disconnected, "08S01 from sqlServerCatalog must poison the dead session");

        // A 08S01 catalog failure after a successful foreground query keeps the result and marks invalidation.
        RecordingConnectionManager okThenDead = new RecordingConnectionManager();
        okThenDead.connection = okConn;
        okThenDead.sqlServerCatalogFailure = new SQLException("The connection is closed.", "08S01");
        Response okBeforeDrop = dispatch(okThenDead, 898, "execute", "conn-id", 7, "sql", "EXEC dbo.return_17_and_close");
        assertTrue(okBeforeDrop.ok, okBeforeDrop.error);
        assertNull(okBeforeDrop.catalog);
        assertEquals(Boolean.TRUE, okBeforeDrop.connectionInvalidated);
        assertTrue(okThenDead.disconnected);
    }

    @Test
    void describeSourceColumnsDecodesColumnsAndPropagatesSqlServerErrors() throws Exception {
        List<String> boundProjections = new ArrayList<>();
        List<List<Object>> resultRows = new ArrayList<>();
        Connection metadataConn = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "prepareStatement" -> {
                    assertTrue(((String) args[0]).contains("sys.dm_exec_describe_first_result_set(?, NULL, 2)"));
                    yield (PreparedStatement) Proxy.newProxyInstance(
                        DispatcherTest.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
                        (_ps, psMethod, psArgs) -> switch (psMethod.getName()) {
                            case "setNString" -> {
                                assertEquals(1, psArgs[0]);
                                boundProjections.add((String) psArgs[1]);
                                yield null;
                            }
                            case "executeQuery" -> (ResultSet) Proxy.newProxyInstance(
                                DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSet.class},
                                new java.lang.reflect.InvocationHandler() {
                                    int index = -1;
                                    Object lastValue;
                                    @Override
                                    public Object invoke(Object _rs, java.lang.reflect.Method m, Object[] a) {
                                        return switch (m.getName()) {
                                            case "next" -> ++index < resultRows.size();
                                            case "getString" -> {
                                                lastValue = resultRows.get(index).get(((Integer) a[0]) - 1);
                                                yield (String) lastValue;
                                            }
                                            case "getInt" -> {
                                                lastValue = resultRows.get(index).get(((Integer) a[0]) - 1);
                                                yield lastValue == null ? 0 : (Integer) lastValue;
                                            }
                                            case "wasNull" -> lastValue == null;
                                            case "close", "unwrap" -> null;
                                            case "isWrapperFor" -> false;
                                            default -> throw new UnsupportedOperationException(m.getName());
                                        };
                                    }
                                });
                            case "close", "unwrap" -> null;
                            case "isWrapperFor" -> false;
                            default -> throw new UnsupportedOperationException(psMethod.getName());
                        });
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = metadataConn;

        resultRows.add(java.util.Arrays.asList("id", null, null));
        resultRows.add(java.util.Arrays.asList(null, null, null));
        resultRows.add(java.util.Arrays.asList("café", null, null));
        Response ok = dispatch(connMgr, 899, "describe-source-columns",
            "conn-id", 7, "projection", "USE [sales]; SELECT [id], 1, [cafe] FROM [dbo].[users]");
        assertTrue(ok.ok, ok.error);
        assertEquals(java.util.Arrays.asList("id", null, "café"), resultList(ok, "columns"));
        assertEquals(List.of("USE [sales]; SELECT [id], 1, [cafe] FROM [dbo].[users]"), boundProjections);
        assertEquals(List.of(CursorManager.Lane.METADATA), connMgr.usedLanes);

        resultRows.clear();
        resultRows.add(java.util.Arrays.asList(null, 207, "Invalid column name 'no_such_column'."));
        Response err = dispatch(connMgr, 900, "describe-source-columns",
            "conn-id", 7, "projection", "SELECT [no_such_column] FROM [dbo].[users]");
        assertFalse(err.ok, "SQL Server describe_first_result_set error row must fail the request");
        assertTrue(err.error.contains("Invalid column name 'no_such_column'."), err.error);
        assertEquals(207, diagMap(err).get("vendor-code"));
    }

    private static Connection connectionWithMetadata(DatabaseMetaData meta) {
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    /** A metadata connection whose getIndexInfo answers with no rows. */
    private static Connection connectionWithEmptyIndexInfo() {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getIndexInfo" -> resultSet(
                    List.of("TYPE", "INDEX_NAME", "TABLE_NAME", "NON_UNIQUE"), List.of());
                case "getDatabaseProductName" -> "Test";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    @Test
    void bulkListingRetriesOnFreshBulkSessionAfterConnectionFailure() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = metadataConnection(new AtomicInteger(),
            new SQLException("ORA-12592: TNS:bad packet", "66000", 12592), null);
        connMgr.bulkReplacement = connectionBlockingOnGetTables(
            new CountDownLatch(1), new CountDownLatch(0));
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response listing = dispatcher.dispatch(request(883, "get-indexes", "conn-id", 7));

            assertTrue(listing.ok, "a dead bulk session is dropped and the listing retried");
            assertEquals(List.of(), resultMap(listing).get("indexes"));
            assertEquals(1, connMgr.bulkInvalidations);
            assertNull(connMgr.bulkReplacement, "the retry opened the fresh bulk session");
            assertEquals(0, connMgr.metadataReconnects, "the metadata session is left alone");
            assertEquals(0, connMgr.metadataInvalidations);
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void idleDeadSessionIsReplacedBeforeTheRequestUsesIt() throws Exception {
        // A NAT that drops an idle connection leaves the socket silent: a
        // request on it waits out the network timeout, and Clutch retires the
        // whole logical connection first.  Replace the session up front.
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        AtomicInteger staleCalls = new AtomicInteger();
        connMgr.metadataConnection = metadataConnection(staleCalls, null, "STALE");
        connMgr.metadataReplacements = List.of(
            metadataConnection(new AtomicInteger(), null, "FRESH"));
        connMgr.idleDeadLanes.add(CursorManager.Lane.METADATA);

        Response schemas = dispatch(connMgr, 91, "get-schemas", "conn-id", 7);

        assertTrue(schemas.ok);
        assertEquals(List.of("FRESH"), resultMap(schemas).get("schemas"));
        assertEquals(0, staleCalls.get(), "the silent metadata session is not used");
        assertEquals(List.of(CursorManager.Lane.METADATA), connMgr.usedLanes);

        connMgr.bulkEligible = true;
        AtomicInteger staleBulkCalls = new AtomicInteger();
        connMgr.bulkConnection = metadataConnection(staleBulkCalls, null, "STALE");
        connMgr.bulkReplacement = connectionBlockingOnGetTables(
            new CountDownLatch(1), new CountDownLatch(0));
        connMgr.idleDeadLanes.add(CursorManager.Lane.BULK);
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response listing = dispatcher.dispatch(request(92, "get-indexes", "conn-id", 7));

            assertTrue(listing.ok, listing.error);
            assertEquals(0, staleBulkCalls.get(), "the silent bulk session is not used");
            assertEquals(1, connMgr.bulkInvalidations);
            assertNull(connMgr.bulkReplacement, "the listing ran on a fresh bulk session");
            assertEquals(CursorManager.Lane.BULK, connMgr.usedLanes.get(1));
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void refusedBulkLogonListsOnTheMetadataSession() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = true;
        connMgr.bulkRefused = true;
        connMgr.metadataConnection = connectionBlockingOnGetTables(
            new CountDownLatch(1), new CountDownLatch(0));
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response listing = dispatcher.dispatch(request(886, "get-indexes", "conn-id", 7));

            assertTrue(listing.ok, "a refused bulk logon must not fail the listing");
            assertEquals(List.of(), resultMap(listing).get("indexes"));
            assertEquals(1, connMgr.bulkRefusals);
            assertFalse(connMgr.bulkEligible);
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void bulkListingKeepsItsOwnErrorWhenTheConnectionIsRemovedMeanwhile() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = connectionFailingOnGetTables(
            () -> connMgr.removed = true,
            new SQLException("ORA-00942: table or view does not exist", "42000", 942));
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response listing = dispatcher.dispatch(request(885, "get-indexes", "conn-id", 7));

            assertFalse(listing.ok);
            assertTrue(listing.error.contains("ORA-00942"), listing.error);
        } finally {
            dispatcher.shutdown();
        }
    }

    /** A connection whose metadata getTables runs BEFORE and then throws FAILURE. */
    private static Connection connectionFailingOnGetTables(Runnable before, SQLException failure) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getTables" -> {
                    before.run();
                    throw failure;
                }
                case "getDatabaseProductName" -> "Test";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    /** A connection whose metadata getTables blocks until released, then returns no rows. */
    private static Connection connectionBlockingOnGetTables(
            CountDownLatch started, CountDownLatch release) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getTables" -> {
                    started.countDown();
                    assertTrue(release.await(2, TimeUnit.SECONDS));
                    yield resultSet(
                        List.of("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS"),
                        List.of());
                }
                case "getDatabaseProductName" -> "Test";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    @Test
    void metadataRequestsSerializePerLogicalConnection() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        connMgr.metadataConnection = metadataConnectionBlockingFirstCall(
            firstStarted, releaseFirst, secondStarted);
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Response> first = executor.submit(
                () -> dispatcher.dispatch(request(790, "get-schemas", "conn-id", 7)));
            assertTrue(firstStarted.await(1, TimeUnit.SECONDS));
            Future<Response> second = executor.submit(
                () -> dispatcher.dispatch(request(791, "get-schemas", "conn-id", 7)));

            assertFalse(secondStarted.await(200, TimeUnit.MILLISECONDS),
                "second metadata request must wait for the per-connection metadata lock");
            releaseFirst.countDown();
            assertTrue(first.get(1, TimeUnit.SECONDS).ok);
            assertTrue(second.get(1, TimeUnit.SECONDS).ok);
            assertTrue(secondStarted.await(1, TimeUnit.SECONDS));
        } finally {
            releaseFirst.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void disconnectWaitsForMetadataRequestOnSameConnection() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch metadataStarted = new CountDownLatch(1);
        CountDownLatch releaseMetadata = new CountDownLatch(1);
        connMgr.metadataConnection = blockingMetadataConnectionWithSchemas(
            List.of("APP"), metadataStarted, releaseMetadata);
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Response> metadata = executor.submit(
                () -> dispatcher.dispatch(request(792, "get-schemas", "conn-id", 7)));
            assertTrue(metadataStarted.await(1, TimeUnit.SECONDS));
            Future<Response> disconnect = executor.submit(
                () -> dispatcher.dispatch(request(793, "disconnect", "conn-id", 7)));

            Thread.sleep(100);
            assertFalse(connMgr.disconnected,
                "disconnect must wait until metadata leaves the metadata connection");
            releaseMetadata.countDown();
            assertTrue(metadata.get(1, TimeUnit.SECONDS).ok);
            assertTrue(disconnect.get(1, TimeUnit.SECONDS).ok);
            assertTrue(connMgr.disconnected);
        } finally {
            releaseMetadata.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void metadataCursorFetchUsesMetadataLock() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch metadataStarted = new CountDownLatch(1);
        CountDownLatch releaseMetadata = new CountDownLatch(1);
        connMgr.metadataConnection = blockingMetadataConnectionWithSchemas(
            List.of("APP"), metadataStarted, releaseMetadata);
        CountDownLatch cursorAdvanced = new CountDownLatch(1);
        Statement stmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSetMetaData resultMeta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> "name";
                case "getColumnTypeName" -> "VARCHAR";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> resultMeta;
                case "next" -> {
                    cursorAdvanced.countDown();
                    yield false;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.registerMetadata(7, stmt, rs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Response> metadata = executor.submit(
                () -> dispatcher.dispatch(request(794, "get-schemas", "conn-id", 7)));
            assertTrue(metadataStarted.await(1, TimeUnit.SECONDS));
            Future<Response> fetch = executor.submit(() -> dispatcher.dispatch(
                request(795, "fetch", "cursor-id", cursorId, "fetch-size", 10)));

            assertFalse(cursorAdvanced.await(200, TimeUnit.MILLISECONDS),
                "metadata cursor fetch must wait for the active metadata request");
            releaseMetadata.countDown();
            assertTrue(metadata.get(1, TimeUnit.SECONDS).ok);
            assertTrue(fetch.get(1, TimeUnit.SECONDS).ok);
            assertTrue(cursorAdvanced.await(1, TimeUnit.SECONDS));
        } finally {
            releaseMetadata.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void metadataCursorFetchDoesNotOccupyForegroundCancelSlot() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch executeStarted = new CountDownLatch(1);
        CountDownLatch foregroundCancelled = new CountDownLatch(1);
        CountDownLatch metadataFetchStarted = new CountDownLatch(1);
        CountDownLatch releaseMetadataFetch = new CountDownLatch(1);
        AtomicInteger foregroundCancelCalls = new AtomicInteger();
        AtomicInteger metadataCancelCalls = new AtomicInteger();
        Statement foregroundStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute" -> {
                    executeStarted.countDown();
                    foregroundCancelled.await();
                    throw new SQLException("Query cancelled");
                }
                case "cancel" -> {
                    foregroundCancelCalls.incrementAndGet();
                    foregroundCancelled.countDown();
                    yield null;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> foregroundStmt;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Statement metadataStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "cancel" -> {
                    metadataCancelCalls.incrementAndGet();
                    yield null;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSetMetaData meta = oneColumnMetadata("name", "VARCHAR");
        ResultSet metadataRs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    metadataFetchStarted.countDown();
                    releaseMetadataFetch.await();
                    yield false;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.registerMetadata(7, metadataStmt, metadataRs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Response> execute = executor.submit(() -> dispatcher.dispatch(request(
                805, "execute", "conn-id", 7, "sql", "SELECT * FROM t")));
            assertTrue(executeStarted.await(1, TimeUnit.SECONDS));
            Future<Response> metadataFetch = executor.submit(() -> dispatcher.dispatch(request(
                806, "fetch", "cursor-id", cursorId, "fetch-size", 10)));
            assertTrue(metadataFetchStarted.await(1, TimeUnit.SECONDS),
                "metadata fetch must run while foreground execute is blocked");

            Response cancel = dispatcher.dispatch(request(807, "cancel", "conn-id", 7));

            assertTrue(cancel.ok);
            assertEquals(805, ((Number) resultMap(cancel).get("request-id")).intValue());
            assertEquals(1, foregroundCancelCalls.get());
            assertEquals(0, metadataCancelCalls.get());
            releaseMetadataFetch.countDown();
            assertTrue(metadataFetch.get(1, TimeUnit.SECONDS).ok);
            Response interrupted = execute.get(1, TimeUnit.SECONDS);
            assertFalse(interrupted.ok);
            assertFalse(diagMap(interrupted).containsKey("connection-invalidated"));
            assertFalse(connMgr.disconnected);
        } finally {
            foregroundCancelled.countDown();
            releaseMetadataFetch.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void metadataCursorFatalFetchInvalidatesOnlyMetadataSession() throws Exception {
        List<SQLException> failures = List.of(
            new SQLException("metadata transport closed", "08000"),
            new SQLException("ORA-12592: TNS:bad packet", "66000", 12592));
        for (int i = 0; i < failures.size(); i++) {
            int caseIndex = i;
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            RecordingStatementHandler foreground = new RecordingStatementHandler();
            foreground.updateCount = i + 1;
            connMgr.connection = proxyConnection(foreground);
            connMgr.metadataReplacements = List.of(
                metadataConnectionWithSchemas(List.of("RECOVERED" + i)));
            CountDownLatch cursorCloseStarted = new CountDownLatch(1);
            CountDownLatch releaseCursorClose = new CountDownLatch(1);
            Statement stmt = (Statement) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "close" -> null;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            ResultSetMetaData meta = oneColumnMetadata("name", "VARCHAR");
            SQLException failure = failures.get(i);
            ResultSet rs = (ResultSet) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSet.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "next" -> throw failure;
                    case "close" -> {
                        cursorCloseStarted.countDown();
                        while (releaseCursorClose.getCount() > 0) {
                            try {
                                releaseCursorClose.await();
                            } catch (InterruptedException ignored) {
                                // Simulate a broken metadata cursor close.
                            }
                        }
                        yield null;
                    }
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            CursorManager cursorMgr = new CursorManager();
            int cursorId = cursorMgr.registerMetadata(7, stmt, rs);
            Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Response> responseFuture = executor.submit(() -> dispatcher.dispatch(
                    request(796 + caseIndex, "fetch", "cursor-id", cursorId, "fetch-size", 10)));
                Response response = responseFuture.get(1, TimeUnit.SECONDS);

                assertFalse(response.ok);
                assertFalse(cursorCloseStarted.await(100, TimeUnit.MILLISECONDS),
                    "fatal metadata cursor resources must be abandoned, not closed inline");
                assertFalse(diagMap(response).containsKey("connection-invalidated"));
                assertFalse(connMgr.disconnected,
                    "metadata cursor failure must preserve the primary session");
                assertEquals(1, connMgr.metadataInvalidations);
                assertThrows(SQLException.class, () -> cursorMgr.connectionId(cursorId));

                Response foregroundResponse = dispatcher.dispatch(request(
                    798 + i, "execute", "conn-id", 7, "sql", "UPDATE t SET x = 1"));
                assertTrue(foregroundResponse.ok);
                Response metadataResponse = dispatcher.dispatch(request(
                    800 + i, "get-schemas", "conn-id", 7));
                assertTrue(metadataResponse.ok);
                assertEquals(List.of("RECOVERED" + i),
                    resultMap(metadataResponse).get("schemas"));
            } finally {
                releaseCursorClose.countDown();
                executor.shutdownNow();
                dispatcher.shutdown();
            }
        }
    }

    @Test
    void wrappedFatalCursorFetchPreservesConnectionIdAndLane() throws Exception {
        for (boolean metadata : List.of(false, true)) {
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            Statement stmt = (Statement) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "close" -> null;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            ResultSetMetaData meta = oneColumnMetadata("id", "INTEGER");
            ResultSet rs = (ResultSet) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSet.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "next" -> throw new RuntimeException(
                        "wrapped fetch failure",
                        new SQLException("generic JDBC transport failure", "08000"));
                    case "close" -> throw new AssertionError(
                        "fatal cursor resources must be abandoned, not closed inline");
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            CursorManager cursorMgr = new CursorManager();
            int cursorId = metadata
                ? cursorMgr.registerMetadata(7, stmt, rs)
                : cursorMgr.register(7, stmt, rs);
            Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
            try {
                Response response = dispatcher.dispatch(request(
                    metadata ? 812 : 811,
                    "fetch", "cursor-id", cursorId, "fetch-size", 10));

                assertFalse(response.ok);
                Map<String, Object> diag = diagMap(response);
                assertEquals(7, ((Number) diag.get("conn-id")).intValue(),
                    "fatal fetch diagnostics must retain the cursor's connection id");
                assertTrue(((List<?>) diag.get("cause-chain")).stream()
                    .filter(Map.class::isInstance)
                    .map(Map.class::cast)
                    .anyMatch(entry -> "08000".equals(entry.get("sql-state"))),
                    "the nested generic JDBC SQLState must remain diagnostic evidence");
                assertEquals(!metadata,
                    Boolean.TRUE.equals(diag.get("connection-invalidated")));
                assertEquals(metadata ? 1 : 0, connMgr.metadataInvalidations);
                assertEquals(!metadata, connMgr.disconnected);
                assertThrows(SQLException.class, () -> cursorMgr.connectionId(cursorId));
            } finally {
                dispatcher.shutdown();
            }
        }
    }

    @Test
    void setCurrentSchemaUpdatesPrimaryAndMetadataConnections() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        List<String> primarySql = new ArrayList<>();
        List<String> metadataSql = new ArrayList<>();
        connMgr.connection = oracleSchemaConnection(primarySql);
        connMgr.metadataConnection = oracleSchemaConnection(metadataSql);
        Response response = dispatch(connMgr, 12, "set-current-schema",
            "conn-id", 7,
            "schema", "CJH_TEST");

        assertTrue(response.ok);
        assertEquals(List.of("ALTER SESSION SET CURRENT_SCHEMA = \"CJH_TEST\""), primarySql);
        assertEquals(List.of("ALTER SESSION SET CURRENT_SCHEMA = \"CJH_TEST\""), metadataSql);
        assertEquals("CJH_TEST", resultMap(response).get("schema"));
        assertEquals("CJH_TEST", connMgr.currentSchema);
    }

    @Test
    void setCurrentSchemaDropsTheBulkSession() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = oracleSchemaConnection(new ArrayList<>());
        connMgr.metadataConnection = oracleSchemaConnection(new ArrayList<>());
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = failingOracleSchemaConnection("BULK_NOT_SWITCHED");
        Response response = dispatch(connMgr, 14, "set-current-schema",
            "conn-id", 7,
            "schema", "CJH_TEST");

        assertTrue(response.ok, "the bulk session is dropped, not switched");
        assertEquals("CJH_TEST", connMgr.currentSchema);
        assertEquals(1, connMgr.bulkInvalidations);
        assertNull(connMgr.bulkConnection, "the next listing reopens it with the remembered schema");
    }

    @Test
    void setCurrentSchemaClosesCursorsOfTheDroppedBulkSession() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = oracleSchemaConnection(new ArrayList<>());
        connMgr.metadataConnection = oracleSchemaConnection(new ArrayList<>());
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = oracleSchemaConnection(new ArrayList<>());
        CursorManager cursorMgr = new CursorManager();
        AtomicInteger closes = new AtomicInteger();
        int listing = cursorMgr.registerBulk(7, closeCountingStatement(closes), cursorResult(null));
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        try {
            Response response = dispatcher.dispatch(request(15, "set-current-schema",
                "conn-id", 7,
                "schema", "CJH_TEST"));

            assertTrue(response.ok);
            assertThrows(SQLException.class, () -> cursorMgr.lane(listing),
                "a listing of the old schema ends with its session");
            assertEquals(1, closes.get(), "a healthy session's cursors are closed");
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void failedBulkFetchForgetsTheOtherCursorsOfThatSession() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.bulkEligible = true;
        connMgr.bulkConnection = oracleSchemaConnection(new ArrayList<>());
        CursorManager cursorMgr = new CursorManager();
        AtomicInteger closes = new AtomicInteger();
        int failing = cursorMgr.registerBulk(7, closeCountingStatement(closes),
            cursorResult(new SQLRecoverableException("socket closed")));
        int sibling = cursorMgr.registerBulk(7, closeCountingStatement(closes), cursorResult(null));
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        try {
            Response fetch = dispatcher.dispatch(request(16, "fetch", "cursor-id", failing));

            assertFalse(fetch.ok);
            assertEquals(1, connMgr.bulkInvalidations);
            assertThrows(SQLException.class, () -> cursorMgr.lane(sibling),
                "cursors of the failed session go with it");
            assertEquals(0, closes.get(), "cursors of a failed session are forgotten, not closed");
        } finally {
            dispatcher.shutdown();
        }
    }

    /** A one-column cursor whose next row fails with {@code failure}, or which is empty. */
    private static ResultSet cursorResult(SQLException failure) {
        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel", "getColumnName" -> "NAME";
                case "getColumnTypeName" -> "VARCHAR";
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    if (failure != null) {
                        throw failure;
                    }
                    yield false;
                }
                case "close", "setFetchSize" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Statement closeCountingStatement(AtomicInteger closes) {
        return (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "close" -> {
                    closes.incrementAndGet();
                    yield null;
                }
                case "cancel", "setQueryTimeout" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    @Test
    void setCurrentSchemaFailureCarriesGeneratedSql() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        String token = "MISSING_SCHEMA_13";
        connMgr.connection = failingOracleSchemaConnection(token);
        Response response = dispatch(connMgr, 13, "set-current-schema",
            "conn-id", 7,
            "schema", token);

        assertFalse(response.ok);
        Object diagObject = response.getClass().getField("diag").get(response);
        assertTrue(diagObject instanceof Map<?, ?>);
        Map<?, ?> diag = (Map<?, ?>) diagObject;
        assertEquals("metadata", diag.get("category"));
        assertEquals("set-current-schema", diag.get("op"));
        assertEquals(13, ((Number) diag.get("request-id")).intValue());
        @SuppressWarnings("unchecked")
        Map<String, Object> context = (Map<String, Object>) diag.get("context");
        assertEquals(token, context.get("schema"));
        assertTrue(context.get("generated-sql") instanceof String);
        assertTrue(((String) context.get("generated-sql")).contains("ALTER SESSION SET CURRENT_SCHEMA"));
        assertTrue(((String) context.get("generated-sql")).contains(token));
        assertTrue(Objects.toString(diag.get("raw-message"), "").contains(token));
    }

    @ParameterizedTest
    @MethodSource("invalidExecuteFetchSizeCases")
    void executeOperationsRejectInvalidFetchSizeBeforeJdbcAccess(String op, Object fetchSize)
            throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        Request req = request(86, op,
            "conn-id", 7,
            "sql", "SELECT 1",
            "fetch-size", fetchSize);
        if ("execute-params".equals(op)) {
            req.params.put("values", List.of());
        }

        try {
            Response response = dispatcher.dispatch(req);

            assertFalse(response.ok);
            assertTrue(response.error.contains("fetch-size"), response.error);
            assertEquals(8, ((Map<?, ?>) diagMap(response).get("context")).get("sql-length"),
                "valid SQL must retain its length in diagnostic context");
            assertEquals(0, connMgr.primaryConnectionCalls,
                "invalid fetch-size must be rejected before JDBC access");
        } finally {
            dispatcher.shutdown();
        }
    }

    @ParameterizedTest
    @MethodSource("invalidFetchSizes")
    void fetchRejectsInvalidFetchSizeBeforeAdvancingCursor(Object fetchSize) throws Exception {
        CursorManager cursorMgr = new CursorManager() {
            @Override
            public int connectionId(int cursorId) {
                assertEquals(91, cursorId);
                return 7;
            }

            @Override
            public Statement statement(int cursorId) {
                throw new AssertionError("invalid fetch-size must not read the statement");
            }
        };
        Dispatcher dispatcher = new Dispatcher(new RecordingConnectionManager(), cursorMgr);
        try {
            Response response = dispatcher.dispatch(request(87, "fetch",
                "cursor-id", 91,
                "fetch-size", fetchSize));

            assertFalse(response.ok);
            assertTrue(response.error.contains("fetch-size"), response.error);
        } finally {
            dispatcher.shutdown();
        }
    }

    @ParameterizedTest
    @MethodSource("foregroundExecuteOps")
    void executeOperationsRejectNegativeQueryTimeoutBeforeJdbcAccess(String op)
            throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        Request req = request(88, op,
            "conn-id", 7,
            "sql", "SELECT 1",
            "query-timeout-seconds", -1);
        if ("execute-params".equals(op)) {
            req.params.put("values", List.of());
        }

        try {
            Response response = dispatcher.dispatch(req);

            assertFalse(response.ok);
            assertTrue(response.error.contains("query-timeout-seconds"), response.error);
            assertEquals(0, connMgr.primaryConnectionCalls,
                "a negative query timeout must be rejected before JDBC access");
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void fetchRejectsNegativeQueryTimeoutBeforeAdvancingCursor() throws Exception {
        CursorManager cursorMgr = new CursorManager() {
            @Override
            public int connectionId(int cursorId) {
                assertEquals(91, cursorId);
                return 7;
            }

            @Override
            public Statement statement(int cursorId) {
                throw new AssertionError("a negative query timeout must not read the statement");
            }
        };
        Dispatcher dispatcher = new Dispatcher(new RecordingConnectionManager(), cursorMgr);
        try {
            Response response = dispatcher.dispatch(request(89, "fetch",
                "cursor-id", 91,
                "query-timeout-seconds", -1));

            assertFalse(response.ok);
            assertTrue(response.error.contains("query-timeout-seconds"), response.error);
        } finally {
            dispatcher.shutdown();
        }
    }

    @ParameterizedTest
    @MethodSource("executeDmlCases")
    void executeAppliesQueryTimeoutBeforeRunningStatement(String sql,
                                                          int queryTimeoutSeconds,
                                                          int updateCount,
                                                          String expectedSql) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        RecordingStatementHandler stmt = new RecordingStatementHandler();
        stmt.updateCount = updateCount;
        connMgr.connection = proxyConnection(stmt);
        Response response = dispatch(connMgr, 2, "execute",
            "conn-id", 7,
            "sql", sql,
            "query-timeout-seconds", queryTimeoutSeconds);

        assertTrue(response.ok);
        assertEquals(queryTimeoutSeconds, stmt.queryTimeoutSeconds);
        assertEquals(expectedSql, stmt.executedSql);
        assertTrue(stmt.closed);
        assertEquals("dml", resultMap(response).get("type"));
        assertEquals(updateCount, ((Number) resultMap(response).get("affected-rows")).intValue());
    }

    @Test
    void executeReturnsTheStatementsWarningsAsMessages() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        RecordingStatementHandler stmt = new RecordingStatementHandler();
        stmt.warnings = new SQLWarning("10 records moved");
        stmt.warnings.setNextWarning(new SQLWarning("done"));
        connMgr.connection = proxyConnection(stmt);

        Response response = dispatch(connMgr, 2, "execute",
            "conn-id", 7, "sql", "EXEC move_records");
        assertTrue(response.ok);
        assertEquals(List.of("10 records moved", "done"),
            resultMap(response).get("messages"));

        stmt.warnings = null;
        response = dispatch(connMgr, 3, "execute",
            "conn-id", 7, "sql", "UPDATE t SET n = 1");
        assertTrue(response.ok);
        assertFalse(resultMap(response).containsKey("messages"));

        // A long chain is cut, with one message counting the rest.
        stmt.warnings = new SQLWarning("warning 1");
        SQLWarning last = stmt.warnings;
        for (int i = 2; i <= Dispatcher.MAX_WARNING_MESSAGES + 5; i++) {
            SQLWarning next = new SQLWarning("warning " + i);
            last.setNextWarning(next);
            last = next;
        }
        response = dispatch(connMgr, 5, "execute",
            "conn-id", 7, "sql", "EXEC print_loop");
        @SuppressWarnings("unchecked")
        List<String> cut = (List<String>) resultMap(response).get("messages");
        assertEquals(Dispatcher.MAX_WARNING_MESSAGES + 1, cut.size());
        assertEquals("warning " + Dispatcher.MAX_WARNING_MESSAGES,
            cut.get(Dispatcher.MAX_WARNING_MESSAGES - 1));
        assertEquals("5 more warnings not shown", cut.get(Dispatcher.MAX_WARNING_MESSAGES));

        // The statement already ran, so an unreadable warning chain is no error.
        stmt.warnings = null;
        stmt.warningsFailure = new SQLException("statement closed");
        response = dispatch(connMgr, 4, "execute",
            "conn-id", 7, "sql", "UPDATE t SET n = 2");
        assertTrue(response.ok);
        assertEquals(3, ((Number) resultMap(response).get("affected-rows")).intValue());
        assertEquals(List.of("Warnings could not be read: statement closed"),
            resultMap(response).get("messages"));
    }

    @Test
    void executeClosesStatementWhenTimeoutConfigurationFails() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        RecordingStatementHandler stmt = new RecordingStatementHandler();
        stmt.queryTimeoutFailure = new SQLException("timeout configuration failed");
        connMgr.connection = proxyConnection(stmt);

        Response response = dispatch(connMgr, 85, "execute",
            "conn-id", 7, "sql", "SELECT 1");

        assertFalse(response.ok);
        assertEquals("timeout configuration failed", response.error);
        assertTrue(stmt.closed);
    }

    @Test
    void executeClosesStatementWhenResultSetFails() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] closed = {false};
        Statement failingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute"         -> true;  // pretend it's a SELECT
                case "getWarnings" -> null;
                case "getResultSet"    -> throw new java.sql.SQLException("simulated rs failure");
                case "close"           -> { closed[0] = true; yield null; }
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid"         -> true;
                case "createStatement" -> failingStmt;
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Response response = dispatch(connMgr, 99, "execute", "conn-id", 7, "sql", "SELECT 1");
        assertFalse(response.ok);
        assertEquals("simulated rs failure", response.error);
        assertFalse(diagMap(response).containsKey("connection-invalidated"));
        assertFalse(connMgr.disconnected, "ordinary SQL errors must keep the connection live");
        assertTrue(closed[0], "statement must be closed when getResultSet() fails");
    }

    @Test
    void executeConnectionFailurePoisonsWithoutPreflightLivenessRoundTrip() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] isValidCalled = {false};
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid" -> {
                    isValidCalled[0] = true;
                    yield true;
                }
                case "createStatement" -> throw new java.sql.SQLRecoverableException(
                    "No more data to read from socket", "08000", 17410);
                case "unwrap"       -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Response response = dispatch(connMgr, 19, "execute",
            "conn-id", 7,
            "sql", "SELECT 1 FROM dual");

        assertFalse(response.ok);
        assertNotNull(response.error);
        assertTrue(response.error.contains("No more data to read from socket"), response.error);
        assertEquals(Boolean.TRUE, diagMap(response).get("connection-invalidated"));
        assertFalse(isValidCalled[0], "execute must not add an isValid network round-trip");
        assertTrue(connMgr.disconnected, "SQLState 08 must poison the logical connection");

        RecordingConnectionManager stateConnMgr = new RecordingConnectionManager();
        stateConnMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> throw new SQLException(
                    "transport disconnected", "08000");
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Response stateResponse = dispatch(stateConnMgr, 191, "execute",
            "conn-id", 7, "sql", "SELECT 1 FROM dual");
        assertEquals(Boolean.TRUE, diagMap(stateResponse).get("connection-invalidated"));
        assertTrue(stateConnMgr.disconnected, "plain SQLState 08 must poison the connection");

        SQLException wrapper = new SQLException("statement failed", "42000");
        wrapper.setNextException(new SQLException(
            "ORA-12592: TNS:bad packet", "66000", 12592));
        RecordingConnectionManager oracleConnMgr = new RecordingConnectionManager();
        oracleConnMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> throw wrapper;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Response oracleResponse = dispatch(
            oracleConnMgr, 190, "execute", "conn-id", 7, "sql", "SELECT 1 FROM dual");
        assertEquals(Boolean.TRUE, diagMap(oracleResponse).get("connection-invalidated"));
        assertTrue(oracleConnMgr.disconnected, "ORA-12592 must poison the logical connection");
    }

    @ParameterizedTest
    @MethodSource("foregroundPreflightFailures")
    void idleInvalidPrimaryStopsBeforeStatementCreation(String op, Throwable validationFailure)
            throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.primaryValidationResult = false;
        connMgr.primaryValidationFailure = validationFailure;
        boolean[] statementCreated = {false};
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement", "prepareStatement" -> {
                    statementCreated[0] = true;
                    throw new SQLException("statement must not be created during failed preflight");
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Request request = request(824, op,
            "conn-id", 7,
            "sql", "UPDATE demo SET x = 1");
        if ("execute-params".equals(op)) {
            request.params.put("values", List.of());
        }
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response response = dispatcher.dispatch(request);

            assertFalse(response.ok);
            assertEquals(1, connMgr.primaryValidationCalls);
            assertEquals(3, connMgr.primaryValidationTimeoutSeconds);
            assertFalse(statementCreated[0]);
            assertTrue(connMgr.disconnected);
            assertEquals(Boolean.TRUE,
                diagMap(response).get("connection-invalidated"));
            assertEquals(Boolean.TRUE,
                diagMap(response).get("execution-not-started"));
            assertEquals("query", diagMap(response).get("category"));
        } finally {
            dispatcher.shutdown();
        }
    }

    @ParameterizedTest
    @MethodSource("foregroundExecuteOps")
    void postPreflightStatementFailureIsNeverMarkedNotStarted(String op) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.primaryValidationResult = true;
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement", "prepareStatement" ->
                    throw new java.sql.SQLRecoverableException(
                        "transport lost after preflight", "08000");
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Request request = request(827, op,
            "conn-id", 7,
            "sql", "UPDATE demo SET x = 1");
        if ("execute-params".equals(op)) {
            request.params.put("values", List.of());
        }
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response response = dispatcher.dispatch(request);

            assertFalse(response.ok);
            assertEquals(1, connMgr.primaryValidationCalls);
            assertTrue(connMgr.disconnected);
            Map<String, Object> diag = diagMap(response);
            assertEquals(Boolean.TRUE, diag.get("connection-invalidated"));
            assertFalse(diag.containsKey("execution-not-started"),
                "phase must be cleared before any Statement creation");
            assertEquals("query", diag.get("category"));
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void executeParamsValidatesValuesBeforeIdlePreflightOrPrepare() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> {
                throw new AssertionError("invalid values must not access JDBC: " + method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response response = dispatcher.dispatch(request(828, "execute-params",
                "conn-id", 7,
                "sql", "UPDATE demo SET x = ?",
                "values", "not-an-array"));

            assertFalse(response.ok);
            assertEquals(0, connMgr.primaryValidationCalls);
            assertEquals(0, connMgr.primaryConnectionCalls);
            assertEquals("protocol", diagMap(response).get("category"));
            assertFalse(diagMap(response).containsKey("execution-not-started"));
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void executeParamsUsesBinaryDataInterfaceForReservedEnvelopes() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        byte[] blobBytes = "{\"message\":\"中文\"}".getBytes(StandardCharsets.UTF_8);
        byte[] rawBytes = new byte[]{0, (byte) 0xff, 0x41, 0x0a};
        byte[] emptyBytes = new byte[0];
        byte[] oneByteBlob = new byte[]{0x5a};
        byte[] maxInlineBlob = new byte[65_536];
        List<String> setters = new ArrayList<>();
        List<byte[]> boundBytes = new ArrayList<>();
        List<Object> objectValues = new ArrayList<>();
        List<String> emptyBlobLifecycle =
            Collections.synchronizedList(new ArrayList<>());
        Blob emptyBlob = (Blob) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Blob.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "length" -> 0L;
                case "free" -> {
                    emptyBlobLifecycle.add("freeBlob");
                    yield null;
                }
                default -> throw new UnsupportedOperationException(method.getName());
            });
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setBinaryStream" -> {
                    setters.add("setBinaryStream:" + args[0]);
                    byte[] bytes = ((InputStream) args[1]).readAllBytes();
                    assertTrue(bytes.length > 0,
                        "zero-byte BLOB must bind as an empty Blob, not a binary stream");
                    assertEquals(bytes.length, ((Number) args[2]).intValue());
                    boundBytes.add(bytes);
                    yield null;
                }
                case "setBlob" -> {
                    setters.add("setBlob:" + args[0]);
                    emptyBlobLifecycle.add("setBlob");
                    assertSame(emptyBlob, args[1]);
                    assertEquals(0L, ((Blob) args[1]).length());
                    yield null;
                }
                case "setBytes" -> {
                    setters.add("setBytes:" + args[0]);
                    boundBytes.add((byte[]) args[1]);
                    yield null;
                }
                case "setNull" -> {
                    setters.add("setNull:" + args[0] + ":" + args[1]);
                    yield null;
                }
                case "setObject" -> {
                    setters.add("setObject:" + args[0]);
                    objectValues.add(args[1]);
                    yield null;
                }
                case "setQueryTimeout" -> null;
                case "execute" -> {
                    emptyBlobLifecycle.add("execute");
                    yield false;
                }
                case "getWarnings" -> null;
                case "getUpdateCount" -> 1;
                case "close" -> {
                    emptyBlobLifecycle.add("closeStatement");
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "prepareStatement" -> statement;
                case "createBlob" -> {
                    emptyBlobLifecycle.add("createBlob");
                    yield emptyBlob;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response response = dispatcher.dispatch(request(
                829, "execute-params",
                "conn-id", 7,
                "sql", """
                    UPDATE documents
                    SET payload = ?, raw_payload = ?, optional_blob = ?,
                        optional_raw = ?, empty_blob = ?, empty_raw = ?,
                        one_byte_blob = ?, max_inline_blob = ?, metadata = ?""",
                "values", List.of(
                    Map.of("__clutch_jdbc_param", "binary",
                           "jdbc-type", "BLOB",
                           "base64", Base64.getEncoder().encodeToString(blobBytes)),
                    Map.of("__clutch_jdbc_param", "binary",
                           "jdbc-type", "RAW",
                           "base64", Base64.getEncoder().encodeToString(rawBytes)),
                    binaryEnvelope("BLOB", null),
                    binaryEnvelope("RAW", null),
                    binaryEnvelope("BLOB",
                        Base64.getEncoder().encodeToString(emptyBytes)),
                    binaryEnvelope("RAW",
                        Base64.getEncoder().encodeToString(emptyBytes)),
                    binaryEnvelope("BLOB",
                        Base64.getEncoder().encodeToString(oneByteBlob)),
                    binaryEnvelope("BLOB",
                        Base64.getEncoder().encodeToString(maxInlineBlob)),
                    Map.of("status", "ready"))));

            assertTrue(response.ok, response.error);
            assertEquals(
                List.of("setBinaryStream:1", "setBytes:2",
                        "setNull:3:" + Types.BLOB,
                        "setNull:4:" + Types.VARBINARY,
                        "setBlob:5", "setBytes:6",
                        "setBinaryStream:7", "setBinaryStream:8", "setObject:9"),
                setters);
            assertArrayEquals(blobBytes, boundBytes.get(0));
            assertArrayEquals(rawBytes, boundBytes.get(1));
            assertArrayEquals(emptyBytes, boundBytes.get(2));
            assertArrayEquals(oneByteBlob, boundBytes.get(3));
            assertArrayEquals(maxInlineBlob, boundBytes.get(4));
            assertEquals(List.of("{\"status\":\"ready\"}"), objectValues);
            assertEquals(
                List.of("createBlob", "setBlob", "execute", "closeStatement", "freeBlob"),
                emptyBlobLifecycle);
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void executeParamsFreesEmptyBlobWhenExecutionFails() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        AtomicInteger freeCalls = new AtomicInteger();
        AtomicInteger closeCalls = new AtomicInteger();
        Blob emptyBlob = (Blob) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Blob.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "free" -> {
                    freeCalls.incrementAndGet();
                    yield null;
                }
                default -> throw new UnsupportedOperationException(method.getName());
            });
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "setBlob", "setQueryTimeout" -> null;
                case "execute" -> throw new SQLException("empty BLOB write failed");
                case "close" -> {
                    closeCalls.incrementAndGet();
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "prepareStatement" -> statement;
                case "createBlob" -> emptyBlob;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response response = dispatcher.dispatch(request(
                831, "execute-params",
                "conn-id", 7,
                "sql", "UPDATE documents SET payload = ?",
                "values", List.of(binaryEnvelope("BLOB", ""))));

            assertFalse(response.ok);
            assertTrue(response.error.contains("empty BLOB write failed"), response.error);
            assertEquals(1, closeCalls.get());
            assertEquals(1, freeCalls.get());
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void executeParamsDefersEmptyBlobFreeUntilTimedOutWorkerExits() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch executeStarted = new CountDownLatch(1);
        CountDownLatch releaseDriver = new CountDownLatch(1);
        CountDownLatch blobFreed = new CountDownLatch(1);
        AtomicBoolean executeRunning = new AtomicBoolean(false);
        AtomicBoolean freedWhileExecuting = new AtomicBoolean(false);
        Blob emptyBlob = (Blob) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Blob.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "free" -> {
                    freedWhileExecuting.set(executeRunning.get());
                    blobFreed.countDown();
                    yield null;
                }
                default -> throw new UnsupportedOperationException(method.getName());
            });
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "setBlob", "setQueryTimeout", "cancel", "close" -> null;
                case "execute" -> {
                    executeRunning.set(true);
                    executeStarted.countDown();
                    while (releaseDriver.getCount() > 0) {
                        try {
                            releaseDriver.await();
                        } catch (InterruptedException ignored) {
                            // Simulate a JDBC driver that ignores interruption.
                        }
                    }
                    executeRunning.set(false);
                    yield false;
                }
                case "getWarnings" -> null;
                case "getUpdateCount" -> 1;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "prepareStatement" -> statement;
                case "createBlob" -> emptyBlob;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Response> future = executor.submit(() -> dispatcher.dispatch(request(
                832, "execute-params",
                "conn-id", 7,
                "sql", "UPDATE documents SET payload = ?",
                "values", List.of(binaryEnvelope("BLOB", "")),
                "query-timeout-seconds", 1)));
            assertTrue(executeStarted.await(1, TimeUnit.SECONDS));

            Response response = future.get(4, TimeUnit.SECONDS);

            assertFalse(response.ok);
            assertEquals("timeout", diagMap(response).get("category"));
            assertTrue(connMgr.disconnected);
            assertEquals(1L, blobFreed.getCount(),
                "a still-running JDBC worker must retain its bound Blob");
            releaseDriver.countDown();
            assertTrue(blobFreed.await(1, TimeUnit.SECONDS));
            assertFalse(freedWhileExecuting.get());
        } finally {
            releaseDriver.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void executeParamsRejectsMalformedBinaryEnvelopesBeforeJdbcAccess() throws Exception {
        List<Map.Entry<Map<String, Object>, String>> invalidCases = List.of(
            Map.entry(binaryEnvelope("BLOB", "not-base64!"),
                "Illegal base64"),
            Map.entry(binaryEnvelope("VARCHAR2", "QQ=="),
                "execute-params: unsupported binary jdbc-type: VARCHAR2"),
            Map.entry(binaryEnvelope("BLOBSTER", "QQ=="),
                "execute-params: unsupported binary jdbc-type: BLOBSTER"),
            Map.entry(binaryEnvelope("DRAWING", "QQ=="),
                "execute-params: unsupported binary jdbc-type: DRAWING"),
            Map.entry(binaryEnvelope("NONBINARY", "QQ=="),
                "execute-params: unsupported binary jdbc-type: NONBINARY"),
            Map.entry(Map.of("__clutch_jdbc_param", "binary", "base64", "QQ=="),
                "execute-params: binary parameter requires jdbc-type"),
            Map.entry(Map.of("__clutch_jdbc_param", "other"),
                "execute-params: unsupported __clutch_jdbc_param"),
            Map.entry(Map.of("__clutch_jdbc_param", "binary",
                             "jdbc-type", "BLOB"),
                "execute-params: binary parameter requires base64"),
            Map.entry(Map.of("__clutch_jdbc_param", "binary",
                             "jdbc-type", "BLOB", "base64", 7),
                "execute-params: binary parameter base64 must be a string or null"),
            Map.entry(binaryEnvelope(" ", "QQ=="),
                "execute-params: binary parameter requires jdbc-type"));
        for (Map.Entry<Map<String, Object>, String> invalidCase : invalidCases) {
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            connMgr.connection = (Connection) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (_proxy, method, _args) -> {
                    throw new AssertionError(
                        "invalid binary envelope must not access JDBC: " + method.getName());
                });
            Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
            try {
                Response response = dispatcher.dispatch(request(
                    830, "execute-params",
                    "conn-id", 7,
                    "sql", "UPDATE documents SET payload = ?",
                    "values", List.of(invalidCase.getKey())));

                assertFalse(response.ok);
                assertTrue(response.error.contains(invalidCase.getValue()),
                    response.error);
                assertEquals("protocol", diagMap(response).get("category"));
                assertEquals(0, connMgr.primaryValidationCalls);
                assertEquals(0, connMgr.primaryConnectionCalls);
            } finally {
                dispatcher.shutdown();
            }
        }
    }

    private static Map<String, Object> binaryEnvelope(String jdbcType, String base64) {
        Map<String, Object> envelope = new HashMap<>();
        envelope.put("__clutch_jdbc_param", "binary");
        envelope.put("jdbc-type", jdbcType);
        envelope.put("base64", base64);
        return envelope;
    }

    @Test
    void invalidatedConnectionStaysMarkedWithoutLeakingRequestState() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> throw new java.sql.SQLRecoverableException(
                    "primary connection lost", "08000", 17410);
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        try {
            Response first = dispatcher.dispatch(request(
                192, "execute", "conn-id", 7, "sql", "SELECT 1"));
            assertEquals(Boolean.TRUE, diagMap(first).get("connection-invalidated"));

            Response unrelated = dispatcher.dispatch(request(
                193, "unknown-op", "conn-id", 7));
            assertFalse(diagMap(unrelated).containsKey("connection-invalidated"),
                "a reused request thread must not leak invalidation state");

            Response stale = dispatcher.dispatch(request(
                194, "execute", "conn-id", 7, "sql", "SELECT 2"));
            assertFalse(stale.ok);
            assertEquals(Boolean.TRUE, diagMap(stale).get("connection-invalidated"),
                "later requests for an already removed local connection must remain marked");
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void executeTimesOutAndCancelsStatementWhenBlocked() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] cancelled = {false};
        boolean[] closed    = {false};
        Statement blockingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute" -> {
                    try { Thread.sleep(Long.MAX_VALUE); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    throw new java.sql.SQLException("interrupted");
                }
                case "cancel" -> { cancelled[0] = true; yield null; }
                case "close"  -> { closed[0] = true; yield null; }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid"         -> true;
                case "createStatement" -> blockingStmt;
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        long start = System.currentTimeMillis();
        Response response = dispatch(connMgr, 20, "execute",
            "conn-id", 7,
            "sql", "UPDATE t SET x = 1",
            "query-timeout-seconds", 1);
        long elapsed = System.currentTimeMillis() - start;

        assertFalse(response.ok);
        assertNotNull(response.error);
        assertTrue(response.error.contains("timed out"), "error should mention timed out: " + response.error);
        assertFalse(diagMap(response).containsKey("connection-invalidated"));
        assertFalse(connMgr.disconnected, "a stopped worker must leave the connection usable");
        assertTrue(cancelled[0], "stmt.cancel() must be called on timeout");
        assertTrue(closed[0],    "stmt.close() must be called on timeout");
        assertTrue(elapsed < 4000, "test must complete within 4s, took: " + elapsed + "ms");
    }

    @Test
    void executeTimeoutPoisonsConnectionWhenDriverIgnoresInterruptAndCancel() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch executeStarted = new CountDownLatch(1);
        CountDownLatch releaseDriver = new CountDownLatch(1);
        Statement blockingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute" -> {
                    executeStarted.countDown();
                    while (releaseDriver.getCount() > 0) {
                        try {
                            releaseDriver.await();
                        } catch (InterruptedException ignored) {
                            // Simulate a JDBC driver that ignores thread interruption.
                        }
                    }
                    yield false;
                }
                case "cancel", "close" -> null;
                case "getWarnings" -> null;
                case "getUpdateCount" -> 0;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "createStatement" -> blockingStmt;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Response> future = executor.submit(() -> dispatcher.dispatch(
                request(201, "execute", "conn-id", 7, "sql", "UPDATE t SET x = 1",
                    "query-timeout-seconds", 1)));
            assertTrue(executeStarted.await(1, TimeUnit.SECONDS));

            Response response = future.get(4, TimeUnit.SECONDS);

            assertFalse(response.ok);
            assertEquals("timeout", diagMap(response).get("category"),
                response.error + " " + diagMap(response));
            assertEquals(Boolean.TRUE, diagMap(response).get("connection-invalidated"));
            assertTrue(connMgr.disconnected,
                "a worker still running after cancellation grace must poison the connection");
            Response followup = dispatcher.dispatch(
                request(202, "execute", "conn-id", 7, "sql", "SELECT 1"));
            assertFalse(followup.ok, "a poisoned JDBC connection must never be reused");
        } finally {
            releaseDriver.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void executeUsesDefaultTimeoutWhenNoneSpecified() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        int[] capturedTimeout = {-1};
        Statement timedStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> { capturedTimeout[0] = (Integer) args[0]; yield null; }
                case "execute"         -> false;   // DML
                case "getWarnings" -> null;
                case "getUpdateCount"  -> 0;
                case "close"           -> null;
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid"         -> true;
                case "createStatement" -> timedStmt;
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Response response = dispatch(connMgr, 21, "execute",
            "conn-id", 7,
            "sql", "DELETE FROM t WHERE 1=0");

        assertTrue(response.ok);
        assertEquals(Dispatcher.DEFAULT_EXECUTE_TIMEOUT, capturedTimeout[0],
            "default timeout should be used when none specified");
        assertEquals("dml", resultMap(response).get("type"));
    }

    @ParameterizedTest
    @MethodSource("queryTimeoutsEndedByCancel")
    void cancelInterruptsRunningExecuteAndKeepsConnectionUsable(Integer queryTimeoutSeconds)
            throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch executeStarted = new CountDownLatch(1);
        CountDownLatch cancelCalled = new CountDownLatch(1);
        List<String> executedSql = new ArrayList<>();

        Statement blockingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute" -> {
                    executedSql.add((String) args[0]);
                    executeStarted.countDown();
                    if (!cancelCalled.await(2, TimeUnit.SECONDS)) {
                        throw new AssertionError("cancel was not requested");
                    }
                    throw new java.sql.SQLException("Query cancelled");
                }
                case "cancel" -> {
                    cancelCalled.countDown();
                    yield null;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingStatementHandler followupStmt = new RecordingStatementHandler();
        followupStmt.updateCount = 1;
        Statement[] statements = {blockingStmt, followupStmt.proxy()};
        int[] nextStatement = {0};
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid" -> true;
                case "createStatement" -> statements[nextStatement[0]++];
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Request execute = request(40, "execute", "conn-id", 7, "sql", "SELECT * FROM t");
            if (queryTimeoutSeconds != null) {
                execute.params.put("query-timeout-seconds", queryTimeoutSeconds);
            }
            Future<Response> executeFuture = pool.submit(() -> dispatcher.dispatch(execute));

            assertTrue(executeStarted.await(2, TimeUnit.SECONDS), "execute should start before cancel");

            Response cancelResponse = dispatcher.dispatch(request(41, "cancel", "conn-id", 7));
            assertTrue(cancelResponse.ok);
            assertEquals(true, resultMap(cancelResponse).get("cancelled"));

            Response interrupted = executeFuture.get(2, TimeUnit.SECONDS);
            assertFalse(interrupted.ok);
            assertEquals("Query cancelled", interrupted.error);
            assertFalse(diagMap(interrupted).containsKey("connection-invalidated"));
            assertFalse(connMgr.disconnected,
                "an ordinary cancellation error must keep the connection live");

            Response followup = dispatcher.dispatch(
                request(42, "execute", "conn-id", 7, "sql", "UPDATE demo SET x = 1"));
            assertTrue(followup.ok);
            assertEquals("dml", resultMap(followup).get("type"));
            assertEquals(1, ((Number) resultMap(followup).get("affected-rows")).intValue());
            assertEquals(List.of("SELECT * FROM t"), executedSql);
            assertEquals("UPDATE demo SET x = 1", followupStmt.executedSql);
        } finally {
            pool.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void fatalCancellationPathsInvalidateTheLogicalConnection() throws Exception {
        for (boolean cancelCallFails : List.of(true, false)) {
            RecordingConnectionManager connMgr = new RecordingConnectionManager();
            CountDownLatch executeStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            SQLException fatal = new java.sql.SQLRecoverableException(
                "connection lost during cancellation", "08000", 17410);
            Statement stmt = (Statement) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "setQueryTimeout" -> null;
                    case "execute" -> {
                        executeStarted.countDown();
                        releaseWorker.await();
                        throw cancelCallFails
                            ? new SQLException("worker stopped after cancel failure")
                            : fatal;
                    }
                    case "cancel" -> {
                        if (cancelCallFails) {
                            throw fatal;
                        }
                        releaseWorker.countDown();
                        yield null;
                    }
                    case "close" -> null;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            connMgr.connection = (Connection) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "createStatement" -> stmt;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Response> execute = executor.submit(() -> dispatcher.dispatch(request(
                    401, "execute", "conn-id", 7, "sql", "SELECT * FROM t")));
                assertTrue(executeStarted.await(1, TimeUnit.SECONDS));
                Response cancel = dispatcher.dispatch(request(402, "cancel", "conn-id", 7));
                if (cancelCallFails) {
                    assertFalse(cancel.ok);
                    assertEquals(Boolean.TRUE,
                        diagMap(cancel).get("connection-invalidated"));
                    releaseWorker.countDown();
                } else {
                    assertTrue(cancel.ok);
                }

                Response interrupted = execute.get(2, TimeUnit.SECONDS);
                Response fatalResponse = cancelCallFails ? cancel : interrupted;
                assertFalse(interrupted.ok);
                assertEquals(Boolean.TRUE,
                    diagMap(fatalResponse).get("connection-invalidated"));
                assertTrue(connMgr.disconnected);
            } finally {
                releaseWorker.countDown();
                executor.shutdownNow();
                dispatcher.shutdown();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("queryTimeoutsEndedByCancel")
    void cancelInterruptsRunningFetchAndKeepsConnectionUsable(Integer queryTimeoutSeconds)
            throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch fetchStarted = new CountDownLatch(1);
        CountDownLatch cancelCalled = new CountDownLatch(1);

        Statement blockingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "cancel" -> {
                    cancelCalled.countDown();
                    yield null;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> "id";
                case "getColumnTypeName" -> "INTEGER";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        ResultSet blockingRs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    fetchStarted.countDown();
                    if (!cancelCalled.await(2, TimeUnit.SECONDS)) {
                        throw new AssertionError("cancel was not requested");
                    }
                    throw new java.sql.SQLException("Query cancelled");
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingStatementHandler followupStmt = new RecordingStatementHandler();
        followupStmt.updateCount = 1;
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid" -> true;
                case "createStatement" -> followupStmt.proxy();
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.register(7, blockingStmt, blockingRs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Request fetch = request(43, "fetch", "cursor-id", cursorId, "fetch-size", 10);
            if (queryTimeoutSeconds != null) {
                fetch.params.put("query-timeout-seconds", queryTimeoutSeconds);
            }
            Future<Response> fetchFuture = pool.submit(() -> dispatcher.dispatch(fetch));

            assertTrue(fetchStarted.await(2, TimeUnit.SECONDS), "fetch should start before cancel");

            Response cancelResponse = dispatcher.dispatch(request(44, "cancel", "conn-id", 7));
            assertTrue(cancelResponse.ok);
            assertEquals(true, resultMap(cancelResponse).get("cancelled"));

            Response interrupted = fetchFuture.get(2, TimeUnit.SECONDS);
            assertFalse(interrupted.ok);
            assertEquals("Query cancelled", interrupted.error);
            assertEquals("cancel", diagMap(interrupted).get("category"));

            Response followup = dispatcher.dispatch(
                request(45, "execute", "conn-id", 7, "sql", "UPDATE demo SET x = 1"));
            assertTrue(followup.ok);
            assertEquals("dml", resultMap(followup).get("type"));
            assertEquals(1, ((Number) resultMap(followup).get("affected-rows")).intValue());
            assertEquals("UPDATE demo SET x = 1", followupStmt.executedSql);
        } finally {
            pool.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void fetchTimesOutAndCancelsStatementWhenBlocked() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] cancelled = {false};
        boolean[] statementClosed = {false};
        boolean[] resultSetClosed = {false};

        Statement blockingStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "cancel" -> {
                    cancelled[0] = true;
                    yield null;
                }
                case "close" -> {
                    statementClosed[0] = true;
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> "id";
                case "getColumnTypeName" -> "INTEGER";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        ResultSet blockingRs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    try {
                        Thread.sleep(Long.MAX_VALUE);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new java.sql.SQLException("interrupted");
                }
                case "close" -> {
                    resultSetClosed[0] = true;
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingStatementHandler followupStmt = new RecordingStatementHandler();
        followupStmt.updateCount = 1;
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid" -> true;
                case "createStatement" -> followupStmt.proxy();
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.register(7, blockingStmt, blockingRs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            long start = System.currentTimeMillis();
            Future<Response> fetchFuture = pool.submit(
                () -> dispatcher.dispatch(request(46, "fetch",
                    "cursor-id", cursorId,
                    "fetch-size", 10,
                    "query-timeout-seconds", 1)));

            Response timedOut = fetchFuture.get(4, TimeUnit.SECONDS);
            long elapsed = System.currentTimeMillis() - start;

            assertFalse(timedOut.ok);
            assertNotNull(timedOut.error);
            assertTrue(timedOut.error.contains("timed out"),
                "error should mention timed out: " + timedOut.error);
            assertEquals("timeout", diagMap(timedOut).get("category"));
            assertFalse(diagMap(timedOut).containsKey("connection-invalidated"));
            assertFalse(connMgr.disconnected,
                "a stopped fetch worker must leave the connection usable");
            assertTrue(cancelled[0], "stmt.cancel() must be called on fetch timeout");
            assertTrue(statementClosed[0], "stmt.close() must be called on fetch timeout");
            assertTrue(resultSetClosed[0], "resultset must be closed on fetch timeout");
            assertTrue(elapsed < 4000, "test must complete within 4s, took: " + elapsed + "ms");

            Response followup = dispatcher.dispatch(
                request(47, "execute", "conn-id", 7, "sql", "UPDATE demo SET x = 1"));
            assertTrue(followup.ok);
            assertEquals("dml", resultMap(followup).get("type"));
            assertEquals(1, ((Number) resultMap(followup).get("affected-rows")).intValue());
            assertEquals("UPDATE demo SET x = 1", followupStmt.executedSql);
        } finally {
            pool.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void fetchTimeoutPoisonsConnectionWhenDriverKeepsReading() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        CountDownLatch fetchStarted = new CountDownLatch(1);
        CountDownLatch releaseDriver = new CountDownLatch(1);
        Statement stmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "cancel", "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> "id";
                case "getColumnTypeName" -> "INTEGER";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    fetchStarted.countDown();
                    while (releaseDriver.getCount() > 0) {
                        try {
                            releaseDriver.await();
                        } catch (InterruptedException ignored) {
                            // Simulate a JDBC driver that ignores interruption.
                        }
                    }
                    yield false;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.register(7, stmt, rs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Response> future = executor.submit(() -> dispatcher.dispatch(
                request(461, "fetch", "cursor-id", cursorId, "fetch-size", 10,
                    "query-timeout-seconds", 1)));
            assertTrue(fetchStarted.await(1, TimeUnit.SECONDS));

            Response response = future.get(4, TimeUnit.SECONDS);

            assertFalse(response.ok);
            assertEquals("timeout", diagMap(response).get("category"));
            assertEquals(Boolean.TRUE, diagMap(response).get("connection-invalidated"));
            assertTrue(connMgr.disconnected,
                "an uncooperative fetch worker must poison the logical connection");
            assertThrows(SQLException.class, () -> cursorMgr.connectionId(cursorId),
                "poisoning must detach every cursor owned by the connection");
        } finally {
            releaseDriver.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void metadataCursorTimeoutInvalidatesOnlyMetadataSession() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        RecordingStatementHandler foreground = new RecordingStatementHandler();
        foreground.updateCount = 1;
        connMgr.connection = proxyConnection(foreground);
        connMgr.metadataReplacements = List.of(
            metadataConnectionWithSchemas(List.of("RECOVERED")));
        CountDownLatch fetchStarted = new CountDownLatch(1);
        CountDownLatch releaseDriver = new CountDownLatch(1);
        Statement stmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{Statement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "cancel", "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSetMetaData meta = oneColumnMetadata("name", "VARCHAR");
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "next" -> {
                    fetchStarted.countDown();
                    while (releaseDriver.getCount() > 0) {
                        try {
                            releaseDriver.await();
                        } catch (InterruptedException ignored) {
                            // Simulate a metadata driver that ignores interruption.
                        }
                    }
                    yield false;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        CursorManager cursorMgr = new CursorManager();
        int cursorId = cursorMgr.registerMetadata(7, stmt, rs);
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Response> future = executor.submit(() -> dispatcher.dispatch(request(
                462, "fetch", "cursor-id", cursorId, "fetch-size", 10,
                "query-timeout-seconds", 1)));
            assertTrue(fetchStarted.await(1, TimeUnit.SECONDS));

            Response response = future.get(4, TimeUnit.SECONDS);

            assertFalse(response.ok);
            assertEquals("timeout", diagMap(response).get("category"));
            assertFalse(diagMap(response).containsKey("connection-invalidated"));
            assertFalse(connMgr.disconnected,
                "a stuck metadata cursor must not discard the primary session");
            assertEquals(1, connMgr.metadataInvalidations);
            assertThrows(SQLException.class, () -> cursorMgr.connectionId(cursorId));

            releaseDriver.countDown();
            Response foregroundResponse = dispatcher.dispatch(request(
                463, "execute", "conn-id", 7, "sql", "UPDATE t SET x = 1"));
            assertTrue(foregroundResponse.ok);
            Response metadataResponse = dispatcher.dispatch(request(
                464, "get-schemas", "conn-id", 7));
            assertTrue(metadataResponse.ok);
            assertEquals(List.of("RECOVERED"), resultMap(metadataResponse).get("schemas"));
        } finally {
            releaseDriver.countDown();
            executor.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void executeTimesOutWhenInitialFetchBlocksAndKeepsConnectionUsable() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        boolean[] cancelled = {false};
        boolean[] statementClosed = {false};
        boolean[] resultSetClosed = {false};

        ResultSetMetaData meta = (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> "id";
                case "getColumnTypeName" -> "INTEGER";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        ResultSet blockingRs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "setFetchSize" -> null;
                case "next" -> {
                    try {
                        Thread.sleep(Long.MAX_VALUE);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new java.sql.SQLException("interrupted");
                }
                case "close" -> {
                    resultSetClosed[0] = true;
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Statement[] createdStatement = new Statement[1];
        Statement queryStmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "setQueryTimeout" -> null;
                case "execute" -> true;
                case "getWarnings" -> null;
                case "getResultSet" -> blockingRs;
                case "cancel" -> {
                    cancelled[0] = true;
                    yield null;
                }
                case "close" -> {
                    statementClosed[0] = true;
                    yield null;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        createdStatement[0] = queryStmt;

        RecordingStatementHandler followupStmt = new RecordingStatementHandler();
        followupStmt.updateCount = 1;
        connMgr.connection = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid" -> true;
                case "createStatement" -> {
                    Statement next = createdStatement[0];
                    createdStatement[0] = followupStmt.proxy();
                    yield next;
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Dispatcher dispatcher = new Dispatcher(connMgr, new CursorManager());
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            long start = System.currentTimeMillis();
            Future<Response> executeFuture = pool.submit(
                () -> dispatcher.dispatch(request(48, "execute",
                    "conn-id", 7,
                    "sql", "SELECT * FROM t",
                    "fetch-size", 10,
                    "query-timeout-seconds", 1)));

            Response timedOut = executeFuture.get(4, TimeUnit.SECONDS);
            long elapsed = System.currentTimeMillis() - start;

            assertFalse(timedOut.ok);
            assertNotNull(timedOut.error);
            assertTrue(timedOut.error.contains("timed out"),
                "error should mention timed out: " + timedOut.error);
            assertEquals("timeout", diagMap(timedOut).get("category"));
            assertTrue(cancelled[0], "stmt.cancel() must be called when initial fetch times out");
            assertTrue(statementClosed[0], "stmt.close() must be called when initial fetch times out");
            assertTrue(resultSetClosed[0], "resultset must be closed when initial fetch times out");
            assertTrue(elapsed < 4000, "test must complete within 4s, took: " + elapsed + "ms");

            Response followup = dispatcher.dispatch(
                request(49, "execute", "conn-id", 7, "sql", "UPDATE demo SET x = 1"));
            assertTrue(followup.ok);
            assertEquals("dml", resultMap(followup).get("type"));
            assertEquals(1, ((Number) resultMap(followup).get("affected-rows")).intValue());
            assertEquals("UPDATE demo SET x = 1", followupStmt.executedSql);
        } finally {
            pool.shutdownNow();
            dispatcher.shutdown();
        }
    }

    @Test
    void getColumnsUsesOracleFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(
            oracle.row("STATUS", "VARCHAR2", "N", "'pending'", 1),
            oracle.row("NOTE", "VARCHAR2", "Y", null, 2)
        );
        Response response = dispatchOracle(oracle, 3, "get-columns",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "t_sys_para");

        assertTrue(response.ok);
        assertEquals(
            "SELECT column_name, data_type, nullable, data_default, column_id\n" +
            "FROM user_tab_columns\n" +
            "WHERE table_name = ?\n" +
            "  AND column_name LIKE ?\n" +
            "ORDER BY column_id",
            oracle.lastSqlNormalized());
        assertEquals(List.of("T_SYS_PARA", "%"), oracle.params);
        assertEquals(5, oracle.queryTimeoutSeconds);
        List<Map<String, Object>> cols = resultList(response, "columns");
        assertEquals("STATUS", cols.get(0).get("name"));
        assertEquals("'pending'", cols.get(0).get("default"));
        assertFalse(cols.get(1).containsKey("default"));
    }

    @Test
    void getTablesForGenericMetadataUsesCatalogWhenProvided() throws Exception {
        JdbcMetadataRecorder jdbc = new JdbcMetadataRecorder();
        jdbc.tableRows = List.of(
            jdbc.tableRow("clutch_live_smoke", "TABLE", "default", ""),
            jdbc.tableRow("clutch_live_smoke", "TABLE", "demo", "")
        );
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = jdbc.connection("ClickHouse");

        Response response = dispatch(connMgr, 34, "get-tables",
            "conn-id", 7,
            "catalog", "default");

        assertTrue(response.ok);
        assertEquals("getTables", jdbc.lastMethod);
        assertEquals("default", jdbc.lastCatalog);
        assertEquals(null, jdbc.lastSchema);
        List<List<Object>> rows = resultList(response, "rows");
        assertEquals(1, rows.size());
        assertEquals(java.util.Arrays.asList("clutch_live_smoke", "TABLE", "default", "default", null),
            rows.get(0));
        assertEquals(List.of("name", "type", "schema", "source_schema", "comment"),
            resultList(response, "columns"));
    }

    @Test
    void oracleTablesClosesRegisteredCursorWhenFirstFetchFails() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(oracle.objectRow("ORDERS", "TABLE", "APP"));
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = oracle.connection();
        boolean[] cursorClosed = {false};
        CursorManager cursorMgr = new CursorManager() {
            @Override
            public int registerMetadata(int connId, Statement stmt, ResultSet rs) {
                assertEquals(7, connId);
                return 617;
            }

            @Override
            public FetchResult fetch(int cursorId, int fetchSize) throws SQLException {
                assertEquals(617, cursorId);
                throw new SQLException("first Oracle metadata fetch failed");
            }

            @Override
            public void close(int cursorId) {
                assertEquals(617, cursorId);
                cursorClosed[0] = true;
            }
        };
        Dispatcher dispatcher = new Dispatcher(connMgr, cursorMgr);
        try {
            Response response = dispatcher.dispatch(request(
                618, "get-tables", "conn-id", 7, "schema", "APP"));

            assertFalse(response.ok);
            assertEquals("first Oracle metadata fetch failed", response.error);
            assertTrue(cursorClosed[0],
                "a registered Oracle metadata cursor must be removed if its first fetch fails");
        } finally {
            dispatcher.shutdown();
        }
    }

    @Test
    void getTablesForGenericMetadataIncludesRemarksAsComment() throws Exception {
        JdbcMetadataRecorder jdbc = new JdbcMetadataRecorder();
        jdbc.tableRows = List.of(
            jdbc.tableRow("orders", "TABLE", "app", "", "订单"),
            jdbc.tableRow("audit_log", "TABLE", "app", "", "   ")
        );
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = jdbc.connection("Generic SQL");

        Response response = dispatch(connMgr, 36, "get-tables",
            "conn-id", 7,
            "schema", "app");

        assertTrue(response.ok);
        List<List<Object>> rows = resultList(response, "rows");
        assertEquals(2, rows.size());
        assertEquals(List.of("orders", "TABLE", "app", "app", "订单"), rows.get(0));
        assertEquals(java.util.Arrays.asList("audit_log", "TABLE", "app", "app", null),
            rows.get(1));
    }

    @Test
    void searchTablesForGenericMetadataUsesCatalogWhenProvided() throws Exception {
        JdbcMetadataRecorder jdbc = new JdbcMetadataRecorder();
        jdbc.tableRows = List.of(
            jdbc.tableRow("clutch_live_smoke", "TABLE", "default", ""),
            jdbc.tableRow("clutch_live_smoke", "TABLE", "demo", "")
        );
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = jdbc.connection("ClickHouse");

        Response response = dispatch(connMgr, 35, "search-tables",
            "conn-id", 7,
            "catalog", "default",
            "prefix", "clutch");

        assertTrue(response.ok);
        assertEquals("getTables", jdbc.lastMethod);
        assertEquals("default", jdbc.lastCatalog);
        assertEquals(null, jdbc.lastSchema);
        assertEquals("clutch%", jdbc.lastPattern);
        List<Map<String, Object>> tables = resultList(response, "tables");
        assertEquals(1, tables.size());
        assertEquals("clutch_live_smoke", tables.get(0).get("name"));
        assertEquals("default", tables.get(0).get("schema"));
    }

    @Test
    void searchTablesForGenericMetadataIncludesRemarksAsComment() throws Exception {
        JdbcMetadataRecorder jdbc = new JdbcMetadataRecorder();
        jdbc.tableRows = List.of(
            jdbc.tableRow("orders", "TABLE", "app", "", "订单")
        );
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = jdbc.connection("Generic SQL");

        Response response = dispatch(connMgr, 37, "search-tables",
            "conn-id", 7,
            "schema", "app",
            "prefix", "ord");

        assertTrue(response.ok);
        List<Map<String, Object>> tables = resultList(response, "tables");
        assertEquals(1, tables.size());
        assertEquals("订单", tables.get(0).get("comment"));
    }

    @Test
    void getColumnsForGenericMetadataUsesCatalogWhenProvided() throws Exception {
        JdbcMetadataRecorder jdbc = new JdbcMetadataRecorder();
        jdbc.columnRows = List.of(
            jdbc.columnRow("id", "UInt64", 0, 1, "", "default"),
            jdbc.columnRow("demo_only", "UInt64", 0, 1, "", "demo"),
            jdbc.columnRow("name", "String", DatabaseMetaData.columnNullable,
                2, "'anonymous'", "", "default")
        );
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = jdbc.connection("ClickHouse");

        Response response = dispatch(connMgr, 36, "get-columns",
            "conn-id", 7,
            "catalog", "default",
            "table", "clutch_live_smoke");

        assertTrue(response.ok);
        assertEquals("getColumns", jdbc.lastMethod);
        assertEquals("default", jdbc.lastCatalog);
        assertEquals(null, jdbc.lastSchema);
        assertEquals("clutch_live_smoke", jdbc.lastTable);
        List<Map<String, Object>> cols = resultList(response, "columns");
        assertEquals(2, cols.size());
        assertEquals("id", cols.get(0).get("name"));
        assertEquals(false, cols.get(0).get("nullable"));
        assertFalse(cols.get(0).containsKey("default"));
        assertEquals("'anonymous'", cols.get(1).get("default"));
    }

    @Test
    void getTablesIncludesOracleSynonyms() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(
            oracle.objectRow("USER_SYM", "SYNONYM", "APP", "ZJSY")
        );
        Response response = dispatchOracle(oracle, 30, "get-tables",
            "conn-id", 7,
            "schema", "ZJSY");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_synonyms"));
        assertEquals(List.of("ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY"), oracle.params);
        List<List<Object>> rows = resultList(response, "rows");
        assertEquals(List.of("USER_SYM", "SYNONYM", "APP", "ZJSY"), rows.get(0));
    }

    @Test
    void searchColumnsUsesOracleFastPathAndPrefix() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Response response = dispatchOracle(oracle, 4, "search-columns",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "t_sys_para",
            "prefix", "pa");

        assertTrue(response.ok);
        assertEquals(List.of("T_SYS_PARA", "PA%"), oracle.params);
        List<Map<String, Object>> cols = resultList(response, "columns");
        assertEquals(2, cols.size());
        assertEquals("PARA_NAME", cols.get(1).get("name"));
    }

    @Test
    void searchTablesUsesOracleAccessibleObjectPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(
            oracle.objectRow("ORDERS", "SYNONYM", "DATA_OWNER", "ZJSY"),
            oracle.objectRow("ORDER_LOG", "TABLE", "REPORTING")
        );
        Response response = dispatchOracle(oracle, 40, "search-tables",
            "conn-id", 7,
            "schema", "ZJSY",
            "prefix", "or");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_synonyms"),
            "search-tables should consult user synonyms for current-user schema");
        assertTrue(oracle.lastSqlNormalized().contains("all_tables"),
            "search-tables should consult accessible tables outside the current schema");
        assertTrue(oracle.lastSqlNormalized().toUpperCase().contains("OWNER NOT IN ('SYS', 'SYSTEM', 'XDB'"),
            "search-tables should filter Oracle system owners in SQL");
        assertEquals(List.of("ZJSY", "ZJSY", "OR%",
                             "ZJSY", "ZJSY", "OR%",
                             "ZJSY", "OR%",
                             "ZJSY", "OR%",
                             "ZJSY", "OR%",
                             "OR%"),
            oracle.params);
        List<Map<String, Object>> tables = resultList(response, "tables");
        assertEquals(2, tables.size());
        assertEquals("ORDERS", tables.get(0).get("name"));
        assertEquals("DATA_OWNER", tables.get(0).get("schema"));
        assertEquals("ZJSY", tables.get(0).get("source-schema"));

        for (var scope : Map.of("ZJSY", "user_tables", "REPORTING", "all_tables").entrySet()) {
            response = dispatchOracle(oracle, 41, "search-tables",
                "conn-id", 7, "schema", scope.getKey(), "table", "ORDER_LOG", "prefix", "ORDER_LOG");
            assertTrue(response.ok, response.error);
            assertEquals(List.of(scope.getKey(), "ORDER_LOG"), oracle.params);
            assertTrue(oracle.lastSqlNormalized().contains("FROM " + scope.getValue()));
            assertTrue(oracle.lastSqlNormalized().contains("table_name = ?"));
        }
    }

    @Test
    void searchTablesKeepsOraclePublicSynonymsForSystemOwners() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(
            oracle.objectRow("USER_TABLES", "PUBLIC SYNONYM", "SYS", "PUBLIC")
        );
        Response response = dispatchOracle(oracle, 42, "search-tables",
            "conn-id", 7,
            "schema", "APP",
            "prefix", "user_");

        assertTrue(response.ok);
        List<Map<String, Object>> tables = resultList(response, "tables");
        assertEquals(1, tables.size());
        assertEquals("USER_TABLES", tables.get(0).get("name"));
        assertEquals("PUBLIC SYNONYM", tables.get(0).get("type"));
        assertEquals("SYS", tables.get(0).get("schema"));
        assertEquals("PUBLIC", tables.get(0).get("source-schema"));
    }

    @Test
    void getTablesUsesOracleAccessibleObjectPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.resultRows = List.of(
            oracle.objectRow("CUSTOMERS", "SYNONYM", "DATA_OWNER", "ZJSY"),
            oracle.objectRow("ORDERS", "SYNONYM", "DATA_OWNER", "ZJSY"),
            oracle.objectRow("PAYMENTS", "TABLE", "DATA_OWNER", "DATA_OWNER")
        );
        Response response = dispatchOracle(oracle, 43, "get-tables",
            "conn-id", 7,
            "schema", "ZJSY");

        assertTrue(response.ok);
        assertTrue(oracle.executedSqlsNormalized().stream()
                       .anyMatch(sql -> sql.contains("user_synonyms")),
            "get-tables should include user synonyms for current-user schema");
        assertTrue(oracle.executedSqlsNormalized().stream()
                       .anyMatch(sql -> sql.contains("all_tables")),
            "get-tables should include accessible tables outside the current schema");
        assertEquals(List.of("ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY", "ZJSY"), oracle.params);
        List<List<Object>> rows = resultList(response, "rows");
        assertEquals(3, rows.size());
        assertEquals(List.of("CUSTOMERS", "SYNONYM", "DATA_OWNER", "ZJSY"), rows.get(0));
        assertEquals(List.of("ORDERS", "SYNONYM", "DATA_OWNER", "ZJSY"), rows.get(1));
        assertEquals(List.of("PAYMENTS", "TABLE", "DATA_OWNER", "DATA_OWNER"), rows.get(2));
    }

    @Test
    void searchColumnsFallsBackToResolvedOracleSynonym() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.setRowsForSql("""
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM user_tab_columns
            WHERE table_name = ?
              AND column_name LIKE ?
            ORDER BY column_id
            """, List.of());
        oracle.setRowsForSql("""
            SELECT table_owner, table_name
            FROM user_synonyms
            WHERE synonym_name = ?
            UNION ALL
            SELECT table_owner, table_name
            FROM all_synonyms
            WHERE owner = 'PUBLIC'
              AND synonym_name = ?
            """, List.of(oracle.synonymRow("DATA_OWNER", "ORDERS")));
        oracle.setRowsForSql("""
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM all_tab_columns
            WHERE owner = ?
              AND table_name = ?
              AND column_name LIKE ?
            ORDER BY column_id
            """, List.of(
                oracle.row("PARA_ID", "NUMBER", "N", 1),
                oracle.row("PARA_NAME", "VARCHAR2", "Y", 2)
            ));
        Response response = dispatchOracle(oracle, 41, "search-columns",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "orders",
            "prefix", "pa");

        assertTrue(response.ok);
        assertTrue(oracle.executedSqlsNormalized().stream()
                       .anyMatch(sql -> sql.contains("user_synonyms")),
            "search-columns should resolve the synonym before loading columns");
        assertEquals(
            "SELECT column_name, data_type, nullable, data_default, column_id\n" +
            "FROM all_tab_columns\n" +
            "WHERE owner = ?\n" +
            "  AND table_name = ?\n" +
            "  AND column_name LIKE ?\n" +
            "ORDER BY column_id",
            oracle.lastSqlNormalized());
        assertEquals(List.of("DATA_OWNER", "ORDERS", "PA%"), oracle.params);
        List<Map<String, Object>> cols = resultList(response, "columns");
        assertEquals(2, cols.size());
        assertEquals("PARA_ID", cols.get(0).get("name"));
        assertEquals("PARA_NAME", cols.get(1).get("name"));
    }

    @Test
    void searchColumnsIncludesDefaultsFromOracleAccessibleOwnerFallback() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        oracle.setRowsForSql("""
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM user_tab_columns
            WHERE table_name = ?
              AND column_name LIKE ?
            ORDER BY column_id
            """, List.of());
        oracle.setRowsForSql("""
            SELECT table_owner, table_name
            FROM user_synonyms
            WHERE synonym_name = ?
            UNION ALL
            SELECT table_owner, table_name
            FROM all_synonyms
            WHERE owner = 'PUBLIC'
              AND synonym_name = ?
            """, List.of());
        oracle.setRowsForSql("""
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM all_tab_columns
            WHERE table_name = ?
              AND column_name LIKE ?
            ORDER BY owner, column_id
            """, List.of(
                oracle.row("STATUS", "VARCHAR2", "N", "'pending'", 1),
                oracle.row("NOTE", "VARCHAR2", "Y", null, 2)
            ));

        Response response = dispatchOracle(oracle, 44, "search-columns",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "orders",
            "prefix", "");

        assertTrue(response.ok);
        assertEquals(
            "SELECT column_name, data_type, nullable, data_default, column_id\n" +
            "FROM all_tab_columns\n" +
            "WHERE table_name = ?\n" +
            "  AND column_name LIKE ?\n" +
            "ORDER BY owner, column_id",
            oracle.lastSqlNormalized());
        List<Map<String, Object>> cols = resultList(response, "columns");
        assertEquals("'pending'", cols.get(0).get("default"));
        assertFalse(cols.get(1).containsKey("default"));
    }

    @Test
    void getPrimaryKeysUsesOracleFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        // default resultRows have "column_name" → "PARA_ID" / "PARA_NAME", which the PK query reads
        Response response = dispatchOracle(oracle, 5, "get-primary-keys",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "orders");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_constraints"),
            "should use Oracle fast path (user_constraints)");
        assertEquals(List.of("ORDERS"), oracle.params);
        assertEquals(5, oracle.queryTimeoutSeconds);
        List<String> pks = resultList(response, "primary-keys");
        assertEquals(List.of("PARA_ID", "PARA_NAME"), pks);
    }

    @Test
    void getForeignKeysUsesOracleFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Map<String, Object> fkRow = new HashMap<>();
        fkRow.put("fk_column", "CUSTOMER_ID");
        fkRow.put("pk_table",  "CUSTOMERS");
        fkRow.put("pk_schema", "ZJSY");
        fkRow.put("pk_column", "ID");
        fkRow.put("fk_name",   "FK_CUSTOMER");
        oracle.resultRows = List.of(fkRow);
        Response response = dispatchOracle(oracle, 6, "get-foreign-keys",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "orders");

        assertTrue(response.ok);
        String userSql = oracle.lastSqlNormalized();
        assertTrue(userSql.contains("user_constraints"),
            "should use Oracle fast path (user_constraints)");
        assertFalse(userSql.contains("all_constraints"),
            "should join all_cons_columns directly without a redundant all_constraints join");
        assertTrue(userSql.contains("uc.r_constraint_name = rucc.constraint_name"));
        assertTrue(userSql.contains("uc.r_owner = rucc.owner"));
        assertEquals(List.of("ORDERS"), oracle.params);
        assertEquals(5, oracle.queryTimeoutSeconds);
        List<Map<?, ?>> fks = resultList(response, "foreign-keys");
        assertEquals(1, fks.size());
        assertEquals("CUSTOMER_ID", fks.get(0).get("fk-column"));
        assertEquals("CUSTOMERS",   fks.get(0).get("pk-table"));
        assertEquals("ZJSY",        fks.get(0).get("pk-schema"));
        assertEquals("ID",          fks.get(0).get("pk-column"));
        assertEquals("FK_CUSTOMER", fks.get(0).get("fk-name"));
        assertTrue(userSql.contains("ORDER BY uc.constraint_name, ucc.position"),
            "the columns of one key should come together, in key order");

        // Cross-schema lookup should also join all_cons_columns directly on r_constraint_name/r_owner.
        OracleMetadataRecorder otherSchema = new OracleMetadataRecorder();
        otherSchema.resultRows = List.of(fkRow);
        Response crossResponse = dispatchOracle(otherSchema, 7, "get-foreign-keys",
            "conn-id", 7,
            "schema", "OTHER_SCHEMA",
            "table", "orders");
        assertTrue(crossResponse.ok);
        String crossSql = otherSchema.lastSqlNormalized();
        assertTrue(crossSql.contains("FROM all_constraints ac"));
        assertFalse(crossSql.contains("JOIN all_constraints"),
            "cross-schema lookup should not join all_constraints twice");
        assertTrue(crossSql.contains("ac.r_constraint_name = rucc.constraint_name"));
        assertTrue(crossSql.contains("ac.r_owner = rucc.owner"));
        assertEquals(List.of("OTHER_SCHEMA", "ORDERS"), otherSchema.params);
        assertEquals(5, otherSchema.queryTimeoutSeconds);
    }

    @Test
    void getReferencingKeysUsesOracleFastPath() throws Exception {
        for (String table : List.of("CUSTOMERS", "MixedCustomers", "customers")) {
            OracleMetadataRecorder oracle = new OracleMetadataRecorder();
            Map<String, Object> row = new HashMap<>();
            row.put("fk_table",  "ORDERS");
            row.put("fk_schema", "ZJSY");
            row.put("fk_column", "CUSTOMER_ID");
            row.put("pk_column", "ID");
            row.put("fk_name",   "FK_CUSTOMER");
            oracle.resultRows = List.of(row);
            Response response = dispatchOracle(oracle, 34, "get-referencing-keys",
                "conn-id", 7,
                "schema", "ZJSY",
                "table", table);

            assertTrue(response.ok);
            assertTrue(oracle.lastSqlNormalized().contains("all_constraints"));
            assertTrue(oracle.lastSqlNormalized().contains("ac.r_owner = uc.owner"));
            assertEquals(List.of("ZJSY", table), oracle.params);
            assertEquals(5, oracle.queryTimeoutSeconds);
            List<Map<String, Object>> keys = resultList(response, "keys");
            assertEquals(Map.of("fk-table", "ORDERS", "fk-schema", "ZJSY",
                                "fk-column", "CUSTOMER_ID", "pk-column", "ID",
                                "fk-name", "FK_CUSTOMER"),
                         keys.get(0));
        }
    }

    @Test
    void getReferencingObjectsUsesOracleFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Map<String, Object> row = new HashMap<>();
        row.put("name", "ORDERS");
        row.put("schema", "ZJSY");
        oracle.resultRows = List.of(row);
        Response response = dispatchOracle(oracle, 33, "get-referencing-objects",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "customers");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_constraints"));
        assertEquals(List.of("CUSTOMERS"), oracle.params);
        List<Map<String, Object>> objects = resultList(response, "objects");
        assertEquals("ORDERS", objects.get(0).get("name"));
        assertEquals("ZJSY", objects.get(0).get("schema"));
    }

    @Test
    void getIndexesUsesOracleFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Map<String, Object> indexRow = new HashMap<>();
        indexRow.put("index_name", "ORDER_IDX");
        indexRow.put("table_name", "ORDERS");
        indexRow.put("uniqueness", "UNIQUE");
        oracle.resultRows = List.of(indexRow);
        Response response = dispatchOracle(oracle, 31, "get-indexes",
            "conn-id", 7,
            "schema", "ZJSY",
            "table", "orders");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_indexes"));
        assertEquals(List.of("ORDERS", "ORDERS"), oracle.params);
        List<Map<String, Object>> indexes = resultList(response, "indexes");
        assertEquals("ORDER_IDX", indexes.get(0).get("name"));
        assertEquals("ORDERS", indexes.get(0).get("table"));
        assertEquals(true, indexes.get(0).get("unique"));
        assertEquals(500, oracle.fetchSize,
            "Oracle metadata statements should set fetchSize before executeQuery");
        assertTrue(oracle.fetchSizeBeforeExecute);
    }

    @Test
    void oracleTablesCursorAndObjectSourceSetFetchSizeBeforeExecute() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Map<String, Object> tableRow = new HashMap<>();
        tableRow.put("object_name", "ORDERS");
        tableRow.put("object_type", "TABLE");
        tableRow.put("owner", "ZJSY");
        tableRow.put("source_owner", "ZJSY");
        oracle.resultRows = List.of(tableRow);

        Response tables = dispatchOracle(oracle, 51, "get-tables",
            "conn-id", 7, "schema", "ZJSY");
        assertTrue(tables.ok);
        assertEquals(1000, oracle.fetchSize);
        assertTrue(oracle.fetchSizeBeforeExecute);

        Map<String, Object> sourceRow = new HashMap<>();
        sourceRow.put("text", "PROCEDURE p AS BEGIN NULL; END;\n");
        oracle.resultRows = List.of(sourceRow);

        Response source = dispatchOracle(oracle, 52, "get-object-source",
            "conn-id", 7, "schema", "ZJSY", "name", "p", "type", "PROCEDURE");
        assertTrue(source.ok);
        assertEquals(500, oracle.fetchSize);
        assertTrue(oracle.fetchSizeBeforeExecute);
    }

    @Test
    void oracleObjectDdlFreesTemporaryClob() throws Exception {
        int[] freed = {0};
        java.sql.Clob clob = (java.sql.Clob) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{java.sql.Clob.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getCharacterStream" -> new java.io.StringReader("CREATE VIEW v AS SELECT 1 FROM DUAL");
                case "free" -> { freed[0]++; yield null; }
                default -> throw new UnsupportedOperationException(method.getName());
            });
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            new java.lang.reflect.InvocationHandler() {
                boolean read;
                @Override
                public Object invoke(Object _proxy, java.lang.reflect.Method method, Object[] _args) {
                    return switch (method.getName()) {
                        case "next" -> { boolean first = !read; read = true; yield first; }
                        case "getClob" -> clob;
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                }
            });
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "setQueryTimeout", "setFetchSize", "setString", "close" -> null;
                case "executeQuery" -> rs;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "Oracle";
                case "getUserName" -> "APP";
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Connection conn = (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "prepareStatement" -> ps;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = conn;
        Response response = dispatch(connMgr, 53, "get-object-ddl",
            "conn-id", 7, "schema", "APP", "name", "v", "type", "VIEW");

        assertTrue(response.ok);
        assertEquals("CREATE VIEW v AS SELECT 1 FROM DUAL", resultMap(response).get("ddl"));
        assertEquals(1, freed[0], "DBMS_METADATA.GET_DDL temporary CLOB must be freed");
    }

    @Test
    void jdbcPrimaryKeysAreSortedByKeySeqNotColumnName() throws Exception {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "PostgreSQL";
                case "getPrimaryKeys" -> resultSet(
                    List.of("TABLE_CAT", "TABLE_SCHEM", "COLUMN_NAME", "KEY_SEQ"),
                    List.of(
                        List.of("app", "public", "account_id", (short) 2),
                        List.of("app", "public", "seq_no", (short) 3),
                        List.of("app", "public", "tenant_id", (short) 1)));
                default -> throw new UnsupportedOperationException(method.getName());
            });
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = connectionWithMetadata(meta);

        Response response = dispatch(connMgr, 54, "get-primary-keys",
            "conn-id", 7, "catalog", "app", "schema", "public", "table", "ledger");

        assertTrue(response.ok);
        assertEquals(List.of("tenant_id", "account_id", "seq_no"),
            resultList(response, "primary-keys"));
    }

    @Test
    void jdbcIndexesAndProceduresPreserveRowSchemaAndFilterByCatalog() throws Exception {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "PostgreSQL";
                case "getIndexInfo" -> resultSet(
                    List.of("TABLE_CAT", "TABLE_SCHEM", "TYPE", "INDEX_NAME", "TABLE_NAME", "NON_UNIQUE"),
                    List.of(
                        List.of("app", "s1", DatabaseMetaData.tableIndexOther, "idx_same", "orders", false),
                        List.of("app", "s2", DatabaseMetaData.tableIndexOther, "idx_same", "orders", true),
                        List.of("other", "s3", DatabaseMetaData.tableIndexOther, "idx_other", "orders", true)));
                case "getProcedures" -> resultSet(
                    List.of("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "SPECIFIC_NAME"),
                    List.of(
                        List.of("app", "billing", "close_month", "close_month_1"),
                        List.of("other", "other_s", "ignore_me", "ignore_1")));
                default -> throw new UnsupportedOperationException(method.getName());
            });
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = connectionWithMetadata(meta);

        Response indexesResp = dispatch(connMgr, 55, "get-indexes",
            "conn-id", 7, "catalog", "app", "table", "orders");
        assertTrue(indexesResp.ok);
        List<Map<String, Object>> indexes = resultList(indexesResp, "indexes");
        assertEquals(2, indexes.size(), "same index name in distinct schemas must not collide, and wrong catalog filtered");
        assertEquals("s1", indexes.get(0).get("schema"));
        assertEquals("s2", indexes.get(1).get("schema"));

        Response procsResp = dispatch(connMgr, 56, "get-procedures",
            "conn-id", 7, "catalog", "app");
        assertTrue(procsResp.ok);
        List<Map<String, Object>> procs = resultList(procsResp, "procedures");
        assertEquals(1, procs.size());
        assertEquals("billing", procs.get(0).get("schema"));
        assertEquals("close_month", procs.get(0).get("name"));
    }

    @Test
    void sqliteCatalogFilterMatchesMainAndRejectsUnknownCatalog() throws Exception {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "SQLite";
                case "getIndexInfo" -> resultSet(
                    List.of("TABLE_CAT", "TABLE_SCHEM", "TYPE", "INDEX_NAME", "TABLE_NAME",
                        "NON_UNIQUE", "COLUMN_NAME", "ORDINAL_POSITION", "ASC_OR_DESC"),
                    List.of(
                        java.util.Arrays.asList(null, null, DatabaseMetaData.tableIndexOther,
                            "idx_t_label", "t", false, "label", 1, "A")));
                case "getColumns" -> resultSet(
                    List.of("TABLE_CAT", "TABLE_SCHEM", "COLUMN_NAME", "TYPE_NAME", "NULLABLE", "COLUMN_DEF", "ORDINAL_POSITION"),
                    List.of(
                        java.util.Arrays.asList(null, null, "v", "INTEGER", DatabaseMetaData.columnNoNulls, null, 1),
                        java.util.Arrays.asList(null, null, "label", "TEXT", DatabaseMetaData.columnNullable, null, 2)));
                case "getPrimaryKeys" -> resultSet(
                    List.of("TABLE_CAT", "TABLE_SCHEM", "COLUMN_NAME", "KEY_SEQ"),
                    List.of(
                        java.util.Arrays.asList(null, null, "v", (short) 1)));
                case "getProcedureColumns" -> resultSet(
                    List.of("PROCEDURE_CAT", "PROCEDURE_SCHEM", "COLUMN_NAME", "TYPE_NAME", "COLUMN_TYPE", "ORDINAL_POSITION", "SPECIFIC_NAME"),
                    List.of(
                        java.util.Arrays.asList(null, null, "p_id", "INTEGER", DatabaseMetaData.procedureColumnIn, 1, "p_spec")));
                default -> throw new UnsupportedOperationException(method.getName());
            });
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.metadataConnection = connectionWithMetadata(meta);

        // Explicit catalog="main" hits indexes, index columns, columns, primary keys, and routine params on SQLite.
        Response mainIdx = dispatch(connMgr, 60, "get-indexes", "conn-id", 7, "catalog", "main", "table", "t");
        assertTrue(mainIdx.ok, mainIdx.error);
        List<Map<String, Object>> mainIndexes = resultList(mainIdx, "indexes");
        assertEquals(1, mainIndexes.size());
        assertEquals("idx_t_label", mainIndexes.get(0).get("name"));

        Response mainIdxCols = dispatch(connMgr, 66, "get-index-columns",
            "conn-id", 7, "catalog", "main", "table", "t", "index", "idx_t_label");
        assertTrue(mainIdxCols.ok, mainIdxCols.error);
        List<Map<String, Object>> mainIndexColumns = resultList(mainIdxCols, "columns");
        assertEquals(1, mainIndexColumns.size());
        assertEquals("label", mainIndexColumns.get(0).get("name"));

        Response mainCols = dispatch(connMgr, 61, "get-columns", "conn-id", 7, "catalog", "main", "table", "t");
        assertTrue(mainCols.ok, mainCols.error);
        List<Map<String, Object>> mainColumns = resultList(mainCols, "columns");
        assertEquals(2, mainColumns.size());
        assertEquals("v", mainColumns.get(0).get("name"));
        assertEquals("label", mainColumns.get(1).get("name"));

        Response mainPks = dispatch(connMgr, 62, "get-primary-keys", "conn-id", 7, "catalog", "main", "table", "t");
        assertTrue(mainPks.ok, mainPks.error);
        assertEquals(List.of("v"), resultList(mainPks, "primary-keys"));

        Response mainProcParams = dispatch(connMgr, 68, "get-procedure-params",
            "conn-id", 7, "catalog", "main", "name", "p_demo");
        assertTrue(mainProcParams.ok, mainProcParams.error);
        List<Map<String, Object>> mainParams = resultList(mainProcParams, "params");
        assertEquals(1, mainParams.size());
        assertEquals("p_id", mainParams.get(0).get("name"));

        // Unknown catalog="missing_catalog" must stay empty across all metadata ops.
        Response missingIdx = dispatch(connMgr, 63, "get-indexes", "conn-id", 7, "catalog", "missing_catalog", "table", "t");
        assertTrue(missingIdx.ok, missingIdx.error);
        assertEquals(List.of(), resultList(missingIdx, "indexes"));

        Response missingIdxCols = dispatch(connMgr, 67, "get-index-columns",
            "conn-id", 7, "catalog", "missing_catalog", "table", "t", "index", "idx_t_label");
        assertTrue(missingIdxCols.ok, missingIdxCols.error);
        assertEquals(List.of(), resultList(missingIdxCols, "columns"));

        Response missingCols = dispatch(connMgr, 64, "get-columns", "conn-id", 7, "catalog", "missing_catalog", "table", "t");
        assertTrue(missingCols.ok, missingCols.error);
        assertEquals(List.of(), resultList(missingCols, "columns"));

        Response missingPks = dispatch(connMgr, 65, "get-primary-keys", "conn-id", 7, "catalog", "missing_catalog", "table", "t");
        assertTrue(missingPks.ok, missingPks.error);
        assertEquals(List.of(), resultList(missingPks, "primary-keys"));

        Response missingProcParams = dispatch(connMgr, 69, "get-procedure-params",
            "conn-id", 7, "catalog", "missing_catalog", "name", "p_demo");
        assertTrue(missingProcParams.ok, missingProcParams.error);
        assertEquals(List.of(), resultList(missingProcParams, "params"));
    }

    @Test
    void primaryClosedAfterNonSqlServerExecutionPoisonsAndMarksBothOkAndErrorReplies() throws Exception {
        // 1. Successful statement whose driver closes the primary connection afterwards.
        RecordingConnectionManager okMgr = new RecordingConnectionManager();
        RecordingStatementHandler okStmt = new RecordingStatementHandler();
        okStmt.updateCount = 1;
        okMgr.connection = proxyConnection(okStmt);
        okMgr.primaryClosed = true;
        Response okResp = dispatch(okMgr, 57, "execute", "conn-id", 7, "sql", "CALL close_me()");
        assertTrue(okResp.ok);
        assertEquals(Boolean.TRUE, okResp.connectionInvalidated);
        assertTrue(okMgr.disconnected);

        // 2. Non-08* error after which the driver marks primary closed.
        RecordingConnectionManager errMgr = new RecordingConnectionManager();
        RecordingStatementHandler errStmt = new RecordingStatementHandler();
        errStmt.executeFailure = new SQLException("session aborted by server", "HY000", 999);
        errMgr.connection = proxyConnection(errStmt);
        errMgr.primaryClosed = true;
        Response errResp = dispatch(errMgr, 58, "execute", "conn-id", 7, "sql", "SELECT 1");
        assertFalse(errResp.ok);
        assertEquals(Boolean.TRUE, diagMap(errResp).get("connection-invalidated"));
        assertTrue(errMgr.disconnected);
    }

    @Test
    void connectDiagnosticsRedactAuthorityPasswordInRfc3986JdbcUrls() throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connectFailure = new SQLException(
            "FATAL: password authentication failed for jdbc:postgresql://alice:s3cr3tPass@db.internal:5432/prod");
        Response resp = dispatch(connMgr, 59, "connect",
            "url", "jdbc:postgresql://alice:s3cr3tPass@db.internal:5432/prod",
            "driver-class", "org.postgresql.Driver");
        assertFalse(resp.ok);
        assertFalse(resp.error.contains("s3cr3tPass"), resp.error);
        @SuppressWarnings("unchecked")
        Map<String, Object> ctx = (Map<String, Object>) diagMap(resp).get("context");
        assertEquals("jdbc:postgresql://alice:<redacted>@db.internal:5432/prod",
            ctx.get("redacted-url"));
    }

    @Test
    void getProceduresUsesOracleObjectsFastPath() throws Exception {
        OracleMetadataRecorder oracle = new OracleMetadataRecorder();
        Map<String, Object> procRow = new HashMap<>();
        procRow.put("object_name", "PROCESS_ORDER");
        procRow.put("status", "VALID");
        oracle.resultRows = List.of(procRow);
        Response response = dispatchOracle(oracle, 32, "get-procedures",
            "conn-id", 7,
            "schema", "ZJSY");

        assertTrue(response.ok);
        assertTrue(oracle.lastSqlNormalized().contains("user_objects"));
        assertEquals(List.of("PROCEDURE"), oracle.params);
        List<Map<String, Object>> procedures = resultList(response, "procedures");
        assertEquals("PROCESS_ORDER", procedures.get(0).get("name"));
        assertEquals("VALID", procedures.get(0).get("status"));
    }

    private static Stream<Arguments> connectCases() {
        return Stream.of(
            Arguments.of("jdbc:test:demo", "scott", "tiger",
                Map.of("role", "reporting"), 8, 9, false, 417),
            Arguments.of("jdbc:test:analytics", "app_reader", "s3cr3t!",
                Map.of("schema", "warehouse", "ssl", "true"), 3, 27, true, 9021)
        );
    }

    private static Stream<Arguments> executeDmlCases() {
        return Stream.of(
            Arguments.of("-- init\nBEGIN NULL; END;", 5, 0, "-- init\nBEGIN NULL; END;"),
            Arguments.of("update demo set x = 1;", 16, 17, "update demo set x = 1"),
            Arguments.of("DELETE FROM audit_log WHERE id = 99;;", 5, 2, "DELETE FROM audit_log WHERE id = 99"),
            Arguments.of("DELETE FROM staging", 0, 4, "DELETE FROM staging")
        );
    }

    @ParameterizedTest
    @MethodSource("foregroundExecuteOps")
    void malformedSqlRetainsValidationErrorAndSafeDiagnostics(String op) throws Exception {
        RecordingConnectionManager connections = new RecordingConnectionManager();
        Dispatcher dispatcher = new Dispatcher(connections, new CursorManager());
        try {
            for (boolean debug : List.of(false, true)) {
                for (Object sql : new Object[]{null, 7, true, List.of("secret-sql"),
                                               Map.of("password", "secret-sql")}) {
                    Response response = dispatcher.dispatch(request(833, op,
                        "conn-id", 7, "sql", sql, "fetch-size", 3,
                        "query-timeout-seconds", 5, "debug", debug));
                    assertFalse(response.ok);
                    assertEquals("Missing or non-string param: sql", response.error);
                    Map<String, Object> diag = diagMap(response);
                    assertEquals("protocol", diag.get("category"));
                    assertEquals("java.lang.IllegalArgumentException", diag.get("exception-class"));
                    Map<?, ?> context = (Map<?, ?>) diag.get("context");
                    assertEquals(Map.of("fetch-size", 3, "query-timeout-seconds", 5), context);
                    if (debug) {
                        assertEquals(context, ((Map<?, ?>) response.debug).get("request-context"));
                        assertTrue(((String) ((Map<?, ?>) response.debug).get("stack-trace"))
                            .contains("IllegalArgumentException: Missing or non-string param: sql"));
                    } else {
                        assertNull(response.debug);
                    }
                    assertFalse(Objects.toString(response.diag).contains("secret-sql"));
                    assertFalse(Objects.toString(response.debug).contains("secret-sql"));
                }
            }
            assertEquals(0, connections.primaryConnectionCalls,
                "malformed SQL must never reach JDBC");
            assertTrue(dispatcher.dispatch(request(834, "ping")).ok);
        } finally {
            dispatcher.shutdown();
        }
    }

    private static Stream<Arguments> invalidExecuteFetchSizeCases() {
        return Stream.of("execute", "execute-params")
            .flatMap(op -> invalidFetchSizeValues()
                .map(value -> Arguments.of(op, value)));
    }

    private static Stream<Arguments> queryTimeoutsEndedByCancel() {
        // Omitted keeps the agent's default limit; 0 waits without one.
        return Stream.of(Arguments.of((Object) null), Arguments.of(0));
    }

    private static Stream<String> foregroundExecuteOps() {
        return Stream.of("execute", "execute-params");
    }

    private static Stream<Arguments> foregroundPreflightFailures() {
        return foregroundExecuteOps().flatMap(op -> Stream.of(
            Arguments.of(op, null),
            Arguments.of(op, new SQLException("generic validation failure", "HY000")),
            Arguments.of(op, new RuntimeException(
                "wrapped validation failure", new SQLException("transport probe failed", "HY000")))
        ));
    }

    private static Stream<Arguments> invalidFetchSizes() {
        return invalidFetchSizeValues().map(Arguments::of);
    }

    private static Stream<Object> invalidFetchSizeValues() {
        return Stream.<Object>of("500", 1.5d, 0, -1, 10_001, null);
    }

    private static Stream<Object> nonExactIntegerParams() {
        return Stream.<Object>of(1.5d, 1.0d, 1.0f, Double.NaN,
            Double.POSITIVE_INFINITY, 2_147_483_648L, -2_147_483_649L,
            BigInteger.valueOf(2_147_483_648L), BigInteger.valueOf(-2_147_483_649L),
            BigDecimal.ONE, "7", true, List.of(7));
    }

    @ParameterizedTest
    @MethodSource("exactIntegerParams")
    void exactIntegersReachBothHandlerLanesAndOptionalTimeouts(Number value) throws Exception {
        int expected = value.intValue();
        List<Integer> calls = new ArrayList<>();
        ConnectionManager connections = new ConnectionManager() {
            @Override
            public void commit(int connId) {
                calls.add(connId);
            }

            @Override
            public Connection getMetadata(int connId) {
                calls.add(connId);
                return metadataConnectionWithSchemas(List.of("TYPE_CHECK"));
            }
        };
        Dispatcher dispatcher = new Dispatcher(connections, new CursorManager());
        try {
            for (String op : List.of("commit", "get-schemas")) {
                Response response = dispatcher.dispatch(request(827, op, "conn-id", value));
                assertTrue(response.ok, response.error);
                if (op.equals("get-schemas")) {
                    assertEquals(List.of("TYPE_CHECK"), resultMap(response).get("schemas"));
                }
            }
            assertEquals(List.of(expected, expected), calls);
        } finally {
            dispatcher.shutdown();
        }
        RecordingConnectionManager recorder = new RecordingConnectionManager();
        Response response = dispatch(recorder, 828, "connect",
            "url", "jdbc:test:types", "driver-class", DRIVER_CLASS,
            "connect-timeout-seconds", value);
        assertTrue(response.ok, response.error);
        assertEquals(expected, recorder.connectTimeoutSeconds);
    }

    private static Stream<Number> exactIntegerParams() {
        return Stream.of((byte) -128, (short) 32767, 0, 7, Integer.MIN_VALUE,
            Integer.MAX_VALUE, 7L, (long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE,
            BigInteger.valueOf(7), BigInteger.valueOf(Integer.MIN_VALUE),
            BigInteger.valueOf(Integer.MAX_VALUE));
    }

    @Test
    void requiredAndOptionalParamsPreserveMissingNullAndStringRules() throws Exception {
        for (boolean explicitNull : List.of(false, true)) {
            for (String op : List.of("commit", "get-schemas")) {
                Request req = request(829, op);
                if (explicitNull) {
                    req.params.put("conn-id", null);
                }
                Dispatcher dispatcher = new Dispatcher(new ConnectionManager(), new CursorManager());
                try {
                    Response response = dispatcher.dispatch(req);
                    assertFalse(response.ok);
                    assertEquals("Missing or non-integer param: conn-id", response.error);
                } finally {
                    dispatcher.shutdown();
                }
            }
            RecordingConnectionManager recorder = new RecordingConnectionManager();
            Response response = explicitNull
                ? dispatch(recorder, 830, "connect", "url", "jdbc:test:types",
                    "driver-class", DRIVER_CLASS, "connect-timeout-seconds", null)
                : dispatch(recorder, 830, "connect", "url", "jdbc:test:types",
                    "driver-class", DRIVER_CLASS);
            assertTrue(response.ok, response.error);
            assertNull(recorder.connectTimeoutSeconds);
        }
        for (Object value : new Object[]{null, 7, true, List.of("APP")}) {
            for (String op : List.of("set-current-schema", "get-tables")) {
                // Optional schema accepts null; its successful path is covered by metadata tests.
                if (op.equals("get-tables") && value == null) {
                    continue;
                }
                Response response = dispatch(new RecordingConnectionManager(), 831, op,
                    "conn-id", 7, "schema", value);
                assertFalse(response.ok);
                String prefix = op.equals("get-tables") ? "Non-string" : "Missing or non-string";
                assertEquals(prefix + " param: schema", response.error);
            }
        }
        Response missingSql = dispatch(new RecordingConnectionManager(), 832,
            "execute", "conn-id", 7);
        assertFalse(missingSql.ok);
        assertEquals("Missing or non-string param: sql", missingSql.error);
    }

    private static Response dispatch(RecordingConnectionManager connMgr, int id, String op,
                                     Object... params) throws Exception {
        return new Dispatcher(connMgr, new CursorManager()).dispatch(request(id, op, params));
    }

    private static Response dispatchOracle(OracleMetadataRecorder oracle, int id, String op,
                                           Object... params) throws Exception {
        RecordingConnectionManager connMgr = new RecordingConnectionManager();
        connMgr.connection = oracle.connection();
        return dispatch(connMgr, id, op, params);
    }

    private static Request request(int id, String op, Object... params) {
        if (params.length % 2 != 0) {
            throw new IllegalArgumentException("params must contain key/value pairs");
        }
        Request req = new Request();
        req.id = id;
        req.op = op;
        for (int i = 0; i < params.length; i += 2) {
            req.params.put((String) params[i], params[i + 1]);
        }
        return req;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> resultMap(Response response) {
        return (Map<String, Object>) response.result;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> diagMap(Response response) throws Exception {
        return (Map<String, Object>) response.getClass().getField("diag").get(response);
    }

    @SuppressWarnings("unchecked")
    private static <T> List<T> resultList(Response response, String key) {
        return (List<T>) resultMap(response).get(key);
    }

    private static ResultSetMetaData oneColumnMetadata(String name, String type) {
        return (ResultSetMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(), new Class<?>[]{ResultSetMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getColumnCount" -> 1;
                case "getColumnLabel" -> name;
                case "getColumnTypeName" -> type;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection connectionWithNoArgCall(String methodName, Runnable callback) {
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> {
                if (method.getName().equals(methodName)) {
                    callback.run();
                    return null;
                }
                if (method.getName().equals("unwrap")) {
                    return null;
                }
                if (method.getName().equals("isWrapperFor")) {
                    return false;
                }
                throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection connectionWithBooleanCall(String methodName, Consumer<Boolean> callback) {
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, args) -> {
                if (method.getName().equals(methodName)) {
                    callback.accept((Boolean) args[0]);
                    return null;
                }
                if (method.getName().equals("unwrap")) {
                    return null;
                }
                if (method.getName().equals("isWrapperFor")) {
                    return false;
                }
                throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection proxyConnection(RecordingStatementHandler stmt) {
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "isValid"         -> true;
                case "createStatement" -> stmt.proxy();
                case "getMetaData" -> new OracleMetadataRecorder().connection().getMetaData();
                case "unwrap"          -> null;
                case "isWrapperFor"    -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection metadataConnectionWithSchemas(List<String> schemas) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getSchemas" -> resultSet(List.of("TABLE_SCHEM"), schemas.stream()
                    .map(schema -> List.<Object>of(schema))
                    .toList());
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    private static Connection metadataConnection(
            AtomicInteger calls, SQLException failure, String schema) {
        Connection delegate = failure == null
            ? metadataConnectionWithSchemas(List.of(schema))
            : null;
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> {
                    calls.incrementAndGet();
                    if (failure != null) {
                        throw failure;
                    }
                    yield delegate.getMetaData();
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection blockingMetadataConnectionWithSchemas(
            List<String> schemas, CountDownLatch started, CountDownLatch release) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getSchemas" -> {
                    started.countDown();
                    assertTrue(release.await(2, TimeUnit.SECONDS));
                    yield resultSet(List.of("TABLE_SCHEM"), schemas.stream()
                        .map(schema -> List.<Object>of(schema))
                        .toList());
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    private static Connection metadataConnectionBlockingFirstCall(
            CountDownLatch firstStarted, CountDownLatch releaseFirst,
            CountDownLatch secondStarted) {
        AtomicInteger calls = new AtomicInteger();
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getSchemas" -> {
                    int call = calls.incrementAndGet();
                    if (call == 1) {
                        firstStarted.countDown();
                        assertTrue(releaseFirst.await(2, TimeUnit.SECONDS));
                    } else {
                        secondStarted.countDown();
                    }
                    yield resultSet(List.of("TABLE_SCHEM"), List.of(List.of("APP")));
                }
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return connectionWithMetadata(meta);
    }

    private static Connection oracleSchemaConnection(List<String> executedSql) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "Oracle";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Statement stmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "execute" -> {
                    executedSql.add((String) args[0]);
                    yield true;
                }
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "createStatement" -> stmt;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Connection failingOracleSchemaConnection(String token) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{DatabaseMetaData.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> "Oracle";
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        Statement stmt = (Statement) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Statement.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "execute" -> throw new SQLException("schema-switch-" + token);
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return (Connection) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (_proxy, method, _args) -> switch (method.getName()) {
                case "getMetaData" -> meta;
                case "createStatement" -> stmt;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static ResultSet resultSet(List<String> columns, List<List<Object>> rows) {
        final int[] index = {-1};
        final Object[] lastValue = {null};
        return (ResultSet) Proxy.newProxyInstance(
            DispatcherTest.class.getClassLoader(),
            new Class<?>[]{ResultSet.class},
            (_proxy, method, args) -> switch (method.getName()) {
                case "next" -> ++index[0] < rows.size();
                case "getString" -> {
                    Object value = rowCell(columns, rows.get(index[0]), args[0]);
                    lastValue[0] = value;
                    yield value == null ? null : value.toString();
                }
                case "getShort" -> {
                    Object value = rowCell(columns, rows.get(index[0]), args[0]);
                    lastValue[0] = value;
                    yield value == null ? (short) 0 : ((Number) value).shortValue();
                }
                case "getInt" -> {
                    Object value = rowCell(columns, rows.get(index[0]), args[0]);
                    lastValue[0] = value;
                    yield value == null ? 0 : ((Number) value).intValue();
                }
                case "getBoolean" -> {
                    Object value = rowCell(columns, rows.get(index[0]), args[0]);
                    lastValue[0] = value;
                    yield Boolean.TRUE.equals(value);
                }
                case "wasNull" -> lastValue[0] == null;
                case "close" -> null;
                case "unwrap" -> null;
                case "isWrapperFor" -> false;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    private static Object rowCell(List<String> columns, List<Object> row, Object key)
            throws SQLException {
        int col = key instanceof Integer n ? n - 1 : columns.indexOf((String) key);
        if (col < 0 || col >= row.size()) {
            throw new SQLException("Unknown column: " + key);
        }
        return row.get(col);
    }

    private static final class RecordingConnectionManager extends ConnectionManager {
        private int returnedConnId = 42;
        private String url;
        private String driverClass;
        private String user;
        private String password;
        private Map<String, String> props;
        private Integer connectTimeoutSeconds;
        private Integer networkTimeoutSeconds;
        private Integer validateAfterIdleSeconds;
        private boolean autoCommit = true;
        private Connection connection;
        private Connection metadataConnection;
        private List<Connection> metadataReplacements = List.of();
        private int metadataReconnects;
        private int metadataInvalidations;
        private boolean metadataInvalid;
        private SQLException connectFailure;
        private String sqlServerCatalog;
        private SQLException sqlServerCatalogFailure;
        private int currentSchemaFailureAtReconnect = -1;
        private SQLException currentSchemaFailure;
        private String currentSchema;
        private int primaryConnectionCalls;
        private int primaryValidationCalls;
        private int primaryValidationTimeoutSeconds;
        private boolean primaryValidationResult = true;
        private Throwable primaryValidationFailure;
        private volatile boolean disconnected;
        private int returnedSavepointId;
        private final List<Integer> rolledBackSavepointIds = new ArrayList<>();
        private final List<Integer> releasedSavepointIds = new ArrayList<>();

        @Override
        public int connect(String url, String user, String password, Map<String, String> props,
                           Integer connectTimeoutSeconds, Integer networkTimeoutSeconds,
                           Integer validateAfterIdleSeconds,
                           boolean autoCommit, String driverClass) throws SQLException {
            this.url = url;
            this.driverClass = driverClass;
            this.user = user;
            this.password = password;
            this.props = props;
            this.connectTimeoutSeconds = connectTimeoutSeconds;
            this.networkTimeoutSeconds = networkTimeoutSeconds;
            this.validateAfterIdleSeconds = validateAfterIdleSeconds;
            this.autoCommit = autoCommit;
            if (connectFailure != null) {
                throw connectFailure;
            }
            return returnedConnId;
        }

        @Override
        public Connection getPrimary(int connId) throws SQLException {
            assertEquals(7, connId);
            primaryConnectionCalls++;
            if (disconnected) {
                throw new SQLException("Unknown connection id: " + connId);
            }
            return connection;
        }

        @Override
        public boolean hasConnection(int connId) {
            assertEquals(7, connId);
            return !disconnected;
        }

        @Override
        public boolean validatePrimaryIfIdle(int connId, int timeoutSeconds)
                throws SQLException {
            assertEquals(7, connId);
            primaryValidationCalls++;
            primaryValidationTimeoutSeconds = timeoutSeconds;
            if (disconnected) {
                throw new SQLException("Unknown connection id: " + connId);
            }
            if (primaryValidationFailure instanceof SQLException sqlFailure) {
                throw sqlFailure;
            }
            if (primaryValidationFailure instanceof RuntimeException runtimeFailure) {
                throw runtimeFailure;
            }
            if (primaryValidationFailure instanceof Error error) {
                throw error;
            }
            return primaryValidationResult;
        }

        @Override
        public void markPrimaryUsed(int connId) {
            assertEquals(7, connId);
        }

        @Override
        public void commit(int connId) throws SQLException {
            getPrimary(connId).commit();
        }

        @Override
        public void rollback(int connId) throws SQLException {
            getPrimary(connId).rollback();
        }

        @Override
        public void setAutoCommit(int connId, boolean autoCommit) throws SQLException {
            getPrimary(connId).setAutoCommit(autoCommit);
        }

        @Override
        public int createSavepoint(int connId) {
            assertEquals(7, connId);
            return returnedSavepointId;
        }

        @Override
        public void rollbackSavepoint(int connId, int savepointId) {
            assertEquals(7, connId);
            rolledBackSavepointIds.add(savepointId);
        }

        @Override
        public void releaseSavepoint(int connId, int savepointId) {
            assertEquals(7, connId);
            releasedSavepointIds.add(savepointId);
        }

        @Override
        public Connection getMetadata(int connId) throws SQLException {
            assertEquals(7, connId);
            if (metadataInvalid) {
                throw new SQLException("Metadata connection is invalid");
            }
            return metadataConnection != null ? metadataConnection : connection;
        }

        private boolean bulkEligible;
        private Connection bulkConnection;
        private Connection bulkReplacement;
        private int bulkInvalidations;
        private boolean bulkRefused;
        private int bulkRefusals;
        private boolean removed;
        private final Set<CursorManager.Lane> idleDeadLanes = EnumSet.noneOf(CursorManager.Lane.class);
        private final List<CursorManager.Lane> usedLanes = new ArrayList<>();

        @Override
        public boolean idleSessionDead(int connId, CursorManager.Lane lane, int timeoutSeconds) {
            assertEquals(7, connId);
            return idleDeadLanes.remove(lane);
        }

        @Override
        public void markSessionUsed(int connId, CursorManager.Lane lane) {
            assertEquals(7, connId);
            usedLanes.add(lane);
        }

        @Override
        public boolean usesBulkSession(int connId) throws SQLException {
            assertEquals(7, connId);
            if (removed) {
                throw new SQLException("Unknown connection id: " + connId);
            }
            return bulkEligible;
        }

        @Override
        public boolean openBulkIfAbsent(int connId) throws SQLException {
            assertEquals(7, connId);
            if (bulkRefused) {
                bulkRefusals++;
                bulkEligible = false;
                throw new ConnectionManager.BulkSessionUnavailable(connId, new SQLException(
                    "ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit", "72000", 2391));
            }
            if (bulkConnection != null || bulkReplacement == null) {
                return false;
            }
            bulkConnection = bulkReplacement;
            bulkReplacement = null;
            return true;
        }

        @Override
        public boolean invalidateBulkIfInvalid(int connId, SQLException failure) {
            assertEquals(7, connId);
            if (bulkConnection == null || !ConnectionManager.isConnectionFailure(failure)) {
                return false;
            }
            invalidateBulk(connId);
            return true;
        }

        @Override
        public Connection getBulk(int connId) throws SQLException {
            assertEquals(7, connId);
            if (bulkConnection == null) {
                throw new SQLException("Bulk connection is not open for connection id: " + connId);
            }
            return bulkConnection;
        }

        @Override
        public void invalidateBulk(int connId) {
            assertEquals(7, connId);
            bulkInvalidations++;
            bulkConnection = null;
        }

        @Override
        public boolean reconnectMetadataIfInvalid(int connId, SQLException failure) {
            assertEquals(7, connId);
            if (metadataReconnects >= metadataReplacements.size()) {
                return false;
            }
            assertNotNull(failure);
            metadataConnection = metadataReplacements.get(metadataReconnects);
            metadataReconnects++;
            metadataInvalid = false;
            return true;
        }

        @Override
        public void invalidateMetadata(int connId) {
            assertEquals(7, connId);
            metadataInvalid = true;
            metadataInvalidations++;
        }

        @Override
        public void rememberCurrentSchema(int connId, String schema) {
            assertEquals(7, connId);
            currentSchema = schema;
        }

        @Override
        public String currentSchema(int connId) throws SQLException {
            assertEquals(7, connId);
            if (metadataReconnects == currentSchemaFailureAtReconnect
                && currentSchemaFailure != null) {
                throw currentSchemaFailure;
            }
            return currentSchema;
        }

        @Override
        public String sqlServerCatalog(int connId) throws SQLException {
            if (sqlServerCatalogFailure != null) {
                throw sqlServerCatalogFailure;
            }
            return sqlServerCatalog;
        }

        private boolean primaryClosed;

        @Override
        public boolean isPrimaryClosed(int connId) throws SQLException {
            return !disconnected && primaryClosed;
        }

        @Override
        public void disconnect(int connId) {
            assertEquals(7, connId);
            disconnected = true;
        }

        @Override
        public void poison(int connId) {
            assertEquals(7, connId);
            disconnected = true;
        }
    }

    private static final class RecordingStatementHandler {
        private int queryTimeoutSeconds;
        private SQLException queryTimeoutFailure;
        private SQLException executeFailure;
        private String executedSql;
        private int updateCount = 3;
        private SQLWarning warnings;
        private SQLException warningsFailure;
        private boolean closed;

        private Statement proxy() {
            return (Statement) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "setQueryTimeout" -> {
                        if (queryTimeoutFailure != null) throw queryTimeoutFailure;
                        queryTimeoutSeconds = (Integer) args[0];
                        yield null;
                    }
                    case "execute" -> {
                        executedSql = (String) args[0];
                        if (executeFailure != null) throw executeFailure;
                        yield false;
                    }
                    case "getWarnings" -> {
                        if (warningsFailure != null) throw warningsFailure;
                        yield warnings;
                    }
                    case "getUpdateCount" -> updateCount;
                    case "close" -> {
                        closed = true;
                        yield null;
                    }
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }
    }

    private static final class OracleMetadataRecorder {
        private String sql;
        private final List<String> sqlHistory = new ArrayList<>();
        private final List<String> params = new ArrayList<>();
        private int queryTimeoutSeconds;
        private int fetchSize;
        private boolean fetchSizeBeforeExecute;
        private final Map<String, List<Map<String, Object>>> rowsBySql = new HashMap<>();
        List<Map<String, Object>> resultRows = List.of(
            row("PARA_ID", "NUMBER", "N", 1),
            row("PARA_NAME", "VARCHAR2", "Y", 2)
        );

        private Connection connection() {
            DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "getDatabaseProductName" -> "Oracle";
                    case "getUserName" -> "zjsy";
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            return (Connection) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "prepareStatement" -> preparedStatement((String) _args[0]);
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private PreparedStatement preparedStatement(String sql) {
            this.sql = sql;
            this.sqlHistory.add(sql);
            this.params.clear();
            this.fetchSize = 0;
            this.fetchSizeBeforeExecute = false;
            final boolean[] executed = {false};
            return (PreparedStatement) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "setQueryTimeout" -> {
                        queryTimeoutSeconds = (Integer) args[0];
                        yield null;
                    }
                    case "setFetchSize" -> {
                        fetchSize = (Integer) args[0];
                        if (!executed[0]) {
                            fetchSizeBeforeExecute = true;
                        }
                        yield null;
                    }
                    case "setString" -> {
                        int idx = (Integer) args[0];
                        while (params.size() < idx) params.add(null);
                        params.set(idx - 1, (String) args[1]);
                        yield null;
                    }
                    case "executeQuery" -> {
                        executed[0] = true;
                        yield resultSet();
                    }
                    case "close" -> null;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private ResultSet resultSet() {
            List<Map<String, Object>> rows = rowsBySql.getOrDefault(lastSqlNormalized(), this.resultRows);
            List<String> columnLabels = resultSetColumnLabels(rows);
            return (ResultSet) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                new java.lang.reflect.InvocationHandler() {
                    int index = -1;
                    Object lastValue;
                    @Override
                    public Object invoke(Object _proxy, java.lang.reflect.Method method, Object[] _args) {
                        return switch (method.getName()) {
                            case "next" -> ++index < rows.size();
                            case "getString" -> {
                                if (_args[0] instanceof Integer col) {
                                    lastValue = resultSetValue(rows.get(index), columnLabels.get(col - 1));
                                    yield lastValue;
                                }
                                lastValue = rows.get(index).get((String) _args[0]);
                                yield lastValue;
                            }
                            case "getInt" -> rows.get(index).get((String) _args[0]);
                            case "getObject" -> {
                                if (_args[0] instanceof Integer col) {
                                    lastValue = resultSetValue(rows.get(index), columnLabels.get(col - 1));
                                    yield lastValue;
                                }
                                lastValue = rows.get(index).get((String) _args[0]);
                                yield lastValue;
                            }
                            case "wasNull" -> lastValue == null;
                            case "getMetaData" -> resultSetMetaData(columnLabels);
                            case "setFetchSize" -> null;
                            case "close" -> null;
                            case "unwrap" -> null;
                            case "isWrapperFor" -> false;
                            default -> throw new UnsupportedOperationException(method.getName());
                        };
                    }
                });
        }

        private ResultSetMetaData resultSetMetaData(List<String> columnLabels) {
            return (ResultSetMetaData) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{ResultSetMetaData.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "getColumnCount" -> columnLabels.size();
                    case "getColumnLabel" -> columnLabels.get(((Integer) args[0]) - 1);
                    case "getColumnTypeName" -> "VARCHAR";
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private List<String> resultSetColumnLabels(List<Map<String, Object>> rows) {
            if (rows.isEmpty()) return List.of();
            Map<String, Object> row = rows.get(0);
            if (row.containsKey("object_name")) return List.of("name", "type", "schema", "source_schema");
            return new ArrayList<>(row.keySet());
        }

        private Object resultSetValue(Map<String, Object> row, String label) {
            return switch (label) {
                case "name" -> row.get("object_name");
                case "type" -> row.get("object_type");
                case "schema" -> row.get("owner");
                case "source_schema" -> row.get("source_owner");
                default -> row.get(label);
            };
        }

        private Map<String, Object> row(String name, String type, String nullable, int position) {
            return row(name, type, nullable, null, position);
        }

        private Map<String, Object> row(String name, String type, String nullable,
                                        String defaultValue, int position) {
            Map<String, Object> row = new HashMap<>();
            row.put("column_name", name);
            row.put("data_type", type);
            row.put("nullable", nullable);
            row.put("data_default", defaultValue);
            row.put("column_id", position);
            return row;
        }

        private Map<String, Object> objectRow(String name, String type, String owner) {
            return objectRow(name, type, owner, owner);
        }

        private Map<String, Object> objectRow(String name, String type, String owner, String sourceOwner) {
            Map<String, Object> row = new HashMap<>();
            row.put("object_name", name);
            row.put("object_type", type);
            row.put("owner", owner);
            row.put("source_owner", sourceOwner);
            return row;
        }

        private Map<String, Object> synonymRow(String owner, String table) {
            Map<String, Object> row = new HashMap<>();
            row.put("table_owner", owner);
            row.put("table_name", table);
            return row;
        }

        private void setRowsForSql(String sql, List<Map<String, Object>> rows) {
            rowsBySql.put(normalizeSql(sql), rows);
        }

        private String lastSqlNormalized() {
            return normalizeSql(sql);
        }

        private List<String> executedSqlsNormalized() {
            return sqlHistory.stream().map(this::normalizeSql).toList();
        }

        private String normalizeSql(String sql) {
            return sql.stripIndent().trim().replace("\r\n", "\n");
        }
    }

    private static final class JdbcMetadataRecorder {
        private String lastMethod;
        private String lastCatalog;
        private String lastSchema;
        private String lastTable;
        private String lastPattern;
        List<Map<String, Object>> tableRows = List.of();
        List<Map<String, Object>> columnRows = List.of();

        private Connection connection(String productName) {
            DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "getDatabaseProductName" -> productName;
                    case "getTables" -> {
                        lastMethod = "getTables";
                        lastCatalog = (String) args[0];
                        lastSchema = (String) args[1];
                        lastPattern = (String) args[2];
                        yield metadataResultSet(
                            List.of("TABLE_NAME", "TABLE_TYPE", "TABLE_SCHEM", "TABLE_CAT", "REMARKS"),
                            tableRows
                        );
                    }
                    case "getColumns" -> {
                        lastMethod = "getColumns";
                        lastCatalog = (String) args[0];
                        lastSchema = (String) args[1];
                        lastTable = (String) args[2];
                        lastPattern = (String) args[3];
                        yield metadataResultSet(
                            List.of("COLUMN_NAME", "TYPE_NAME", "NULLABLE", "ORDINAL_POSITION",
                                    "COLUMN_DEF", "TABLE_CAT", "TABLE_SCHEM"),
                            columnRows
                        );
                    }
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
            return (Connection) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (_proxy, method, _args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private ResultSet metadataResultSet(List<String> columns, List<Map<String, Object>> rows) {
            final int[] index = {-1};
            final Object[] lastValue = {null};
            return (ResultSet) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "next" -> ++index[0] < rows.size();
                    case "getString" -> {
                        Object value = rows.get(index[0]).get((String) args[0]);
                        lastValue[0] = value;
                        yield value == null ? null : value.toString();
                    }
                    case "getInt" -> {
                        Object value = rows.get(index[0]).get((String) args[0]);
                        lastValue[0] = value;
                        yield value == null ? 0 : ((Number) value).intValue();
                    }
                    case "getObject" -> {
                        Object value = rows.get(index[0]).get((String) args[0]);
                        lastValue[0] = value;
                        yield value;
                    }
                    case "wasNull" -> lastValue[0] == null;
                    case "getMetaData" -> resultSetMetaData(columns);
                    case "close" -> null;
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private ResultSetMetaData resultSetMetaData(List<String> columns) {
            return (ResultSetMetaData) Proxy.newProxyInstance(
                DispatcherTest.class.getClassLoader(),
                new Class<?>[]{ResultSetMetaData.class},
                (_proxy, method, args) -> switch (method.getName()) {
                    case "getColumnCount" -> columns.size();
                    case "getColumnLabel" -> columns.get(((Integer) args[0]) - 1);
                    case "getColumnTypeName" -> "VARCHAR";
                    case "unwrap" -> null;
                    case "isWrapperFor" -> false;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private Map<String, Object> tableRow(String name, String type, String schema, String catalog) {
            return tableRow(name, type, schema, catalog, null);
        }

        private Map<String, Object> tableRow(String name, String type, String schema,
                                             String catalog, String remarks) {
            Map<String, Object> row = new HashMap<>();
            row.put("TABLE_NAME", name);
            row.put("TABLE_TYPE", type);
            row.put("TABLE_SCHEM", schema);
            row.put("TABLE_CAT", catalog);
            row.put("REMARKS", remarks);
            return row;
        }

        private Map<String, Object> columnRow(String name, String type, int nullable, int position) {
            return columnRow(name, type, nullable, position, null, null);
        }

        private Map<String, Object> columnRow(String name, String type, int nullable, int position,
                                              String catalog) {
            return columnRow(name, type, nullable, position, catalog, null);
        }

        private Map<String, Object> columnRow(String name, String type, int nullable, int position,
                                              String catalog, String schema) {
            return columnRow(name, type, nullable, position, null, catalog, schema);
        }

        private Map<String, Object> columnRow(String name, String type, int nullable, int position,
                                              String defaultValue, String catalog, String schema) {
            Map<String, Object> row = new HashMap<>();
            row.put("COLUMN_NAME", name);
            row.put("TYPE_NAME", type);
            row.put("NULLABLE", nullable);
            row.put("ORDINAL_POSITION", position);
            row.put("COLUMN_DEF", defaultValue);
            row.put("TABLE_CAT", catalog);
            row.put("TABLE_SCHEM", schema);
            return row;
        }
    }
}
