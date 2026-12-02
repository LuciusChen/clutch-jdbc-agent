package clutch.jdbc.handler;

import clutch.jdbc.model.Request;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static clutch.jdbc.JdbcSupport.entryMap;

final class DispatcherDiagnostics {

    /** Minimum secret value length for the conservative boundary-aware fallback. */
    private static final int MIN_SECRET_FALLBACK_LENGTH = 8;

    /**
     * Matches generic key=value or key: value fragments so the key can be
     * classified before redaction.
     */
    private static final Pattern STRUCTURED_ASSIGNMENT_PATTERN = Pattern.compile(
        "\\b([A-Za-z0-9_.-]+)(\\s*[=:]\\s*)([^&;,\\s]+)");

    private static final Pattern ORACLE_EMBEDDED_CREDENTIAL_PATTERN = Pattern.compile(
        "(?i)^(jdbc:oracle:[^:]+:)([^/@\\s]+)/([^@\\s]+)(@.*)$");

    private static final Pattern AUTHORITY_CREDENTIAL_PATTERN = Pattern.compile(
        "(://[^/?#@:\\s]+:)([^/?#@\\s]+)(@)");

    private static final Pattern URL_ASSIGNMENT_PATTERN = Pattern.compile(
        "([?&;:])([A-Za-z0-9_.-]+)(\\s*=\\s*)([^&;\\s]*)");

    private static final Set<String> SECRET_PARAM_SUFFIXES = Set.of(
        "password", "passwd", "pwd",
        "secret",
        "token", "accesstoken",
        "cookie",
        "authorization",
        "credential", "credentials");

    private final Set<String> metadataOps;
    private final ThreadLocal<String> generatedSqlContext;
    private final ThreadLocal<Boolean> executionNotStartedContext;

    private record RedactionContext(String rawUrl, String redactedUrl, List<String> secretValues) {
        String sanitize(String text) {
            if (text == null || text.isBlank()) {
                return text;
            }
            String sanitized = text;
            if (rawUrl != null) {
                sanitized = sanitized.replace(rawUrl, redactedUrl);
            }
            sanitized = redactStructuredSecretAssignments(sanitized);
            for (String secret : secretValues) {
                if (secret.length() >= MIN_SECRET_FALLBACK_LENGTH) {
                    sanitized = redactAtBoundaries(sanitized, secret);
                }
            }
            return sanitized;
        }
    }

    DispatcherDiagnostics(Set<String> metadataOps, ThreadLocal<String> generatedSqlContext,
                          ThreadLocal<Boolean> executionNotStartedContext) {
        this.metadataOps = metadataOps;
        this.generatedSqlContext = generatedSqlContext;
        this.executionNotStartedContext = executionNotStartedContext;
    }

    String requestErrorMessage(Request req, Exception e) {
        RedactionContext redaction = redactionContext(req);
        if ("connect".equals(req.op)) {
            return formatConnectException(redaction, e);
        }
        return throwableMessage(redaction, e);
    }

    String requestErrorCategory(Request req, Throwable throwable) {
        if (throwable instanceof IllegalArgumentException) {
            return "protocol";
        }
        if (metadataOps.contains(req.op)) {
            return "metadata";
        }
        return switch (req.op) {
            case "connect" -> "connect";
            case "execute", "execute-params" -> "query";
            case "fetch" -> "fetch";
            case "cancel" -> "cancel";
            case "commit", "rollback", "set-auto-commit",
                 "create-savepoint", "rollback-savepoint",
                 "release-savepoint" -> "transaction";
            default -> "internal";
        };
    }

    Map<String, Object> requestDiagnostics(Request req, String category,
                                           Throwable throwable, String rawMessage,
                                           Integer connId, boolean connectionInvalidated) {
        RedactionContext redaction = redactionContext(req);
        String raw = (rawMessage != null && !rawMessage.isBlank())
            ? rawMessage
            : throwableMessage(redaction, throwable);
        Map<String, Object> context = enrichedRequestContext(req, connId);
        List<Map<String, Object>> causeChain = diagnosticCauseChain(redaction, throwable);
        return entryMap(
            "category", category,
            "op", req.op,
            "request-id", req.id,
            "conn-id", connId,
            "exception-class", throwable != null ? throwable.getClass().getName() : null,
            "sql-state", sqlState(throwable),
            "vendor-code", vendorCode(throwable),
            "connection-invalidated", connectionInvalidated ? Boolean.TRUE : null,
            "execution-not-started",
                connectionInvalidated && Boolean.TRUE.equals(executionNotStartedContext.get())
                    ? Boolean.TRUE : null,
            "raw-message", raw,
            "cause-chain", causeChain.isEmpty() ? null : causeChain,
            "context", context.isEmpty() ? null : context);
    }

    Map<String, Object> requestDebugPayload(Request req, Throwable throwable, Integer connId) {
        if (!Boolean.TRUE.equals(req.params.get("debug"))) {
            return null;
        }
        Map<String, Object> requestContext = enrichedRequestContext(req, connId);
        return entryMap(
            "thread", Thread.currentThread().getName(),
            "request-context", requestContext.isEmpty() ? null : requestContext,
            "stack-trace", sanitizedStackTrace(redactionContext(req), throwable));
    }

    private String formatConnectException(RedactionContext redaction, Throwable throwable) {
        List<String> parts = new ArrayList<>();
        Throwable current = throwable;
        while (current != null && parts.size() < 4) {
            String rendered = renderConnectThrowable(redaction, current);
            if (!parts.contains(rendered)) {
                parts.add(rendered);
            }
            current = current.getCause();
        }
        return String.join(" <- ", parts);
    }

    private String renderConnectThrowable(RedactionContext redaction, Throwable throwable) {
        StringBuilder rendered = new StringBuilder(throwable.getClass().getSimpleName());
        if (throwable instanceof SQLException sqlException) {
            if (sqlException.getSQLState() != null && !sqlException.getSQLState().isBlank()) {
                rendered.append(" [SQLState=").append(sqlException.getSQLState()).append("]");
            }
            if (sqlException.getErrorCode() != 0) {
                rendered.append(" [ErrorCode=").append(sqlException.getErrorCode()).append("]");
            }
        }
        if (throwable.getMessage() != null && !throwable.getMessage().isBlank()) {
            rendered.append(": ").append(redaction.sanitize(throwable.getMessage()));
        }
        return rendered.toString();
    }

    private List<Map<String, Object>> diagnosticCauseChain(RedactionContext redaction,
                                                           Throwable throwable) {
        List<Map<String, Object>> causeChain = new ArrayList<>();
        Throwable current = throwable;
        while (current != null && causeChain.size() < 4) {
            causeChain.add(entryMap(
                "exception-class", current.getClass().getName(),
                "message", throwableMessage(redaction, current),
                "sql-state", sqlState(current),
                "vendor-code", vendorCode(current)));
            current = current.getCause();
        }
        return causeChain;
    }

    private Map<String, Object> enrichedRequestContext(Request req, Integer connId) {
        Map<String, Object> context = new LinkedHashMap<>(requestContext(req, connId));
        String generatedSql = generatedSqlContext.get();
        if (generatedSql != null) {
            context.put("generated-sql", generatedSql);
        }
        return context;
    }

    private Map<String, Object> requestContext(Request req, Integer connId) {
        if ("connect".equals(req.op)) {
            @SuppressWarnings("unchecked")
            Map<String, String> props = req.params.get("props") instanceof Map<?, ?> map
                ? (Map<String, String>) map : null;
            List<String> propertyKeys = null;
            if (props != null && !props.isEmpty()) {
                propertyKeys = new ArrayList<>(props.keySet());
                propertyKeys.sort(String::compareTo);
            }
            return entryMap(
                "redacted-url", redactJdbcUrl(req.stringOrNull("url")),
                "user", nonBlankString(req.stringOrNull("user")),
                "property-keys", propertyKeys,
                "connect-timeout-seconds", req.intOrNull("connect-timeout-seconds"),
                "network-timeout-seconds", req.intOrNull("network-timeout-seconds"));
        }
        if ("execute".equals(req.op) || "execute-params".equals(req.op)) {
            String sql = req.stringOrNull("sql");
            return entryMap(
                "sql-length", sql != null ? sql.length() : null,
                "fetch-size", req.intOrNull("fetch-size"),
                "query-timeout-seconds", req.intOrNull("query-timeout-seconds"));
        }
        if ("fetch".equals(req.op)) {
            return entryMap(
                "cursor-id", req.intOrNull("cursor-id"),
                "fetch-size", req.intOrNull("fetch-size"),
                "query-timeout-seconds", req.intOrNull("query-timeout-seconds"));
        }
        if ("cancel".equals(req.op)) {
            return entryMap("target-conn-id", connId != null ? connId : req.intOrNull("conn-id"));
        }
        if (metadataOps.contains(req.op)) {
            return entryMap(
                "catalog", nonBlankString(req.stringOrNull("catalog")),
                "schema", nonBlankString(req.stringOrNull("schema")),
                "table", nonBlankString(req.stringOrNull("table")),
                "name", nonBlankString(req.stringOrNull("name")),
                "type", nonBlankString(req.stringOrNull("type")),
                "prefix", nonBlankString(req.stringOrNull("prefix")),
                "identity", nonBlankString(req.stringOrNull("identity")));
        }
        return Map.of();
    }

    private RedactionContext redactionContext(Request req) {
        String url = nonBlankString(req.stringOrNull("url"));
        String redactedUrl = url != null ? redactJdbcUrl(url) : null;
        return new RedactionContext(url, redactedUrl, secretRequestValues(req, url));
    }

    private String throwableMessage(RedactionContext redaction, Throwable throwable) {
        if (throwable == null || throwable.getMessage() == null || throwable.getMessage().isBlank()) {
            return null;
        }
        return redaction.sanitize(throwable.getMessage());
    }

    private String sanitizedStackTrace(RedactionContext redaction, Throwable throwable) {
        if (throwable == null) {
            return null;
        }
        StringWriter writer = new StringWriter();
        throwable.printStackTrace(new PrintWriter(writer));
        return redaction.sanitize(writer.toString().strip());
    }

    private String sqlState(Throwable throwable) {
        if (throwable instanceof SQLException sqlException
            && sqlException.getSQLState() != null
            && !sqlException.getSQLState().isBlank()) {
            return sqlException.getSQLState();
        }
        return null;
    }

    private Integer vendorCode(Throwable throwable) {
        if (throwable instanceof SQLException sqlException && sqlException.getErrorCode() != 0) {
            return sqlException.getErrorCode();
        }
        return null;
    }

    private String nonBlankString(String value) {
        return (value == null || value.isBlank()) ? null : value;
    }

    private static String redactJdbcUrl(String url) {
        if (url == null) {
            return null;
        }
        Matcher assignments = URL_ASSIGNMENT_PATTERN.matcher(url);
        StringBuilder rendered = new StringBuilder();
        while (assignments.find()) {
            String replacement = assignments.group(0);
            if (isSecretParameterName(assignments.group(2))) {
                replacement = assignments.group(1) + assignments.group(2)
                    + assignments.group(3) + "<redacted>";
            }
            assignments.appendReplacement(rendered, Matcher.quoteReplacement(replacement));
        }
        assignments.appendTail(rendered);
        String redacted = AUTHORITY_CREDENTIAL_PATTERN.matcher(rendered.toString())
            .replaceAll("$1<redacted>$3");
        Matcher oracleCredentials = ORACLE_EMBEDDED_CREDENTIAL_PATTERN.matcher(redacted);
        if (oracleCredentials.matches()) {
            return oracleCredentials.group(1) + oracleCredentials.group(2)
                + "/<redacted>" + oracleCredentials.group(4);
        }
        return redacted;
    }

    private static String redactStructuredSecretAssignments(String text) {
        Matcher matcher = STRUCTURED_ASSIGNMENT_PATTERN.matcher(text);
        StringBuilder rendered = new StringBuilder();
        boolean changed = false;
        while (matcher.find()) {
            String key = matcher.group(1);
            String replacement = matcher.group(0);
            if (isSecretParameterName(key)) {
                replacement = key + matcher.group(2) + "<redacted>";
                changed = true;
            }
            matcher.appendReplacement(rendered, Matcher.quoteReplacement(replacement));
        }
        if (!changed) {
            return text;
        }
        matcher.appendTail(rendered);
        return rendered.toString();
    }

    private static String redactAtBoundaries(String text, String value) {
        int index = 0;
        StringBuilder result = null;
        while (index < text.length()) {
            int found = text.indexOf(value, index);
            if (found < 0) {
                break;
            }
            boolean leftOk = found == 0 || !isIdentifierChar(text.charAt(found - 1));
            int afterIndex = found + value.length();
            boolean rightOk = afterIndex >= text.length()
                || !isIdentifierChar(text.charAt(afterIndex));
            if (leftOk && rightOk) {
                if (result == null) {
                    result = new StringBuilder(text.length());
                    result.append(text, 0, found);
                } else {
                    result.append(text, index, found);
                }
                result.append("<redacted>");
                index = afterIndex;
            } else {
                index = found + 1;
            }
        }
        if (result == null) {
            return text;
        }
        result.append(text, index, text.length());
        return result.toString();
    }

    private static boolean isIdentifierChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '-';
    }

    private List<String> secretRequestValues(Request req, String url) {
        if (!"connect".equals(req.op)) {
            return List.of();
        }
        List<String> secrets = new ArrayList<>();
        String password = nonBlankString(req.stringOrNull("password"));
        if (password != null) {
            secrets.add(password);
        }
        if (url != null) {
            Matcher assignments = URL_ASSIGNMENT_PATTERN.matcher(url);
            while (assignments.find()) {
                String value = assignments.group(4);
                if (isSecretParameterName(assignments.group(2)) && !value.isBlank()) {
                    secrets.add(value);
                }
            }
            Matcher oracleCredentials = ORACLE_EMBEDDED_CREDENTIAL_PATTERN.matcher(url);
            if (oracleCredentials.matches()) {
                secrets.add(oracleCredentials.group(3));
            }
        }
        if (req.params.get("props") instanceof Map<?, ?> props) {
            for (Map.Entry<?, ?> entry : props.entrySet()) {
                if (entry.getKey() instanceof String key
                    && entry.getValue() instanceof String value
                    && isSecretParameterName(key)
                    && !value.isBlank()) {
                    secrets.add(value);
                }
            }
        }
        return secrets;
    }

    private static boolean isSecretParameterName(String key) {
        String normalized = key.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "");
        for (String suffix : SECRET_PARAM_SUFFIXES) {
            if (normalized.equals(suffix) || normalized.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }
}
