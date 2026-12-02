package clutch.jdbc.handler;

import clutch.jdbc.ConnectionManager;
import clutch.jdbc.CursorManager;
import clutch.jdbc.JdbcSupport;
import clutch.jdbc.model.Request;
import clutch.jdbc.model.Response;

import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static clutch.jdbc.JdbcSupport.entryMap;
import static clutch.jdbc.JdbcSupport.freeQuietly;
import static clutch.jdbc.JdbcSupport.isOracle;
import static clutch.jdbc.JdbcSupport.setFetchSizeQuietly;

final class MetadataOps {

    @FunctionalInterface
    private interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    @FunctionalInterface
    private interface RowConsumer {
        void accept(ResultSet rs) throws SQLException;
    }

    static final Set<String> SUPPORTED_OPS = Set.of(
        "get-schemas", "set-current-schema", "get-tables", "search-tables",
        "get-columns", "search-columns", "describe-source-columns", "get-primary-keys", "get-foreign-keys",
        "get-referencing-objects", "get-referencing-keys", "get-indexes",
        "get-index-columns",
        "get-sequences", "get-procedures", "get-functions",
        "get-procedure-params", "get-function-params", "get-object-source",
        "get-object-ddl", "get-triggers");

    private static final int ORACLE_TABLES_TIMEOUT_SECONDS   = 15;
    private static final int ORACLE_METADATA_TIMEOUT_SECONDS = 5;
    private static final int ORACLE_TABLES_FETCH_SIZE        = 1000;
    private static final int ORACLE_METADATA_FETCH_SIZE      = 500;
    private static final List<String> ORACLE_SYSTEM_OWNERS = List.of(
        "SYS", "SYSTEM", "XDB", "MDSYS", "CTXSYS", "LBACSYS", "OLAPSYS",
        "WMSYS", "DBSNMP", "APPQOSSYS", "AUDSYS", "DVSYS",
        "GSMADMIN_INTERNAL", "OJVMSYS", "OUTLN"
    );
    private static final String ORACLE_SYSTEM_OWNERS_SQL =
        ORACLE_SYSTEM_OWNERS.stream()
            .map(owner -> "'" + owner + "'")
            .collect(Collectors.joining(", "));

    private final ConnectionManager connMgr;
    private final CursorManager cursorMgr;
    private final ThreadLocal<String> generatedSqlContext;

    MetadataOps(ConnectionManager connMgr, CursorManager cursorMgr,
                ThreadLocal<String> generatedSqlContext) {
        this.connMgr = connMgr;
        this.cursorMgr = cursorMgr;
        this.generatedSqlContext = generatedSqlContext;
    }

    static boolean supports(String op) {
        return SUPPORTED_OPS.contains(op);
    }

    /**
     * Whether {@code req} runs on its connection's bulk session: a listing of
     * the whole schema rather than one named object, on a product that keeps
     * such a session so the listing cannot hold the metadata session for
     * seconds while an interactive lookup waits.  The dispatcher locks the
     * lane named here and passes it on, so nothing else may decide it.
     */
    boolean runsOnBulkSession(Request req) throws SQLException {
        boolean listing = switch (req.op) {
            case "get-tables", "get-sequences", "get-procedures", "get-functions" -> true;
            case "get-indexes", "get-triggers" -> req.getOptionalString("table") == null;
            default -> false;
        };
        return listing && connMgr.usesBulkSession(req.getInt("conn-id"));
    }

    /**
     * Return the session for {@code lane}, the lane the dispatcher locked: the
     * bulk session opened on first use with the current schema restored, or
     * the metadata session.
     */
    private Connection sessionFor(CursorManager.Lane lane, int connId) throws SQLException {
        if (lane != CursorManager.Lane.BULK) {
            return connMgr.getMetadata(connId);
        }
        if (connMgr.openBulkIfAbsent(connId)) {
            String schema = connMgr.currentSchema(connId);
            if (schema != null) {
                applyCurrentSchema(connMgr.getBulk(connId), schema);
            }
        }
        return connMgr.getBulk(connId);
    }

    /** Run {@code req} on the session of {@code lane}, which the dispatcher has locked. */
    Response dispatch(Request req, CursorManager.Lane lane) throws SQLException {
        return switch (req.op) {
            case "get-schemas" -> getSchemas(req);
            case "set-current-schema" -> setCurrentSchema(req);
            case "get-tables" -> getTables(req, lane);
            case "search-tables" -> searchTables(req);
            case "get-columns" -> getColumns(req);
            case "search-columns" -> searchColumns(req);
            case "describe-source-columns" -> describeSourceColumns(req);
            case "get-primary-keys" -> getPrimaryKeys(req);
            case "get-foreign-keys" -> getForeignKeys(req);
            case "get-referencing-objects" -> getReferencingObjects(req);
            case "get-referencing-keys" -> getReferencingKeys(req);
            case "get-indexes" -> getIndexes(req, lane);
            case "get-index-columns" -> getIndexColumns(req);
            case "get-sequences" -> getSequences(req, lane);
            case "get-procedures" -> getRoutines(req, lane, true);
            case "get-functions" -> getRoutines(req, lane, false);
            case "get-procedure-params" -> getRoutineParams(req, true);
            case "get-function-params" -> getRoutineParams(req, false);
            case "get-object-source" -> getObjectText(req, false);
            case "get-object-ddl" -> getObjectText(req, true);
            case "get-triggers" -> getTriggers(req, lane);
            default -> throw new IllegalArgumentException("Unknown metadata op: " + req.op);
        };
    }

    private Response describeSourceColumns(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        // Browse mode 2 preserves the view's columns when the projection reads a view.
        String sql = "SELECT source_column, error_number, error_message "
            + "FROM sys.dm_exec_describe_first_result_set(?, NULL, 2) "
            + "WHERE is_hidden = 0 OR error_number IS NOT NULL OR error_message IS NOT NULL "
            + "ORDER BY column_ordinal";
        List<String> names = new ArrayList<>();
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setNString(1, req.getString("projection"));
            try (ResultSet rows = stmt.executeQuery()) {
                while (rows.next()) {
                    String sourceColumn = rows.getString(1);
                    int errorNumber = rows.getInt(2);
                    boolean hasErrorNumber = !rows.wasNull();
                    String errorMessage = rows.getString(3);
                    if ((errorMessage != null && !errorMessage.isBlank()) || hasErrorNumber) {
                        throw new SQLException(
                            errorMessage != null && !errorMessage.isBlank() ? errorMessage
                                : "Could not describe source columns (SQL Server error " + errorNumber + ")",
                            null, hasErrorNumber ? errorNumber : 0);
                    }
                    names.add(sourceColumn);
                }
            }
        }
        return Response.ok(req.id, Map.of("columns", names));
    }

    void restoreCurrentSchema(int connId) throws SQLException {
        String schema = connMgr.currentSchema(connId);
        if (schema != null) {
            applyCurrentSchema(connMgr.getMetadata(connId), schema);
        }
    }

    private Response getSchemas(Request req) throws SQLException {
        DatabaseMetaData meta = connMgr.getMetadata(req.getInt("conn-id")).getMetaData();
        List<String> schemas = new ArrayList<>();
        try (ResultSet rs = meta.getSchemas()) {
            while (rs.next()) {
                schemas.add(rs.getString("TABLE_SCHEM"));
            }
        }
        return Response.ok(req.id, Map.of("schemas", schemas));
    }

    private Response setCurrentSchema(Request req) throws SQLException {
        int connId = req.getInt("conn-id");
        String schema = req.getString("schema");
        Connection primary = connMgr.getPrimary(connId);
        Connection metadata = connMgr.getMetadata(connId);
        applyCurrentSchema(primary, schema);
        if (metadata != primary) {
            applyCurrentSchema(metadata, schema);
        }
        // The next listing reopens the bulk session with the remembered schema;
        // cursors still paging a listing of the old schema go with it.
        cursorMgr.closeForLane(connId, CursorManager.Lane.BULK);
        connMgr.invalidateBulk(connId);
        connMgr.rememberCurrentSchema(connId, schema);
        return Response.ok(req.id, Map.of("conn-id", connId, "schema", schema));
    }

    private Response getTables(Request req, CursorManager.Lane lane) throws SQLException {
        int connId = req.getInt("conn-id");
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        Connection conn = sessionFor(lane, connId);
        return isOracle(conn)
            ? oracleTablesCursor(req.id, connId, conn, schema, lane)
            : jdbcTablesOneBatch(req.id, conn, catalog, schema);
    }

    private Response oracleTablesCursor(int reqId, int connId, Connection conn, String schema,
                                        CursorManager.Lane lane)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String sql = os.useUserTables() ? """
                SELECT object_name AS name, object_type AS type, owner AS schema, source_owner AS source_schema
                FROM (
                  SELECT object_name, object_type, owner, source_owner, source_rank,
                         ROW_NUMBER() OVER (PARTITION BY object_name ORDER BY source_rank) AS rn
                  FROM (
                    SELECT table_name AS object_name, 'TABLE' AS object_type, ? AS owner, ? AS source_owner, 0 AS source_rank
                    FROM user_tables
                    UNION ALL
                    SELECT view_name AS object_name, 'VIEW' AS object_type, ? AS owner, ? AS source_owner, 0 AS source_rank
                    FROM user_views
                    UNION ALL
                    SELECT synonym_name AS object_name, 'SYNONYM' AS object_type, table_owner AS owner, ? AS source_owner, 1 AS source_rank
                    FROM user_synonyms
                    UNION ALL
                    SELECT table_name AS object_name, 'TABLE' AS object_type, owner, owner AS source_owner, 2 AS source_rank
                    FROM all_tables
                    WHERE owner NOT IN (%s)
                      AND owner <> ?
                    UNION ALL
                    SELECT view_name AS object_name, 'VIEW' AS object_type, owner, owner AS source_owner, 2 AS source_rank
                    FROM all_views
                    WHERE owner NOT IN (%s)
                      AND owner <> ?
                  )
                )
                WHERE rn = 1
                ORDER BY name
                """.formatted(ORACLE_SYSTEM_OWNERS_SQL, ORACLE_SYSTEM_OWNERS_SQL) : """
                SELECT table_name AS name, 'TABLE' AS type, owner AS schema, owner AS source_schema
                FROM all_tables
                WHERE owner = ?
                UNION ALL
                SELECT view_name AS name, 'VIEW' AS type, owner AS schema, owner AS source_schema
                FROM all_views
                WHERE owner = ?
                ORDER BY name
                """;
        PreparedStatement ps = prepareTrackedStatement(conn, sql);
        Integer cursorId = null;
        try {
            ps.setQueryTimeout(ORACLE_TABLES_TIMEOUT_SECONDS);
            setFetchSizeQuietly(ps, ORACLE_TABLES_FETCH_SIZE);
            int ownerBinds = os.useUserTables() ? 7 : 2;
            for (int i = 1; i <= ownerBinds; i++) {
                ps.setString(i, os.owner());
            }
            ResultSet rs = ps.executeQuery();
            setFetchSizeQuietly(rs, ORACLE_TABLES_FETCH_SIZE);
            cursorId = lane == CursorManager.Lane.BULK
                ? cursorMgr.registerBulk(connId, ps, rs)
                : cursorMgr.registerMetadata(connId, ps, rs);
            CursorManager.FetchResult first = cursorMgr.fetch(cursorId, ORACLE_TABLES_FETCH_SIZE);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("cursor-id", first.done() ? null : cursorId);
            result.put("columns", List.of("name", "type", "schema", "source_schema"));
            result.put("rows", first.rows());
            result.put("done", first.done());
            return Response.ok(reqId, result);
        } catch (SQLException | RuntimeException e) {
            if (cursorId == null) {
                JdbcSupport.closeQuietly(ps, null, null);
            } else {
                cursorMgr.close(cursorId);
            }
            throw e;
        }
    }

    private Response jdbcTablesOneBatch(int reqId, Connection conn, String catalog, String schema)
            throws SQLException {
        String[] types = {"TABLE", "VIEW"};
        DatabaseMetaData meta = conn.getMetaData();
        List<List<Object>> rows = new ArrayList<>();
        try (ResultSet rs = meta.getTables(catalog, schema, "%", types)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                    continue;
                }
                String tableSchema = Objects.toString(rs.getString("TABLE_SCHEM"), "");
                List<Object> row = new ArrayList<>(5);
                row.add(rs.getString("TABLE_NAME"));
                row.add(rs.getString("TABLE_TYPE"));
                row.add(tableSchema);
                row.add(tableSchema);
                row.add(tableComment(rs));
                rows.add(row);
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("cursor-id", null);
        result.put("columns", List.of("name", "type", "schema", "source_schema", "comment"));
        result.put("rows", rows);
        result.put("done", true);
        return Response.ok(reqId, result);
    }

    private Response getColumns(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        List<Map<String, Object>> cols = isOracle(conn)
            ? getOracleColumns(conn, OracleSchema.of(currentOracleUser(conn), schema),
                table, oraclePrefixPattern(null))
            : getJdbcMetadataColumns(conn, catalog, schema, table, null);
        return Response.ok(req.id, Map.of("columns", cols));
    }

    private Response searchTables(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String prefix = Objects.toString(req.params.get("prefix"), "");
        String table = req.getOptionalString("table");
        List<Map<String, Object>> tables = isOracle(conn)
            ? searchOracleTables(conn, schema, prefix, table)
            : searchJdbcMetadataTables(conn, catalog, schema, prefix);
        return Response.ok(req.id, Map.of("tables", tables));
    }

    private List<Map<String, Object>> searchJdbcMetadataTables(Connection conn, String catalog,
                                                               String schema, String prefix)
            throws SQLException {
        String[] types = {"TABLE", "VIEW", "SYNONYM"};
        String pattern = (prefix == null || prefix.isBlank()) ? "%" : prefix + "%";
        DatabaseMetaData meta = conn.getMetaData();
        List<Map<String, Object>> tables = new ArrayList<>();
        try (ResultSet rs = meta.getTables(catalog, schema, pattern, types)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                    continue;
                }
                String tableSchema = Objects.toString(rs.getString("TABLE_SCHEM"), "");
                tables.add(entryMap(
                    "name", rs.getString("TABLE_NAME"),
                    "type", rs.getString("TABLE_TYPE"),
                    "schema", tableSchema,
                    "source-schema", tableSchema,
                    "comment", tableComment(rs)
                ));
            }
        }
        return tables;
    }

    private List<Map<String, Object>> searchOracleTables(Connection conn, String schema, String prefix,
                                                          String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String owner = os.owner();
        String pattern = oraclePrefixPattern(prefix);
        String sql;
        String[] params;
        if (table != null) {
            sql = os.useUserTables() ? """
                SELECT table_name AS object_name, 'TABLE' AS object_type, ? AS owner, NULL AS source_owner
                FROM user_tables WHERE table_name = ?
                """ : """
                SELECT table_name AS object_name, 'TABLE' AS object_type, owner, owner AS source_owner
                FROM all_tables WHERE owner = ? AND table_name = ?
                """;
            params = new String[]{owner, table};
        } else if (os.useUserTables()) {
            sql = """
                SELECT object_name, object_type, owner, source_owner, source_rank
                FROM (
                  SELECT table_name AS object_name, 'TABLE' AS object_type, ? AS owner, ? AS source_owner, 0 AS source_rank
                  FROM user_tables
                  WHERE table_name LIKE ?
                  UNION ALL
                  SELECT view_name AS object_name, 'VIEW' AS object_type, ? AS owner, ? AS source_owner, 0 AS source_rank
                  FROM user_views
                  WHERE view_name LIKE ?
                  UNION ALL
                  SELECT synonym_name AS object_name, 'SYNONYM' AS object_type, table_owner AS owner, ? AS source_owner, 1 AS source_rank
                  FROM user_synonyms
                  WHERE synonym_name LIKE ?
                  UNION ALL
                  SELECT table_name AS object_name, 'TABLE' AS object_type, owner, owner AS source_owner, 2 AS source_rank
                  FROM all_tables
                  WHERE owner NOT IN (%s)
                    AND owner <> ?
                    AND table_name LIKE ?
                  UNION ALL
                  SELECT view_name AS object_name, 'VIEW' AS object_type, owner, owner AS source_owner, 2 AS source_rank
                  FROM all_views
                  WHERE owner NOT IN (%s)
                    AND owner <> ?
                    AND view_name LIKE ?
                  UNION ALL
                  SELECT synonym_name AS object_name, 'PUBLIC SYNONYM' AS object_type, table_owner AS owner, 'PUBLIC' AS source_owner, 3 AS source_rank
                  FROM all_synonyms
                  WHERE owner = 'PUBLIC' AND synonym_name LIKE ?
                )
                ORDER BY source_rank, object_name
                """.formatted(ORACLE_SYSTEM_OWNERS_SQL, ORACLE_SYSTEM_OWNERS_SQL);
            params = new String[]{
                owner, owner, pattern,
                owner, owner, pattern,
                owner, pattern,
                owner, pattern,
                owner, pattern,
                pattern
            };
        } else {
            sql = """
                SELECT object_name, object_type, owner, owner AS source_owner
                FROM (
                  SELECT table_name AS object_name, 'TABLE' AS object_type, owner, 0 AS source_rank
                  FROM all_tables
                  WHERE owner = ? AND table_name LIKE ?
                  UNION ALL
                  SELECT view_name AS object_name, 'VIEW' AS object_type, owner, 0 AS source_rank
                  FROM all_views
                  WHERE owner = ? AND view_name LIKE ?
                  UNION ALL
                  SELECT synonym_name AS object_name, 'SYNONYM' AS object_type, owner, 1 AS source_rank
                  FROM all_synonyms
                  WHERE owner = ? AND synonym_name LIKE ?
                  UNION ALL
                  SELECT synonym_name AS object_name, 'SYNONYM' AS object_type, owner, 2 AS source_rank
                  FROM all_synonyms
                  WHERE owner = 'PUBLIC' AND synonym_name LIKE ?
                )
                ORDER BY object_name, source_rank
                """;
            params = new String[]{
                owner, pattern,
                owner, pattern,
                owner, pattern,
                pattern
            };
        }
        LinkedHashMap<String, Map<String, Object>> tablesByName = new LinkedHashMap<>();
        forEachOracleRow(conn, sql, rs -> {
            String name = rs.getString("object_name");
            if (!tablesByName.containsKey(name)) {
                String rowOwner = Objects.toString(rs.getString("owner"), "");
                String sourceOwner = Objects.toString(rs.getString("source_owner"), rowOwner);
                tablesByName.put(name, Map.of(
                    "name", name,
                    "type", rs.getString("object_type"),
                    "schema", rowOwner,
                    "source-schema", sourceOwner));
            }
        }, params);
        return new ArrayList<>(tablesByName.values());
    }

    private Response searchColumns(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        String prefix = Objects.toString(req.params.get("prefix"), "");
        List<Map<String, Object>> cols = isOracle(conn)
            ? searchOracleColumns(conn, schema, table, prefix)
            : getJdbcMetadataColumns(conn, catalog, schema, table, prefix);
        return Response.ok(req.id, Map.of("columns", cols));
    }

    private List<Map<String, Object>> searchOracleColumns(Connection conn, String schema,
                                                          String table, String prefix)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String columnPattern = oraclePrefixPattern(prefix);
        List<Map<String, Object>> cols = getOracleColumns(conn, os, table, columnPattern);
        if (!cols.isEmpty() || !os.useUserTables()) {
            return cols;
        }
        OracleObject target = resolveOracleSynonym(conn, table);
        if (target != null) {
            cols = getOracleColumnsByOwner(conn, target.owner(), target.name(), columnPattern);
            if (!cols.isEmpty()) {
                return cols;
            }
        }
        return searchOracleAccessibleColumns(conn, table, columnPattern);
    }

    private List<Map<String, Object>> getJdbcMetadataColumns(Connection conn, String catalog, String schema,
                                                             String table, String prefix)
            throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String pattern = (prefix == null || prefix.isBlank()) ? "%" : prefix + "%";
        List<Map<String, Object>> cols = new ArrayList<>();
        try (ResultSet rs = meta.getColumns(catalog, schema, table, pattern)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                    continue;
                }
                cols.add(columnMap(
                    rs.getString("COLUMN_NAME"),
                    rs.getString("TYPE_NAME"),
                    rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls,
                    rs.getString("COLUMN_DEF"),
                    rs.getInt("ORDINAL_POSITION")));
            }
        }
        return cols;
    }

    private List<Map<String, Object>> getOracleColumns(Connection conn, OracleSchema os,
                                                       String table, String columnPattern)
            throws SQLException {
        if (os.useUserTables()) {
            return queryOracleList(conn, """
                SELECT column_name, data_type, nullable, data_default, column_id
                FROM user_tab_columns
                WHERE table_name = ?
                  AND column_name LIKE ?
                ORDER BY column_id
                """, this::oracleColumnRow, upper(table), columnPattern);
        }
        return getOracleColumnsByOwner(conn, os.owner(), table, columnPattern);
    }

    private List<Map<String, Object>> getOracleColumnsByOwner(Connection conn, String owner,
                                                              String table, String columnPattern)
            throws SQLException {
        return queryOracleList(conn, """
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM all_tab_columns
            WHERE owner = ?
              AND table_name = ?
              AND column_name LIKE ?
            ORDER BY column_id
            """, this::oracleColumnRow, upper(owner), upper(table), columnPattern);
    }

    private List<Map<String, Object>> searchOracleAccessibleColumns(Connection conn, String table,
                                                                    String columnPattern)
            throws SQLException {
        LinkedHashMap<String, Map<String, Object>> colsByName = new LinkedHashMap<>();
        forEachOracleRow(conn, """
            SELECT column_name, data_type, nullable, data_default, column_id
            FROM all_tab_columns
            WHERE table_name = ?
              AND column_name LIKE ?
            ORDER BY owner, column_id
            """, rs -> {
            String name = rs.getString("column_name");
            if (!colsByName.containsKey(name)) {
                colsByName.put(name, columnMap(
                    name,
                    rs.getString("data_type"),
                    !"N".equalsIgnoreCase(rs.getString("nullable")),
                    rs.getString("data_default"),
                    rs.getInt("column_id")));
            }
        }, upper(table), columnPattern);
        return new ArrayList<>(colsByName.values());
    }

    private OracleObject resolveOracleSynonym(Connection conn, String name) throws SQLException {
        String upperName = upper(name);
        List<OracleObject> targets = queryOracleList(conn, """
            SELECT table_owner, table_name
            FROM user_synonyms
            WHERE synonym_name = ?
            UNION ALL
            SELECT table_owner, table_name
            FROM all_synonyms
            WHERE owner = 'PUBLIC'
              AND synonym_name = ?
            """, rs -> new OracleObject(rs.getString("table_owner"), rs.getString("table_name")),
            upperName, upperName);
        return targets.isEmpty() ? null : targets.get(0);
    }

    private Map<String, Object> oracleColumnRow(ResultSet rs) throws SQLException {
        return columnMap(
            rs.getString("column_name"),
            rs.getString("data_type"),
            !"N".equalsIgnoreCase(rs.getString("nullable")),
            rs.getString("data_default"),
            rs.getInt("column_id"));
    }

    private Map<String, Object> columnMap(String name, String type, boolean nullable,
                                          String defaultValue, int position) {
        return entryMap(
            "name", name,
            "type", type,
            "nullable", nullable,
            "position", position,
            "default", defaultValue);
    }

    private Response getPrimaryKeys(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        List<String> pks = isOracle(conn)
            ? getOraclePrimaryKeys(conn, schema, table)
            : getJdbcMetadataPrimaryKeys(conn, catalog, schema, table);
        return Response.ok(req.id, Map.of("primary-keys", pks));
    }

    private List<String> getJdbcMetadataPrimaryKeys(Connection conn, String catalog,
                                                    String schema, String table)
            throws SQLException {
        record PkColumn(short keySeq, int order, String columnName) {}
        List<PkColumn> rows = new ArrayList<>();
        int order = 0;
        try (ResultSet rs = conn.getMetaData().getPrimaryKeys(catalog, schema, table)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                    continue;
                }
                short keySeq = optionalShortColumn(rs, "KEY_SEQ", Short.MAX_VALUE);
                rows.add(new PkColumn(keySeq, order++, rs.getString("COLUMN_NAME")));
            }
        }
        rows.sort(Comparator.comparingInt(PkColumn::keySeq).thenComparingInt(PkColumn::order));
        return rows.stream().map(PkColumn::columnName).toList();
    }

    private List<String> getOraclePrimaryKeys(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT ucc.column_name
            FROM user_constraints uc
            JOIN user_cons_columns ucc ON uc.constraint_name = ucc.constraint_name
            WHERE uc.constraint_type = 'P'
              AND uc.table_name = ?
            ORDER BY ucc.position
            """, """
            SELECT acc.column_name
            FROM all_constraints ac
            JOIN all_cons_columns acc ON ac.constraint_name = acc.constraint_name
                                     AND ac.owner = acc.owner
            WHERE ac.constraint_type = 'P'
              AND ac.owner = ?
              AND ac.table_name = ?
            ORDER BY acc.position
            """, rs -> rs.getString("column_name"), upper(table));
    }

    private Response getForeignKeys(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        List<Map<String, Object>> fks = isOracle(conn)
            ? getOracleForeignKeys(conn, schema, table)
            : getJdbcMetadataForeignKeys(conn, catalog, schema, table);
        return Response.ok(req.id, Map.of("foreign-keys", fks));
    }

    /**
     * Orders key columns so that the columns of one key come together, in
     * key order.  JDBC orders imported keys by the referenced table and
     * position, which interleaves two keys that reference the same table.
     */
    private static final Comparator<KeyColumn> KEY_ORDER =
        Comparator.comparing(KeyColumn::table)
            .thenComparing(KeyColumn::name, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparingInt(KeyColumn::position);

    /** One column of a key, with the table it groups by and its fields. */
    private record KeyColumn(String table, String name, int position, Map<String, Object> fields) {
        static KeyColumn of(String schema, String table, String name, int position,
                            Map<String, Object> fields) {
            if (name != null) {
                fields.put("fk-name", name);
            }
            return new KeyColumn(schema + "\u0000" + table, name, position, fields);
        }
    }

    private static List<Map<String, Object>> inKeyOrder(List<KeyColumn> columns) {
        return columns.stream().sorted(KEY_ORDER).map(KeyColumn::fields).toList();
    }

    private List<Map<String, Object>> getJdbcMetadataForeignKeys(Connection conn, String catalog,
                                                                 String schema, String table)
            throws SQLException {
        List<KeyColumn> columns = new ArrayList<>();
        try (ResultSet rs = conn.getMetaData().getImportedKeys(catalog, schema, table)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "FKTABLE_CAT", "FKTABLE_SCHEM")) {
                    continue;
                }
                String pkSchema = Objects.toString(rs.getString("PKTABLE_SCHEM"), "");
                Map<String, Object> fk = new LinkedHashMap<>();
                fk.put("fk-column", rs.getString("FKCOLUMN_NAME"));
                fk.put("pk-table", rs.getString("PKTABLE_NAME"));
                fk.put("pk-schema", pkSchema);
                fk.put("pk-column", rs.getString("PKCOLUMN_NAME"));
                columns.add(KeyColumn.of(pkSchema, rs.getString("PKTABLE_NAME"),
                                         rs.getString("FK_NAME"), rs.getInt("KEY_SEQ"), fk));
            }
        }
        return inKeyOrder(columns);
    }

    private Response getReferencingKeys(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        List<Map<String, Object>> keys = isOracle(conn)
            ? getOracleReferencingKeys(conn, schema, table)
            : getJdbcMetadataReferencingKeys(conn, catalog, schema, table);
        return Response.ok(req.id, Map.of("keys", keys));
    }

    private List<Map<String, Object>> getJdbcMetadataReferencingKeys(Connection conn, String catalog,
                                                                     String schema, String table)
            throws SQLException {
        List<KeyColumn> columns = new ArrayList<>();
        try (ResultSet rs = conn.getMetaData().getExportedKeys(catalog, schema, table)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "PKTABLE_CAT", "PKTABLE_SCHEM")) {
                    continue;
                }
                String fkSchema = Objects.toString(rs.getString("FKTABLE_SCHEM"), "");
                Map<String, Object> key = new LinkedHashMap<>();
                key.put("fk-table", rs.getString("FKTABLE_NAME"));
                key.put("fk-schema", fkSchema);
                key.put("fk-column", rs.getString("FKCOLUMN_NAME"));
                key.put("pk-column", rs.getString("PKCOLUMN_NAME"));
                columns.add(KeyColumn.of(fkSchema, rs.getString("FKTABLE_NAME"),
                                         rs.getString("FK_NAME"), rs.getInt("KEY_SEQ"), key));
            }
        }
        return inKeyOrder(columns);
    }

    private Response getReferencingObjects(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getString("table");
        List<Map<String, Object>> objects = isOracle(conn)
            ? getOracleReferencingObjects(conn, schema, table)
            : getJdbcMetadataReferencingObjects(conn, catalog, schema, table);
        return Response.ok(req.id, Map.of("objects", objects));
    }

    private List<Map<String, Object>> getJdbcMetadataReferencingObjects(Connection conn, String catalog,
                                                                        String schema, String table)
            throws SQLException {
        List<Map<String, Object>> objects = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        try (ResultSet rs = conn.getMetaData().getExportedKeys(catalog, schema, table)) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, "PKTABLE_CAT", "PKTABLE_SCHEM")) {
                    continue;
                }
                String name = rs.getString("FKTABLE_NAME");
                String fkSchema = Objects.toString(rs.getString("FKTABLE_SCHEM"), "");
                if (name == null || !seen.add(fkSchema + "\u0000" + name)) {
                    continue;
                }
                objects.add(Map.of("name", name, "schema", fkSchema));
            }
        }
        return objects;
    }

    private List<Map<String, Object>> getOracleForeignKeys(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT ucc.column_name AS fk_column,
                   rucc.table_name AS pk_table,
                   rucc.owner AS pk_schema,
                   rucc.column_name AS pk_column,
                   uc.constraint_name AS fk_name
            FROM user_constraints uc
            JOIN user_cons_columns ucc ON uc.constraint_name = ucc.constraint_name
            JOIN all_cons_columns rucc ON uc.r_constraint_name = rucc.constraint_name
                                      AND uc.r_owner = rucc.owner
                                      AND ucc.position = rucc.position
            WHERE uc.constraint_type = 'R'
              AND uc.table_name = ?
            ORDER BY uc.constraint_name, ucc.position
            """, """
            SELECT acc.column_name AS fk_column,
                   rucc.table_name AS pk_table,
                   rucc.owner AS pk_schema,
                   rucc.column_name AS pk_column,
                   ac.constraint_name AS fk_name
            FROM all_constraints ac
            JOIN all_cons_columns acc ON ac.constraint_name = acc.constraint_name
                                     AND ac.owner = acc.owner
            JOIN all_cons_columns rucc ON ac.r_constraint_name = rucc.constraint_name
                                      AND ac.r_owner = rucc.owner
                                      AND acc.position = rucc.position
            WHERE ac.constraint_type = 'R'
              AND ac.owner = ?
              AND ac.table_name = ?
            ORDER BY ac.constraint_name, acc.position
            """, rs -> Map.of(
                "fk-column", rs.getString("fk_column"),
                "pk-table", rs.getString("pk_table"),
                "pk-schema", Objects.toString(rs.getString("pk_schema"), ""),
                "pk-column", rs.getString("pk_column"),
                "fk-name", rs.getString("fk_name")
            ), upper(table));
    }

    private List<Map<String, Object>> getOracleReferencingKeys(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracleList(conn, """
            SELECT ac.table_name AS fk_table,
                   ac.owner AS fk_schema,
                   acc.column_name AS fk_column,
                   ucc.column_name AS pk_column,
                   ac.constraint_name AS fk_name
            FROM all_constraints uc
            JOIN all_constraints ac ON ac.r_constraint_name = uc.constraint_name
                                   AND ac.r_owner = uc.owner
            JOIN all_cons_columns acc ON acc.owner = ac.owner
                                     AND acc.constraint_name = ac.constraint_name
            JOIN all_cons_columns ucc ON ucc.owner = uc.owner
                                     AND ucc.constraint_name = uc.constraint_name
                                     AND ucc.position = acc.position
            WHERE uc.owner = ?
              AND uc.constraint_type IN ('P', 'U')
              AND uc.table_name = ?
              AND ac.constraint_type = 'R'
            ORDER BY ac.owner, ac.table_name, ac.constraint_name, acc.position
            """, rs -> Map.of(
                "fk-table", rs.getString("fk_table"),
                "fk-schema", Objects.toString(rs.getString("fk_schema"), ""),
                "fk-column", rs.getString("fk_column"),
                "pk-column", rs.getString("pk_column"),
                "fk-name", rs.getString("fk_name")
            ), os.owner(), table);
    }

    private List<Map<String, Object>> getOracleReferencingObjects(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String upperTable = upper(table);
        String sql = os.useUserTables() ? """
            SELECT DISTINCT ac.table_name AS name,
                            USER AS schema
            FROM user_constraints uc
            JOIN user_constraints ac
              ON ac.r_constraint_name = uc.constraint_name
            WHERE uc.constraint_type IN ('P', 'U')
              AND uc.table_name = ?
              AND ac.constraint_type = 'R'
            ORDER BY ac.table_name
            """ : """
            SELECT DISTINCT ac.table_name AS name,
                            ac.owner AS schema
            FROM all_constraints uc
            JOIN all_constraints ac
              ON ac.r_constraint_name = uc.constraint_name
             AND ac.r_owner = uc.owner
            WHERE uc.owner = ?
              AND uc.constraint_type IN ('P', 'U')
              AND uc.table_name = ?
              AND ac.owner = ?
              AND ac.constraint_type = 'R'
            ORDER BY ac.owner, ac.table_name
            """;
        String[] params = os.useUserTables()
            ? new String[]{upperTable}
            : new String[]{os.owner(), upperTable, os.owner()};
        return queryOracleList(conn, sql, rs -> Map.of(
            "name", rs.getString("name"),
            "schema", Objects.toString(rs.getString("schema"), "")
        ), params);
    }

    private Response getIndexes(Request req, CursorManager.Lane lane) throws SQLException {
        Connection conn = sessionFor(lane, req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String table = req.getOptionalString("table");
        List<Map<String, Object>> indexes = isOracle(conn)
            ? getOracleIndexes(conn, schema, table)
            : getJdbcIndexes(conn, catalog, schema, table);
        return Response.ok(req.id, Map.of("indexes", indexes));
    }

    private boolean matchesRequestedCatalog(Connection conn, ResultSet rs, String requestedCatalog,
                                            String primaryColumnLabel, String fallbackColumnLabel)
            throws SQLException {
        if (requestedCatalog == null || requestedCatalog.isBlank()) {
            return true;
        }
        String actualCatalog = Objects.toString(optionalStringColumn(rs, primaryColumnLabel), "");
        if (actualCatalog.isBlank()) {
            actualCatalog = Objects.toString(optionalStringColumn(rs, fallbackColumnLabel), "");
        }
        if (!actualCatalog.isBlank()) {
            return actualCatalog.equalsIgnoreCase(requestedCatalog);
        }
        // Only treat unattributed rows (null TABLE_CAT and TABLE_SCHEM) as belonging
        // to the requested catalog when the connection's own default catalog matches
        // it (for example SQLite's "main" database); unknown catalogs stay empty.
        String fallbackCatalog = implicitMetadataCatalog(conn);
        return fallbackCatalog != null && fallbackCatalog.equalsIgnoreCase(requestedCatalog);
    }

    private String implicitMetadataCatalog(Connection conn) {
        try {
            String currentCatalog = conn.getCatalog();
            if (currentCatalog != null && !currentCatalog.isBlank()) {
                return currentCatalog;
            }
        } catch (SQLException | RuntimeException ignored) {
            // Fall through to product-specific default below.
        }
        try {
            String product = conn.getMetaData().getDatabaseProductName();
            if (product != null && product.toLowerCase(Locale.ROOT).contains("sqlite")) {
                return "main";
            }
        } catch (SQLException | RuntimeException ignored) {
            // No known default catalog.
        }
        return null;
    }

    private String tableComment(ResultSet rs) throws SQLException {
        String comment = rs.getString("REMARKS");
        return comment == null || comment.isBlank() ? null : comment;
    }

    private List<Map<String, Object>> getOracleIndexes(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String tableName = upper(table);
        return queryOracle(conn, os, """
            SELECT index_name, table_name, uniqueness
            FROM user_indexes
            WHERE index_type IN ('NORMAL', 'BITMAP', 'FUNCTION-BASED NORMAL')
              AND (? IS NULL OR table_name = ?)
            ORDER BY table_name, index_name
            """, """
            SELECT index_name, table_name, uniqueness, owner
            FROM all_indexes
            WHERE owner = ?
              AND index_type IN ('NORMAL', 'BITMAP', 'FUNCTION-BASED NORMAL')
              AND (? IS NULL OR table_name = ?)
            ORDER BY table_name, index_name
            """, rs -> entryMap(
                "name", rs.getString("index_name"),
                "type", "INDEX",
                "schema", os.owner(),
                "source-schema", os.owner(),
                "table", rs.getString("table_name"),
                "unique", "UNIQUE".equalsIgnoreCase(rs.getString("uniqueness"))
            ), tableName, tableName);
    }

    private List<Map<String, Object>> getJdbcIndexes(Connection conn, String catalog,
                                                     String schema, String table)
            throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        List<Map<String, Object>> indexes = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        List<String> tables;
        if (table != null) {
            tables = List.of(table);
        } else {
            tables = new ArrayList<>();
            try (ResultSet rs = meta.getTables(catalog, schema, "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                        continue;
                    }
                    if ("TABLE".equalsIgnoreCase(Objects.toString(rs.getString("TABLE_TYPE"), ""))) {
                        tables.add(Objects.toString(rs.getString("TABLE_NAME"), ""));
                    }
                }
            }
        }
        for (String tableName : tables) {
            try (ResultSet rs = meta.getIndexInfo(catalog, schema, tableName, false, true)) {
                while (rs.next()) {
                    if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                        continue;
                    }
                    short type = rs.getShort("TYPE");
                    String indexName = rs.getString("INDEX_NAME");
                    if (type == DatabaseMetaData.tableIndexStatistic || indexName == null) {
                        continue;
                    }
                    String tableSchema = optionalStringColumn(rs, "TABLE_SCHEM");
                    String effectiveSchema = (tableSchema != null && !tableSchema.isBlank())
                        ? tableSchema : schema;
                    String key = Objects.toString(effectiveSchema, "") + "\u0000"
                        + tableName + "\u0000" + indexName;
                    if (seen.add(key)) {
                        indexes.add(entryMap(
                            "name", indexName,
                            "type", "INDEX",
                            "schema", effectiveSchema,
                            "source-schema", effectiveSchema,
                            "table", rs.getString("TABLE_NAME"),
                            "unique", !rs.getBoolean("NON_UNIQUE")
                        ));
                    }
                }
            }
        }
        return indexes;
    }

    private Response getIndexColumns(Request req) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String index = req.getString("index");
        String table = req.getOptionalString("table");
        List<Map<String, Object>> columns = isOracle(conn)
            ? getOracleIndexColumns(conn, schema, index)
            : getJdbcIndexColumns(conn, catalog, schema, index, table);
        return Response.ok(req.id, Map.of("columns", columns));
    }

    private List<Map<String, Object>> getOracleIndexColumns(Connection conn, String schema, String index)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT column_name, column_position, descend
            FROM user_ind_columns
            WHERE index_name = ?
            ORDER BY column_position
            """, """
            SELECT column_name, column_position, descend
            FROM all_ind_columns
            WHERE index_owner = ?
              AND index_name = ?
            ORDER BY column_position
            """, rs -> entryMap(
                "name", rs.getString("column_name"),
                "position", rs.getInt("column_position"),
                "descend", rs.getString("descend")
            ), upper(index));
    }

    private List<Map<String, Object>> getJdbcIndexColumns(Connection conn, String catalog, String schema,
                                                          String index, String table)
            throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        List<Map<String, Object>> columns = new ArrayList<>();
        List<String> tables = table == null
            ? getJdbcIndexes(conn, catalog, schema, null).stream()
                .filter(entry -> index.equalsIgnoreCase(Objects.toString(entry.get("name"), "")))
                .map(entry -> Objects.toString(entry.get("table"), ""))
                .filter(name -> !name.isBlank())
                .distinct()
                .toList()
            : List.of(table);
        for (String tableName : tables) {
            try (ResultSet rs = meta.getIndexInfo(catalog, schema, tableName, false, true)) {
                while (rs.next()) {
                    if (!matchesRequestedCatalog(conn, rs, catalog, "TABLE_CAT", "TABLE_SCHEM")) {
                        continue;
                    }
                    short type = rs.getShort("TYPE");
                    String indexName = rs.getString("INDEX_NAME");
                    if (type == DatabaseMetaData.tableIndexStatistic
                        || indexName == null
                        || !index.equalsIgnoreCase(indexName)) {
                        continue;
                    }
                    columns.add(entryMap(
                        "name", rs.getString("COLUMN_NAME"),
                        "position", rs.getInt("ORDINAL_POSITION"),
                        "descend", "D".equals(rs.getString("ASC_OR_DESC")) ? "DESC" : "ASC"
                    ));
                }
            }
        }
        columns.sort(Comparator.comparingInt(col -> ((Number) col.get("position")).intValue()));
        return columns;
    }

    private Response getSequences(Request req, CursorManager.Lane lane) throws SQLException {
        Connection conn = sessionFor(lane, req.getInt("conn-id"));
        String schema = req.getOptionalString("schema");
        List<Map<String, Object>> sequences = isOracle(conn)
            ? getOracleSequences(conn, schema)
            : getDialectSequences(conn, schema);
        return Response.ok(req.id, Map.of("sequences", sequences));
    }

    private List<Map<String, Object>> getOracleSequences(Connection conn, String schema)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT sequence_name, min_value, max_value, increment_by, last_number
            FROM user_sequences
            ORDER BY sequence_name
            """, """
            SELECT sequence_name, min_value, max_value, increment_by, last_number
            FROM all_sequences
            WHERE sequence_owner = ?
            ORDER BY sequence_name
            """, rs -> entryMap(
                "name", rs.getString("sequence_name"),
                "type", "SEQUENCE",
                "schema", os.owner(),
                "source-schema", os.owner(),
                "min", rs.getObject("min_value"),
                "max", rs.getObject("max_value"),
                "increment", rs.getObject("increment_by"),
                "last", rs.getObject("last_number")
            ));
    }

    private List<Map<String, Object>> getDialectSequences(Connection conn, String schema)
            throws SQLException {
        if (!productNameLower(conn).contains("postgres")) {
            return List.of();
        }
        boolean hasSchema = schema != null && !schema.isBlank();
        String sql = """
            SELECT sequencename, min_value, max_value, increment_by, last_value
            FROM pg_sequences
            WHERE schemaname = %s
            ORDER BY sequencename
            """.formatted(hasSchema ? "?" : "current_schema()");
        try (PreparedStatement ps = prepareTrackedStatement(conn, sql)) {
            ps.setQueryTimeout(ORACLE_METADATA_TIMEOUT_SECONDS);
            return queryList(ps, rs -> entryMap(
                "name", rs.getString("sequencename"),
                "type", "SEQUENCE",
                "schema", schema,
                "source-schema", schema,
                "min", rs.getObject("min_value"),
                "max", rs.getObject("max_value"),
                "increment", rs.getObject("increment_by"),
                "last", rs.getObject("last_value")
            ), hasSchema ? new String[]{schema} : new String[0]);
        }
    }

    private Response getRoutines(Request req, CursorManager.Lane lane, boolean procedures)
            throws SQLException {
        Connection conn = sessionFor(lane, req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        List<Map<String, Object>> routines = isOracle(conn)
            ? getOracleRoutines(conn, schema, procedures ? "PROCEDURE" : "FUNCTION")
            : getJdbcRoutines(conn, catalog, schema, procedures);
        return Response.ok(req.id, Map.of(procedures ? "procedures" : "functions", routines));
    }

    private List<Map<String, Object>> getOracleRoutines(Connection conn, String schema, String type)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT object_name, status
            FROM user_objects
            WHERE object_type = ?
            ORDER BY object_name
            """, """
            SELECT object_name, status
            FROM all_objects
            WHERE owner = ?
              AND object_type = ?
            ORDER BY object_name
            """, rs -> entryMap(
                "name", rs.getString("object_name"),
                "type", type,
                "schema", os.owner(),
                "source-schema", os.owner(),
                "status", rs.getString("status")
            ), type);
    }

    private List<Map<String, Object>> getJdbcRoutines(Connection conn, String catalog,
                                                      String schema, boolean procedures)
            throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        List<Map<String, Object>> routines = new ArrayList<>();
        String catCol = procedures ? "PROCEDURE_CAT" : "FUNCTION_CAT";
        String schemCol = procedures ? "PROCEDURE_SCHEM" : "FUNCTION_SCHEM";
        try (ResultSet rs = procedures
                ? meta.getProcedures(catalog, schema, "%")
                : meta.getFunctions(catalog, schema, "%")) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, catCol, schemCol)) {
                    continue;
                }
                String name = rs.getString(procedures ? "PROCEDURE_NAME" : "FUNCTION_NAME");
                String specificName = rs.getString("SPECIFIC_NAME");
                String rowSchema = optionalStringColumn(rs, schemCol);
                String effectiveSchema = (rowSchema != null && !rowSchema.isBlank())
                    ? rowSchema : Objects.toString(schema, "");
                routines.add(entryMap(
                    "name", name,
                    "type", procedures ? "PROCEDURE" : "FUNCTION",
                    "schema", effectiveSchema,
                    "source-schema", effectiveSchema,
                    "identity", specificName == null ? null : "SPECIFIC_NAME:" + specificName
                ));
            }
        }
        return routines;
    }

    private Response getRoutineParams(Request req, boolean procedure) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String catalog = req.getOptionalString("catalog");
        String schema = req.getOptionalString("schema");
        String name = req.getString("name");
        String identity = req.getOptionalString("identity");
        List<Map<String, Object>> params = isOracle(conn)
            ? getOracleRoutineParams(conn, schema, name)
            : getJdbcRoutineParams(conn, catalog, schema, name, identity, procedure);
        return Response.ok(req.id, Map.of("params", params));
    }

    private List<Map<String, Object>> getOracleRoutineParams(Connection conn, String schema, String name)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        return queryOracle(conn, os, """
            SELECT argument_name, data_type, in_out, position
            FROM user_arguments
            WHERE object_name = ?
              AND package_name IS NULL
            ORDER BY position
            """, """
            SELECT argument_name, data_type, in_out, position
            FROM all_arguments
            WHERE owner = ?
              AND object_name = ?
              AND package_name IS NULL
            ORDER BY position
            """, rs -> {
                int position = rs.getInt("position");
                return entryMap(
                    "name", rs.getString("argument_name"),
                    "type", rs.getString("data_type"),
                    "mode", position == 0 ? "RETURN" : rs.getString("in_out"),
                    "position", position
                );
            }, upper(name));
    }

    private List<Map<String, Object>> getJdbcRoutineParams(Connection conn, String catalog,
                                                           String schema, String name,
                                                           String identity, boolean procedures)
            throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        List<Map<String, Object>> params = new ArrayList<>();
        String specificName = stripPrefix(identity, "SPECIFIC_NAME:");
        String catCol = procedures ? "PROCEDURE_CAT" : "FUNCTION_CAT";
        String schemCol = procedures ? "PROCEDURE_SCHEM" : "FUNCTION_SCHEM";
        try (ResultSet rs = procedures
                ? meta.getProcedureColumns(catalog, schema, name, "%")
                : meta.getFunctionColumns(catalog, schema, name, "%")) {
            while (rs.next()) {
                if (!matchesRequestedCatalog(conn, rs, catalog, catCol, schemCol)) {
                    continue;
                }
                if (specificName != null
                    && !specificName.equals(Objects.toString(rs.getString("SPECIFIC_NAME"), ""))) {
                    continue;
                }
                int columnType = rs.getInt("COLUMN_TYPE");
                params.add(entryMap(
                    "name", rs.getString("COLUMN_NAME"),
                    "type", rs.getString("TYPE_NAME"),
                    "mode", routinesColumnMode(columnType, procedures),
                    "position", rs.getInt("ORDINAL_POSITION")
                ));
            }
        }
        return params;
    }

    private Response getObjectText(Request req, boolean ddl) throws SQLException {
        Connection conn = connMgr.getMetadata(req.getInt("conn-id"));
        String schema = req.getOptionalString("schema");
        String name = req.getString("name");
        String type = req.getString("type");
        String identity = req.getOptionalString("identity");
        String text;
        if (isOracle(conn)) {
            text = ddl
                ? getOracleObjectDdl(conn, schema, name, type)
                : getOracleObjectSource(conn, schema, name, type);
        } else {
            text = ddl
                ? getDialectObjectDdl(conn, schema, name, type, identity)
                : getDialectObjectSource(conn, schema, name, type, identity);
        }
        return Response.ok(req.id, entryMap(ddl ? "ddl" : "source", text));
    }

    private String getOracleObjectSource(Connection conn, String schema, String name, String type)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        List<String> lines = queryOracle(conn, os, """
            SELECT text
            FROM user_source
            WHERE name = ? AND type = ?
            ORDER BY line
            """, """
            SELECT text
            FROM all_source
            WHERE owner = ? AND name = ? AND type = ?
            ORDER BY line
            """, rs -> Objects.toString(rs.getString("text"), ""), upper(name), upper(type));
        String joined = String.join("", lines);
        return joined.isEmpty() ? null : joined;
    }

    private String getOracleObjectDdl(Connection conn, String schema, String name, String type)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String sql = "SELECT DBMS_METADATA.GET_DDL(?, ?, ?) FROM DUAL";
        try (PreparedStatement ps = prepareOracleStatement(conn, sql)) {
            bindStrings(ps, upper(type), upper(name), os.owner());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? readLargeText(rs, 1) : null;
            }
        }
    }

    private String getDialectObjectSource(Connection conn, String schema, String name,
                                          String type, String identity)
            throws SQLException {
        if (!productNameLower(conn).contains("postgres")) {
            return null;
        }
        String oid = stripPrefix(identity, "OID:");
        if (oid == null) {
            return null;
        }
        String sql = switch (upper(type)) {
            case "PROCEDURE", "FUNCTION" -> "SELECT pg_get_functiondef(?::oid)";
            case "TRIGGER" -> "SELECT pg_get_triggerdef(?::oid, true)";
            default -> null;
        };
        if (sql == null) {
            return null;
        }
        return querySingleString(conn, sql, oid);
    }

    private String getDialectObjectDdl(Connection conn, String schema, String name,
                                       String type, String identity)
            throws SQLException {
        if (!productNameLower(conn).contains("postgres")) {
            return null;
        }
        String effectiveSchema = (schema == null || schema.isBlank()) ? null : schema;
        return switch (upper(type)) {
            case "INDEX" -> querySingleString(
                conn,
                "SELECT pg_get_indexdef(i.oid) " +
                    "FROM pg_class i JOIN pg_namespace n ON n.oid = i.relnamespace " +
                    "WHERE i.relkind = 'i' AND i.relname = ? AND n.nspname = COALESCE(?, current_schema())",
                name, effectiveSchema);
            case "VIEW" -> querySingleString(
                conn,
                "SELECT format('CREATE OR REPLACE VIEW %I.%I AS', schemaname, viewname) || E'\\n' || definition " +
                    "FROM pg_catalog.pg_views WHERE viewname = ? AND schemaname = COALESCE(?, current_schema())",
                name, effectiveSchema);
            case "SEQUENCE" -> querySingleString(
                conn,
                "SELECT format('CREATE SEQUENCE %I.%I INCREMENT BY %s MINVALUE %s MAXVALUE %s START WITH %s;', " +
                    "schemaname, sequencename, increment_by, min_value, max_value, start_value) " +
                    "FROM pg_sequences WHERE sequencename = ? AND schemaname = COALESCE(?, current_schema())",
                name, effectiveSchema);
            case "TRIGGER" -> getDialectObjectSource(conn, schema, name, type, identity);
            default -> null;
        };
    }

    private String querySingleString(Connection conn, String sql, String... params) throws SQLException {
        try (PreparedStatement ps = prepareTrackedStatement(conn, sql)) {
            bindStrings(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private String readLargeText(ResultSet rs, int column) throws SQLException {
        Clob clob = rs.getClob(column);
        if (clob != null) {
            try (java.io.Reader reader = clob.getCharacterStream()) {
                StringBuilder text = new StringBuilder();
                char[] buffer = new char[4096];
                int n;
                while ((n = reader.read(buffer)) != -1) {
                    text.append(buffer, 0, n);
                }
                return text.toString();
            } catch (java.io.IOException e) {
                throw new SQLException("Failed reading CLOB", e);
            } finally {
                freeQuietly(clob);
            }
        }
        return rs.getString(column);
    }

    private Response getTriggers(Request req, CursorManager.Lane lane) throws SQLException {
        Connection conn = sessionFor(lane, req.getInt("conn-id"));
        String schema = req.getOptionalString("schema");
        String table = req.getOptionalString("table");
        List<Map<String, Object>> triggers = isOracle(conn)
            ? getOracleTriggers(conn, schema, table)
            : getDialectTriggers(conn, schema, table);
        return Response.ok(req.id, Map.of("triggers", triggers));
    }

    private List<Map<String, Object>> getOracleTriggers(Connection conn, String schema, String table)
            throws SQLException {
        OracleSchema os = OracleSchema.of(currentOracleUser(conn), schema);
        String tableName = upper(table);
        return queryOracle(conn, os, """
            SELECT trigger_name, table_name, triggering_event, trigger_type, status
            FROM user_triggers
            WHERE (? IS NULL OR table_name = ?)
            ORDER BY table_name, trigger_name
            """, """
            SELECT trigger_name, table_name, triggering_event, trigger_type, status
            FROM all_triggers
            WHERE owner = ?
              AND (? IS NULL OR table_name = ?)
            ORDER BY table_name, trigger_name
            """, rs -> entryMap(
                "name", rs.getString("trigger_name"),
                "type", "TRIGGER",
                "schema", os.owner(),
                "source-schema", os.owner(),
                "table", rs.getString("table_name"),
                "event", rs.getString("triggering_event"),
                "timing", rs.getString("trigger_type"),
                "status", rs.getString("status")
            ), tableName, tableName);
    }

    private List<Map<String, Object>> getDialectTriggers(Connection conn, String schema, String table)
            throws SQLException {
        String product = productNameLower(conn);
        if (product.contains("postgres")) {
            return getPostgresTriggers(conn, schema, table);
        }
        if (product.contains("mysql")) {
            return getMySqlTriggers(conn, schema, table);
        }
        return List.of();
    }

    private List<Map<String, Object>> getPostgresTriggers(Connection conn, String schema, String table)
            throws SQLException {
        boolean hasSchema = schema != null && !schema.isBlank();
        String sql = """
            SELECT t.trigger_name, t.event_object_table, t.event_manipulation,
                   t.action_timing, pg_t.oid
            FROM information_schema.triggers t
            JOIN pg_class c ON c.relname = t.event_object_table
            JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = t.event_object_schema
            JOIN pg_trigger pg_t ON pg_t.tgrelid = c.oid
                                AND pg_t.tgname = t.trigger_name
            WHERE t.trigger_schema = %s
              AND NOT pg_t.tgisinternal
              AND (? IS NULL OR t.event_object_table = ?)
            ORDER BY t.event_object_table, t.trigger_name
            """.formatted(hasSchema ? "?" : "current_schema()");
        Map<String, Map<String, Object>> grouped = new LinkedHashMap<>();
        try (PreparedStatement ps = prepareTrackedStatement(conn, sql)) {
            bindStrings(ps, hasSchema
                ? new String[]{schema, table, table}
                : new String[]{table, table});
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String key = rs.getString("trigger_name") + "\u0000" + rs.getString("event_object_table");
                    Map<String, Object> trigger = grouped.get(key);
                    if (trigger == null) {
                        trigger = entryMap(
                            "name", rs.getString("trigger_name"),
                            "type", "TRIGGER",
                            "schema", schema,
                            "source-schema", schema,
                            "table", rs.getString("event_object_table"),
                            "timing", rs.getString("action_timing"),
                            "status", "ENABLED",
                            "identity", "OID:" + rs.getLong("oid"),
                            "event", rs.getString("event_manipulation")
                        );
                        grouped.put(key, trigger);
                    }
                    String existing = Objects.toString(trigger.get("event"), "");
                    String event = rs.getString("event_manipulation");
                    if (!existing.contains(event)) {
                        trigger.put("event", existing.isBlank() ? event : existing + " OR " + event);
                    }
                }
            }
        }
        return new ArrayList<>(grouped.values());
    }

    private List<Map<String, Object>> getMySqlTriggers(Connection conn, String schema, String table)
            throws SQLException {
        String sql = """
            SELECT TRIGGER_NAME, EVENT_OBJECT_TABLE, EVENT_MANIPULATION, ACTION_TIMING
            FROM INFORMATION_SCHEMA.TRIGGERS
            WHERE TRIGGER_SCHEMA = DATABASE()
              AND (? IS NULL OR EVENT_OBJECT_TABLE = ?)
            ORDER BY EVENT_OBJECT_TABLE, TRIGGER_NAME
            """;
        try (PreparedStatement ps = prepareTrackedStatement(conn, sql)) {
            return queryList(ps, rs -> entryMap(
                "name", rs.getString("TRIGGER_NAME"),
                "type", "TRIGGER",
                "schema", schema,
                "source-schema", schema,
                "table", rs.getString("EVENT_OBJECT_TABLE"),
                "event", rs.getString("EVENT_MANIPULATION"),
                "timing", rs.getString("ACTION_TIMING"),
                "status", "ENABLED"
            ), table, table);
        }
    }

    // -------------------------------------------------------------------------
    // Query and Oracle helpers
    // -------------------------------------------------------------------------

    private <T> List<T> queryOracle(Connection conn, OracleSchema os,
                                    String userSql, String allSql,
                                    RowMapper<T> mapper, String... args)
            throws SQLException {
        if (os.useUserTables()) {
            return queryOracleList(conn, userSql, mapper, args);
        }
        String[] params = new String[args.length + 1];
        params[0] = os.owner();
        System.arraycopy(args, 0, params, 1, args.length);
        return queryOracleList(conn, allSql, mapper, params);
    }

    private void forEachOracleRow(Connection conn, String sql,
                                  RowConsumer consumer, String... params)
            throws SQLException {
        try (PreparedStatement ps = prepareOracleStatement(conn, sql)) {
            bindStrings(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    consumer.accept(rs);
                }
            }
        }
    }

    private <T> List<T> queryOracleList(Connection conn, String sql,
                                        RowMapper<T> mapper, String... params)
            throws SQLException {
        try (PreparedStatement ps = prepareOracleStatement(conn, sql)) {
            return queryList(ps, mapper, params);
        }
    }

    private static <T> List<T> queryList(PreparedStatement ps, RowMapper<T> mapper,
                                         String... params) throws SQLException {
        bindStrings(ps, params);
        List<T> rows = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                rows.add(mapper.map(rs));
            }
        }
        return rows;
    }

    private static void bindStrings(PreparedStatement ps, String... params) throws SQLException {
        for (int i = 0; i < params.length; i++) {
            ps.setString(i + 1, params[i]);
        }
    }

    private static String upper(String value) {
        return value == null ? null : value.toUpperCase(Locale.ROOT);
    }

    private static String oraclePrefixPattern(String prefix) {
        return ((prefix == null || prefix.isBlank()) ? "" : prefix.toUpperCase(Locale.ROOT)) + "%";
    }

    private static String productNameLower(Connection conn) throws SQLException {
        return Objects.toString(conn.getMetaData().getDatabaseProductName(), "")
            .toLowerCase(Locale.ROOT);
    }

    private void recordGeneratedSql(String sql) {
        if (sql == null || sql.isBlank()) {
            generatedSqlContext.remove();
            return;
        }
        generatedSqlContext.set(sql.strip());
    }

    private PreparedStatement prepareTrackedStatement(Connection conn, String sql) throws SQLException {
        recordGeneratedSql(sql);
        return conn.prepareStatement(sql);
    }

    private PreparedStatement prepareOracleStatement(Connection conn, String sql) throws SQLException {
        PreparedStatement ps = prepareTrackedStatement(conn, sql);
        try {
            ps.setQueryTimeout(ORACLE_METADATA_TIMEOUT_SECONDS);
            setFetchSizeQuietly(ps, ORACLE_METADATA_FETCH_SIZE);
            return ps;
        } catch (SQLException | RuntimeException e) {
            JdbcSupport.closeQuietly(ps, null, null);
            throw e;
        }
    }

    private short optionalShortColumn(ResultSet rs, String label, short fallback) {
        try {
            short value = rs.getShort(label);
            return rs.wasNull() ? fallback : value;
        } catch (SQLException | RuntimeException e) {
            return fallback;
        }
    }

    private String optionalStringColumn(ResultSet rs, String label) {
        try {
            return rs.getString(label);
        } catch (SQLException | RuntimeException e) {
            return null;
        }
    }

    private void executeTrackedStatement(Connection conn, String sql) throws SQLException {
        recordGeneratedSql(sql);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    private void applyCurrentSchema(Connection conn, String schema) throws SQLException {
        String trimmed = schema.strip();
        if (trimmed.isEmpty()) {
            throw new SQLException("Schema must not be blank");
        }
        if (isOracle(conn)) {
            executeTrackedStatement(conn,
                "ALTER SESSION SET CURRENT_SCHEMA = " + quoteIdentifier(trimmed, "oracle"));
            return;
        }
        if (productNameLower(conn).contains("mysql")) {
            executeTrackedStatement(conn, "USE " + quoteIdentifier(trimmed, "mysql"));
            return;
        }
        throw new SQLException("Runtime schema switching is not available for this connection");
    }

    private String quoteIdentifier(String identifier, String product) {
        if ("mysql".equals(product)) {
            return "`" + identifier.replace("`", "``") + "`";
        }
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private String routinesColumnMode(int columnType, boolean procedures) {
        if (columnType == (procedures ? DatabaseMetaData.procedureColumnInOut : DatabaseMetaData.functionColumnInOut)) {
            return "INOUT";
        }
        if (columnType == (procedures ? DatabaseMetaData.procedureColumnOut : DatabaseMetaData.functionColumnOut)) {
            return "OUT";
        }
        if (columnType == (procedures ? DatabaseMetaData.procedureColumnReturn : DatabaseMetaData.functionReturn)
                || columnType == (procedures ? DatabaseMetaData.procedureColumnResult : DatabaseMetaData.functionColumnResult)) {
            return "RETURN";
        }
        return "IN";
    }

    private static String stripPrefix(String value, String prefix) {
        return (value != null && value.startsWith(prefix))
            ? value.substring(prefix.length()) : null;
    }

    private String currentOracleUser(Connection conn) throws SQLException {
        String user = conn.getMetaData().getUserName();
        if (user == null) {
            return null;
        }
        int at = user.indexOf('@');
        if (at >= 0) {
            user = user.substring(0, at);
        }
        int bracket = user.indexOf('[');
        if (bracket >= 0) {
            user = user.substring(0, bracket);
        }
        return user.strip().toUpperCase(Locale.ROOT);
    }

    private record OracleSchema(boolean useUserTables, String owner) {
        static OracleSchema of(String currentUser, String schema) {
            boolean hasSchema = schema != null && !schema.isBlank();
            boolean currentUserSchema = hasSchema && schema.equalsIgnoreCase(currentUser);
            boolean useUserTables = !hasSchema || currentUserSchema;
            String owner = useUserTables
                ? Objects.toString(currentUser, Objects.toString(schema, ""))
                : schema.toUpperCase(Locale.ROOT);
            return new OracleSchema(useUserTables, owner);
        }
    }

    private record OracleObject(String owner, String name) {}
}
