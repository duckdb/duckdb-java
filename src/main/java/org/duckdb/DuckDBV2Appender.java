package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.duckdb.DuckDBBindings.*;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Appends the data chunks to a table, using the C API v2 that has no appender: the chunks are collected into a
 * column data collection, that is read by an {@code INSERT INTO table SELECT * FROM <collection>}. The chunks have
 * the columns of the table that are not generated.
 */
final class DuckDBV2Appender {
    private static final byte[] BUFFER_NAME = "__duckdb_appender_buffer".getBytes(UTF_8);

    private final DuckDBConnection conn;
    // the catalog, the schema and the name of the table that the name of the table is resolved to
    private final String[] resolvedName;
    private final ByteBuffer[] types;
    // the indexes of the columns in the table, that can also have generated columns
    private final int[] tableColumns;
    private ByteBuffer statement;
    private ByteBuffer collection;
    private ByteBuffer appendState;
    // the SQL texts of the default values of the columns, they are loaded when the first default is appended
    private List<String> defaults;
    private String error = "";

    private DuckDBV2Appender(DuckDBConnection conn, String[] resolvedName, ByteBuffer[] types, int[] tableColumns) {
        this.conn = conn;
        this.resolvedName = resolvedName;
        this.types = types;
        this.tableColumns = tableColumns;
    }

    static String quoteIdentifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    static String quoteLiteral(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static ByteBuffer parseSingle(ByteBuffer connHandle, String sql) throws SQLException {
        return DuckDBCore.parseSingleStatement(connHandle, sql);
    }

    private static boolean isEmpty(String name) {
        return name == null || name.isEmpty();
    }

    /**
     * Creates an appender to the table, the catalog and the schema can be null. The name of the table is resolved like
     * the same name in SQL, the default schema is used when only the catalog is given.
     */
    static DuckDBV2Appender create(DuckDBConnection conn, String catalog, String schema, String table)
        throws SQLException {
        List<byte[]> parts = new ArrayList<>();
        if (!isEmpty(catalog)) {
            parts.add(catalog.getBytes(UTF_8));
            parts.add((isEmpty(schema) ? DuckDBConnection.DEFAULT_SCHEMA : schema).getBytes(UTF_8));
        } else if (!isEmpty(schema)) {
            parts.add(schema.getBytes(UTF_8));
        }
        parts.add(String.valueOf(table).getBytes(UTF_8));

        ByteBuffer connHandle = conn.connRef;
        ByteBuffer factory = duckdb_v2_connection_get_factory(connHandle);

        // The columns that can be appended to: the generated columns are computed by the engine
        String qualified;
        String[] resolvedName;
        List<ByteBuffer> typeList = new ArrayList<>();
        List<String> nameList = new ArrayList<>();
        List<Integer> tableColumnList = new ArrayList<>();
        ByteBuffer requested = duckdb_v2_qname_create(parts.toArray(new byte[0][]));
        ByteBuffer description = null;
        ByteBuffer resolved = null;
        boolean described = false;
        conn.queryGate.acquireUninterruptibly();
        try {
            description = duckdb_v2_connection_describe_table(connHandle, requested);
            // the name that the lookup landed on, it does not depend on the search path
            resolved = duckdb_v2_table_description_get_qname(description);
            qualified = new String(duckdb_v2_qname_render(resolved), UTF_8);
            resolvedName = new String[(int) duckdb_v2_qname_get_part_count(resolved)];
            for (int i = 0; i < resolvedName.length; i++) {
                resolvedName[i] = new String(duckdb_v2_qname_get_part(resolved, i), UTF_8);
            }
            if (resolvedName.length != 3) {
                throw new SQLException("Invalid Input Error: cannot resolve the name of the table " + qualified);
            }
            int count = (int) duckdb_v2_table_description_get_column_count(description);
            for (int i = 0; i < count; i++) {
                ByteBuffer column = duckdb_v2_table_description_get_column(description, i);
                try {
                    if (duckdb_v2_column_description_has_generated(column)) {
                        continue;
                    }
                    typeList.add(duckdb_v2_logical_type_copy(duckdb_v2_column_description_get_type(column)));
                    nameList.add(new String(duckdb_v2_column_description_get_name(column), UTF_8));
                    tableColumnList.add(i);
                } finally {
                    duckdb_v2_column_description_destroy(column);
                }
            }
            if (typeList.isEmpty()) {
                throw new SQLException("Invalid Input Error: table " + qualified + " has no columns to append to");
            }
            described = true;
        } finally {
            conn.queryGate.release();
            if (!described) {
                destroyTypes(typeList.toArray(new ByteBuffer[0]));
            }
            if (resolved != null) {
                duckdb_v2_qname_destroy(resolved);
            }
            if (description != null) {
                duckdb_v2_table_description_destroy(description);
            }
            duckdb_v2_qname_destroy(requested);
        }
        ByteBuffer[] types = typeList.toArray(new ByteBuffer[0]);
        String[] names = nameList.toArray(new String[0]);
        int[] tableColumns = new int[names.length];
        for (int i = 0; i < tableColumns.length; i++) {
            tableColumns[i] = tableColumnList.get(i);
        }

        StringBuilder columns = new StringBuilder();
        for (int i = 0; i < names.length; i++) {
            if (i > 0) {
                columns.append(", ");
            }
            columns.append(quoteIdentifier(names[i]));
        }
        String insert =
            "INSERT INTO " + qualified + " (" + columns + ") SELECT * FROM " + new String(BUFFER_NAME, UTF_8);

        DuckDBV2Appender appender = new DuckDBV2Appender(conn, resolvedName, types, tableColumns);
        boolean ok = false;
        try {
            appender.statement = parseSingle(connHandle, insert);
            appender.collection = duckdb_v2_column_data_collection_create(factory, types);
            appender.appendState = duckdb_v2_column_data_collection_append_state_create(appender.collection);
            byte[][] nameBytes = new byte[names.length][];
            for (int i = 0; i < names.length; i++) {
                nameBytes[i] = names[i].getBytes(UTF_8);
            }
            duckdb_v2_statement_add_collection(appender.statement, BUFFER_NAME, appender.collection, nameBytes);
            ok = true;
            return appender;
        } finally {
            if (!ok) {
                appender.destroy();
            }
        }
    }

    private static void destroyTypes(ByteBuffer[] types) {
        for (ByteBuffer type : types) {
            if (type != null) {
                duckdb_destroy_logical_type(type);
            }
        }
    }

    long columnCount() {
        return types.length;
    }

    /** Returns a copy of the type of the column, that is owned by the caller, or null for an invalid column. */
    ByteBuffer columnType(long idx) throws SQLException {
        if (idx < 0 || idx >= types.length) {
            return null;
        }
        return duckdb_v2_logical_type_copy(types[(int) idx]);
    }

    /** The message of the last failure. */
    byte[] error() {
        return error.getBytes(UTF_8);
    }

    private int fail(SQLException e) {
        error = e.getMessage() == null ? e.toString() : e.getMessage();
        return 1;
    }

    /** Appends the chunk (that is borrowed for the call) to the buffer, returns 0 on success. */
    int appendChunk(ByteBuffer chunk) {
        try {
            duckdb_v2_column_data_collection_append(collection, appendState, chunk);
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    private void resetBuffer() throws SQLException {
        // the append state references the segments that are released by the clear
        duckdb_v2_column_data_collection_append_state_destroy(appendState);
        appendState = null;
        duckdb_v2_column_data_collection_clear(collection);
        appendState = duckdb_v2_column_data_collection_append_state_create(collection);
    }

    /** Appends the buffered rows to the table, returns 0 on success. */
    int flush() {
        try {
            if (duckdb_v2_column_data_collection_row_count(collection) == 0) {
                return 0;
            }
            conn.queryGate.acquireUninterruptibly();
            try {
                ByteBuffer connHandle = conn.connRef;
                ByteBuffer result = duckdb_v2_statement_execute(connHandle, statement, null);
                try {
                    duckdb_v2_result_drain(result);
                } finally {
                    duckdb_v2_result_destroy(result);
                }
            } finally {
                conn.queryGate.release();
            }
            resetBuffer();
            return 0;
        } catch (SQLException e) {
            int state = fail(e);
            try {
                // a failed flush drops the rows, a retry must not run the same failing statement over them
                resetBuffer();
            } catch (SQLException ignored) {
                // nothing else can be done
            }
            return state;
        }
    }

    int close() {
        return flush();
    }

    /** Appends the default value of the column to the row of the chunk, returns 0 on success. */
    int appendDefaultToChunk(ByteBuffer chunk, long col, long row) {
        try {
            if (defaults == null) {
                // The default values of all columns of the table, in the order of the columns. The table is looked
                // up by its resolved name, that has the casing that the table was created with: the tables with the
                // same name in the other schemas and catalogs are not matched.
                String sql = "SELECT column_default FROM duckdb_columns() WHERE database_name = " +
                             quoteLiteral(resolvedName[0]) + " AND schema_name = " + quoteLiteral(resolvedName[1]) +
                             " AND table_name = " + quoteLiteral(resolvedName[2]) + " ORDER BY column_index";
                defaults = DuckDBCore.queryStrings(conn, sql);
            }
            ByteBuffer vec = duckdb_data_chunk_get_vector(chunk, col);
            // the size of the vector is set by the caller when the chunk is complete
            if (duckdb_v2_vector_get_size(vec) <= row) {
                duckdb_v2_vector_set_size(vec, row + 1);
            }
            int tableColumn = col >= 0 && col < tableColumns.length ? tableColumns[(int) col] : -1;
            String defaultSql = tableColumn >= 0 && tableColumn < defaults.size() ? defaults.get(tableColumn) : null;
            ByteBuffer value;
            if (defaultSql != null) {
                // the default value is an expression, that is evaluated every time as it can be volatile
                value = DuckDBCore.queryValue(conn, "SELECT " + defaultSql);
            } else {
                // a column without a default value gets the NULL default
                value = DuckDBCore.nullValue(duckdb_v2_connection_get_factory(conn.connRef));
            }
            try {
                duckdb_v2_vector_set_value(vec, row, value);
            } finally {
                duckdb_v2_value_destroy(value);
            }
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    /** Releases the resources of the appender, the buffered rows are not appended. */
    void destroy() {
        try {
            if (appendState != null) {
                duckdb_v2_column_data_collection_append_state_destroy(appendState);
                appendState = null;
            }
            if (statement != null) {
                duckdb_v2_sql_statement_destroy(statement);
                statement = null;
            }
            if (collection != null) {
                duckdb_v2_column_data_collection_destroy(collection);
                collection = null;
            }
        } catch (SQLException e) {
            // nothing else can be done
        }
        destroyTypes(types);
        for (int i = 0; i < types.length; i++) {
            types[i] = null;
        }
    }
}
