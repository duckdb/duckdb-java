package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.duckdb.DuckDBBindings.*;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Appends the data chunks to a table, using the C API v2 that has no appender: the chunks are collected into a
 * column data collection, that is read by a prepared {@code INSERT INTO table SELECT * FROM <collection>}. The chunks
 * have the columns of the table that are not generated.
 *
 * <p>The collected rows are written to the table when there are {@link #FLUSH_ROWS} of them, when they are
 * {@link #FLUSH_BYTES} large, and on {@link #flush()}. The INSERT runs in the transaction of the connection, that is
 * started for it when the connection is not in the auto-commit mode.
 *
 * <p>The default values are not evaluated by the appender. A column that has the default value in all the rows of a
 * chunk is left out of the INSERT, so that the engine fills it. Only when a chunk has both the default and the other
 * values in a column, its default values are evaluated, with one query for the chunk.
 */
final class DuckDBV2Appender {
    private static final byte[] BUFFER_NAME = "__duckdb_appender_buffer".getBytes(UTF_8);
    private static final long VECTOR_SIZE = duckdb_vector_size();

    /** The number of the buffered rows that are written to the table, the same as in the appender of DuckDB. */
    static final long FLUSH_ROWS = VECTOR_SIZE * 100;
    /**
     * The size of the buffered rows that are written to the table: the buffer of the wide rows does not grow to
     * {@link #FLUSH_ROWS}. The INSERT of the rows of this size takes much longer than the fixed costs of a statement.
     */
    static final long FLUSH_BYTES = 64L << 20;

    /** The INSERT of the buffered rows, without the columns that are filled with their default values. */
    private static final class Insert {
        final ByteBuffer statement;
        // the statement is prepared when it is executed for the first time
        ByteBuffer prepared;

        Insert(ByteBuffer statement) {
            this.statement = statement;
        }
    }

    private final DuckDBConnection conn;
    // the name of the table as SQL text
    private final String qualifiedName;
    // the catalog, the schema and the name of the table that the name of the table is resolved to
    private final String[] resolvedName;
    private final ByteBuffer[] types;
    private final String[] names;
    // whether the columns have the default values, the other columns have the NULL default
    private final boolean[] hasDefault;
    // the indexes of the columns in the table, that can also have generated columns
    private final int[] tableColumns;
    private ByteBuffer collection;
    private ByteBuffer appendState;
    // the estimated size of the buffered rows
    private long bufferedBytes = 0;
    // the INSERT statements by the columns that are left out of them
    private final Map<BitSet, Insert> inserts = new HashMap<>();
    // the columns that are left out of the INSERT of the buffered rows
    private BitSet bufferedOmitted = new BitSet();
    private ByteBuffer nullValue;
    // the SQL texts of the default values of the columns of the table, they are loaded when they are needed
    private List<String> defaults;

    // The chunk that the default values are appended to, with its vectors
    private ByteBuffer defaultsChunk;
    private ByteBuffer[] defaultsVectors;
    // the rows of the chunk that have the default value, by the column
    private final BitSet[] defaultRows;
    private boolean hasDefaultRows = false;

    private String error = "";

    private DuckDBV2Appender(DuckDBConnection conn, String qualifiedName, String[] resolvedName, ByteBuffer[] types,
                             String[] names, boolean[] hasDefault, int[] tableColumns) {
        this.conn = conn;
        this.qualifiedName = qualifiedName;
        this.resolvedName = resolvedName;
        this.types = types;
        this.names = names;
        this.hasDefault = hasDefault;
        this.tableColumns = tableColumns;
        this.defaultRows = new BitSet[types.length];
    }

    static String quoteIdentifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    static String quoteLiteral(String value) {
        return "'" + value.replace("'", "''") + "'";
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
        List<Boolean> hasDefaultList = new ArrayList<>();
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
                    hasDefaultList.add(duckdb_v2_column_description_has_default(column));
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
        boolean[] hasDefault = new boolean[names.length];
        int[] tableColumns = new int[names.length];
        for (int i = 0; i < names.length; i++) {
            hasDefault[i] = hasDefaultList.get(i);
            tableColumns[i] = tableColumnList.get(i);
        }

        DuckDBV2Appender appender =
            new DuckDBV2Appender(conn, qualified, resolvedName, types, names, hasDefault, tableColumns);
        boolean ok = false;
        try {
            appender.collection = duckdb_v2_column_data_collection_create(factory, types);
            appender.appendState = duckdb_v2_column_data_collection_append_state_create(appender.collection);
            appender.nullValue = DuckDBCore.nullValue(factory);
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

    // ---------------------------------------------------------------------------------------------------------
    // Default values
    // ---------------------------------------------------------------------------------------------------------

    private ByteBuffer defaultsVector(ByteBuffer chunk, int col) throws SQLException {
        if (chunk != defaultsChunk) {
            // the default values are tracked for one chunk at a time, that is appended before the next one is filled
            clearDefaultRows();
            defaultsChunk = chunk;
            defaultsVectors = new ByteBuffer[types.length];
        }
        ByteBuffer vec = defaultsVectors[col];
        if (vec == null) {
            vec = duckdb_data_chunk_get_vector(chunk, col);
            defaultsVectors[col] = vec;
        }
        return vec;
    }

    private void clearDefaultRows() {
        if (hasDefaultRows) {
            for (BitSet rows : defaultRows) {
                if (rows != null) {
                    rows.clear();
                }
            }
            hasDefaultRows = false;
        }
    }

    /**
     * Appends the default value of the column to the row of the chunk, returns 0 on success. The value of the row is
     * set to NULL here, the default value is written when the chunk is appended (see {@link #appendChunk}).
     */
    int appendDefaultToChunk(ByteBuffer chunk, long col, long row) {
        try {
            if (col < 0 || col >= types.length) {
                throw new SQLException("Invalid Input Error: invalid column index: " + col);
            }
            if (row < 0 || row >= VECTOR_SIZE) {
                throw new SQLException("Invalid Input Error: invalid row index: " + row);
            }
            int colIdx = (int) col;
            ByteBuffer vec = defaultsVector(chunk, colIdx);
            BitSet rows = defaultRows[colIdx];
            if (rows == null) {
                rows = new BitSet();
                defaultRows[colIdx] = rows;
            }
            if (rows.isEmpty()) {
                // the size of the vector is set by the caller when the chunk is complete
                duckdb_v2_vector_set_size(vec, VECTOR_SIZE);
            }
            duckdb_v2_vector_set_value(vec, row, nullValue);
            rows.set((int) row);
            hasDefaultRows = true;
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    private String defaultSql(int col) throws SQLException {
        if (defaults == null) {
            // The default values of all columns of the table, in the order of the columns. The table is looked
            // up by its resolved name, that has the casing that the table was created with: the tables with the
            // same name in the other schemas and catalogs are not matched.
            String sql =
                "SELECT column_default FROM duckdb_columns() WHERE database_name = " + quoteLiteral(resolvedName[0]) +
                " AND schema_name = " + quoteLiteral(resolvedName[1]) +
                " AND table_name = " + quoteLiteral(resolvedName[2]) + " ORDER BY column_index";
            defaults = DuckDBCore.queryStrings(conn, sql);
        }
        int tableColumn = tableColumns[col];
        String sql = tableColumn < defaults.size() ? defaults.get(tableColumn) : null;
        if (sql == null) {
            throw new SQLException("Invalid Input Error: cannot read the default value of the column " +
                                   quoteIdentifier(names[col]));
        }
        return sql;
    }

    /**
     * Writes the default values of the column to the rows of the vector. The default value is an expression that can
     * be volatile, it is evaluated for every row by one query.
     */
    private void writeDefaults(ByteBuffer vec, int col, BitSet rows, int count) throws SQLException {
        String sql = "SELECT " + defaultSql(col) + " FROM range(" + count + ")";
        conn.queryGate.acquireUninterruptibly();
        try {
            ByteBuffer connHandle = conn.connRef;
            ByteBuffer statement = DuckDBCore.parseSingleStatement(connHandle, sql);
            ByteBuffer result;
            try {
                result = duckdb_v2_statement_execute(connHandle, statement, null);
            } finally {
                duckdb_v2_sql_statement_destroy(statement);
            }
            try {
                int row = rows.nextSetBit(0);
                ByteBuffer values;
                while ((values = duckdb_v2_result_fetch_chunk(result)) != null) {
                    try {
                        long size = duckdb_data_chunk_get_size(values);
                        ByteBuffer valuesVec = duckdb_data_chunk_get_vector(values, 0);
                        for (long i = 0; i < size && row >= 0; i++) {
                            ByteBuffer value = duckdb_v2_vector_get_value(valuesVec, i);
                            try {
                                duckdb_v2_vector_set_value(vec, row, value);
                            } finally {
                                duckdb_v2_value_destroy(value);
                            }
                            row = rows.nextSetBit(row + 1);
                        }
                    } finally {
                        duckdb_destroy_data_chunk(values);
                    }
                }
                if (row >= 0) {
                    throw new SQLException("Invalid Input Error: cannot evaluate the default value of the column " +
                                           quoteIdentifier(names[col]));
                }
            } finally {
                duckdb_v2_result_destroy(result);
            }
        } finally {
            conn.queryGate.release();
        }
    }

    /**
     * Returns the columns of the chunk that are left out of the INSERT: the ones that have the default value in all
     * the rows. The default values of the other columns are written to the chunk.
     */
    private BitSet resolveDefaults(ByteBuffer chunk) throws SQLException {
        BitSet omitted = new BitSet();
        if (!hasDefaultRows || chunk != defaultsChunk) {
            return omitted;
        }
        int rowCount = (int) duckdb_data_chunk_get_size(chunk);
        try {
            for (int col = 0; col < types.length; col++) {
                BitSet rows = defaultRows[col];
                // the rows of a column without a default value are NULL already
                if (rows == null || !hasDefault[col]) {
                    continue;
                }
                // the rows that are not completed are not appended
                rows.clear(rowCount, Math.max(rowCount, rows.length()));
                int count = rows.cardinality();
                if (count == 0) {
                    continue;
                }
                // the INSERT needs at least one column
                if (count == rowCount && omitted.cardinality() + 1 < types.length) {
                    omitted.set(col);
                } else {
                    writeDefaults(defaultsVector(chunk, col), col, rows, count);
                }
            }
        } finally {
            clearDefaultRows();
        }
        return omitted;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Appending
    // ---------------------------------------------------------------------------------------------------------

    /** The number of the rows that are buffered and are not written to the table. */
    long bufferedRows() throws SQLException {
        return duckdb_v2_column_data_collection_row_count(collection);
    }

    /**
     * Appends the chunk (that is borrowed for the call) to the buffer, returns 0 on success. The buffered rows are
     * written to the table when the buffer is large enough.
     *
     * @param sizeBytes the estimated size of the rows of the chunk
     */
    int appendChunk(ByteBuffer chunk, long sizeBytes) {
        try {
            BitSet omitted = resolveDefaults(chunk);
            if (!omitted.equals(bufferedOmitted)) {
                // the buffered rows are inserted with other columns
                if (bufferedRows() > 0) {
                    flushBuffer();
                }
                bufferedOmitted = omitted;
            }
            duckdb_v2_column_data_collection_append(collection, appendState, chunk);
            bufferedBytes += sizeBytes;
            if (bufferedBytes >= FLUSH_BYTES || bufferedRows() >= FLUSH_ROWS) {
                flushBuffer();
            }
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    private void resetBuffer() throws SQLException {
        bufferedBytes = 0;
        // the append state references the segments that are released by the clear
        duckdb_v2_column_data_collection_append_state_destroy(appendState);
        appendState = null;
        duckdb_v2_column_data_collection_clear(collection);
        appendState = duckdb_v2_column_data_collection_append_state_create(collection);
    }

    /** Drops the buffered rows, they are not written to the table. Returns 0 on success. */
    int clear() {
        clearDefaultRows();
        try {
            resetBuffer();
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    // The INSERT of the buffered rows without the omitted columns, that are filled by the engine
    private Insert insert(BitSet omitted) throws SQLException {
        Insert insert = inserts.get(omitted);
        if (insert != null) {
            return insert;
        }
        StringBuilder columns = new StringBuilder();
        for (int i = 0; i < names.length; i++) {
            if (omitted.get(i)) {
                continue;
            }
            if (columns.length() > 0) {
                columns.append(", ");
            }
            columns.append(quoteIdentifier(names[i]));
        }
        String sql = "INSERT INTO " + qualifiedName + " (" + columns + ") SELECT " + columns + " FROM " +
                     new String(BUFFER_NAME, UTF_8);
        byte[][] nameBytes = new byte[names.length][];
        for (int i = 0; i < names.length; i++) {
            nameBytes[i] = names[i].getBytes(UTF_8);
        }
        ByteBuffer statement = DuckDBCore.parseSingleStatement(conn.connRef, sql);
        try {
            duckdb_v2_statement_add_collection(statement, BUFFER_NAME, collection, nameBytes);
        } catch (SQLException e) {
            duckdb_v2_sql_statement_destroy(statement);
            throw e;
        }
        insert = new Insert(statement);
        inserts.put((BitSet) omitted.clone(), insert);
        return insert;
    }

    // Appends the buffered rows to the table, the rows are dropped when they cannot be appended
    private void flushBuffer() throws SQLException {
        try {
            // the rows are appended in the transaction of the connection
            conn.startTransactionIfNeeded();
            conn.queryGate.acquireUninterruptibly();
            try {
                Insert insert = insert(bufferedOmitted);
                if (insert.prepared == null) {
                    // the statement is planned once, every execution reads the rows that are buffered then
                    insert.prepared = duckdb_v2_prepared_statement_create(conn.connRef, insert.statement, false);
                }
                ByteBuffer result = duckdb_v2_prepared_statement_execute(insert.prepared, null);
                try {
                    duckdb_v2_result_drain(result);
                } finally {
                    duckdb_v2_result_destroy(result);
                }
            } finally {
                conn.queryGate.release();
            }
        } catch (SQLException e) {
            try {
                // a failed flush drops the rows, a retry must not run the same failing statement over them
                resetBuffer();
            } catch (SQLException ignored) {
                // nothing else can be done
            }
            throw e;
        }
        resetBuffer();
    }

    /** Appends the buffered rows to the table, returns 0 on success. */
    int flush() {
        try {
            if (bufferedRows() == 0) {
                return 0;
            }
            flushBuffer();
            return 0;
        } catch (SQLException e) {
            return fail(e);
        }
    }

    int close() {
        return flush();
    }

    /** Releases the resources of the appender, the buffered rows are not appended. */
    void destroy() {
        try {
            for (Insert insert : inserts.values()) {
                if (insert.prepared != null) {
                    duckdb_v2_prepared_statement_destroy(insert.prepared);
                }
                duckdb_v2_sql_statement_destroy(insert.statement);
            }
            inserts.clear();
            if (appendState != null) {
                duckdb_v2_column_data_collection_append_state_destroy(appendState);
                appendState = null;
            }
            if (collection != null) {
                duckdb_v2_column_data_collection_destroy(collection);
                collection = null;
            }
            if (nullValue != null) {
                duckdb_v2_value_destroy(nullValue);
                nullValue = null;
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
