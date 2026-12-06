package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.CodeSource;
import java.security.ProtectionDomain;
import java.sql.SQLException;
import java.util.Properties;

final class DuckDBNative {

    static {
        DuckDBLibrary.load();
    }

    // The statements, queries and results are implemented in Java on top of the C API v2 entry points of
    // DuckDBBindings, see DuckDBCore

    // returns stmt_ref result reference object
    static DuckDBCore.StatementRef duckdb_jdbc_prepare(DuckDBConnection conn, byte[] query) throws SQLException {
        return DuckDBCore.prepare(conn, query);
    }

    static void duckdb_jdbc_release(DuckDBCore.StatementRef stmt_ref) {
        try {
            DuckDBCore.release(stmt_ref);
        } catch (SQLException e) {
            // the statement is released, nothing else can be done
        }
    }

    static DuckDBResultSetMetaData duckdb_jdbc_query_result_meta(DuckDBCore.ResultRef result_ref) throws SQLException {
        return DuckDBCore.queryResultMeta(result_ref);
    }

    static DuckDBResultSetMetaData duckdb_jdbc_prepared_statement_meta(DuckDBCore.StatementRef stmt_ref)
        throws SQLException {
        return DuckDBCore.preparedStatementMeta(stmt_ref);
    }

    // returns res_ref result reference object
    static DuckDBCore.ResultRef duckdb_jdbc_execute(DuckDBCore.StatementRef stmt_ref, Object[] params)
        throws SQLException {
        return DuckDBCore.execute(stmt_ref, params);
    }

    static ByteBuffer duckdb_jdbc_execute_capi(DuckDBCore.StatementRef stmt_ref, Object[] params) throws SQLException {
        return DuckDBCore.executeChunked(stmt_ref, params);
    }

    static DuckDBCore.PendingRef duckdb_jdbc_pending_query(DuckDBConnection conn, byte[] query) throws SQLException {
        return DuckDBCore.pendingQuery(conn, query);
    }

    static DuckDBCore.ResultRef duckdb_jdbc_execute_pending(DuckDBCore.PendingRef pending_ref) throws SQLException {
        return DuckDBCore.executePending(pending_ref);
    }

    static void duckdb_jdbc_release_pending(DuckDBCore.PendingRef pending_ref) throws SQLException {
        DuckDBCore.releasePending(pending_ref);
    }

    static void duckdb_jdbc_free_result(DuckDBCore.ResultRef res_ref) {
        try {
            DuckDBCore.freeResult(res_ref);
        } catch (SQLException e) {
            // the result is freed, nothing else can be done
        }
    }

    static DuckDBVector[] duckdb_jdbc_fetch(DuckDBCore.ResultRef res_ref, ByteBuffer conn_ref) throws SQLException {
        return DuckDBCore.fetch(res_ref);
    }

    static String[] duckdb_jdbc_cast_result_to_strings(DuckDBCore.ResultRef res_ref, ByteBuffer conn_ref, long col_idx)
        throws SQLException {
        return DuckDBCore.castResultToStrings(res_ref, col_idx);
    }

    static long duckdb_jdbc_arrow_stream(DuckDBCore.ResultRef res_ref, DuckDBConnection conn, long batch_size)
        throws SQLException {
        return DuckDBCore.exportArrow(res_ref, conn, batch_size);
    }

    static void duckdb_jdbc_arrow_register(DuckDBConnection conn, long arrow_array_stream_pointer, String name)
        throws SQLException {
        DuckDBCore.registerArrowStream(conn, arrow_array_stream_pointer, name);
    }

    static void duckdb_jdbc_arrow_close_streams(ByteBuffer conn_ref) {
        DuckDBBindings.duckdb_v2_arrow_close_streams(conn_ref);
    }

    static int duckdb_jdbc_fetch_size() {
        return (int) DuckDBBindings.duckdb_vector_size();
    }

    static void duckdb_jdbc_interrupt(ByteBuffer conn_ref) throws SQLException {
        DuckDBBindings.duckdb_v2_connection_interrupt(conn_ref);
    }

    static QueryProgress duckdb_jdbc_query_progress(ByteBuffer conn_ref) throws SQLException {
        return DuckDBBindings.duckdb_v2_connection_progress_get(conn_ref);
    }

    protected static String duckdb_jdbc_get_profiling_information(ByteBuffer conn_ref, ProfilerPrintFormat format)
        throws SQLException {
        String name = "default".equals(format.getName()) ? "" : format.getName();
        return new String(DuckDBBindings.duckdb_v2_connection_get_profiling_information(conn_ref, name.getBytes(UTF_8)),
                          UTF_8);
    }
}
