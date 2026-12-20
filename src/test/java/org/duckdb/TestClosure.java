package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.io.File;
import java.sql.*;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

public class TestClosure {

    // Query progress is used to find out whether a query is running,
    // it is only tracked when the progress bar is enabled.
    private static void enableQueryProgress(Statement stmt) throws SQLException {
        stmt.execute("SET enable_progress_bar = true");
        stmt.execute("SET enable_progress_bar_print = false");
    }

    // Waits until a query is running on the connection of the specified statement
    // or until the query is finished, to not depend on the timing of a fixed sleep.
    private static void waitForQueryStart(Statement stmt, AtomicBoolean queryFinished) throws Exception {
        DuckDBPreparedStatement duckdbStmt = stmt.unwrap(DuckDBPreparedStatement.class);
        while (duckdbStmt.getQueryProgress().getPercentage() < 0 && !queryFinished.get()) {
            Thread.sleep(10);
        }
    }

    // https://github.com/duckdb/duckdb-java/issues/101
    public static void test_unclosed_statement_does_not_hang() throws Exception {
        String dbName = "test_issue_101.db";
        String url = JDBC_URL + dbName;
        Connection conn = DriverManager.getConnection(url);
        Statement stmt = conn.createStatement();
        stmt.execute("select 42");
        // statement not closed explicitly
        conn.close();
        assertTrue(stmt.isClosed());
        Connection connOther = DriverManager.getConnection(url);
        connOther.close();
        assertTrue(new File(dbName).delete());
    }

    public static void test_unclosed_prepred_statement_does_not_hang() throws Exception {
        String dbName = "test_issue_101.db";
        String url = JDBC_URL + dbName;
        Connection conn = DriverManager.getConnection(url);
        PreparedStatement ps = conn.prepareStatement("select 42");
        ps.execute();
        // statement not closed explicitly
        conn.close();
        assertTrue(ps.isClosed());
        Connection connOther = DriverManager.getConnection(url);
        connOther.close();
        assertTrue(new File(dbName).delete());
    }

    public static void test_result_set_auto_closed() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Statement stmt = conn.createStatement();
            ResultSet rs1 = stmt.executeQuery("select 42");
            ResultSet rs2 = stmt.executeQuery("select 43");
            assertTrue(rs1.isClosed());
            stmt.close();
            assertTrue(rs2.isClosed());
        }
    }

    public static void test_result_set_auto_closed_prepared() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            PreparedStatement ps = conn.prepareStatement("select 42");
            ResultSet rs1 = ps.executeQuery();
            ResultSet rs2 = ps.executeQuery();
            assertTrue(rs1.isClosed());
            ps.close();
            assertTrue(rs2.isClosed());
        }
    }

    public static void test_result_set_auto_closed_chunked() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class)) {
            DuckDBPreparedStatement ps = conn.prepare("select 42");
            DuckDBChunkedResult rs1 = ps.query();
            DuckDBChunkedResult rs2 = ps.query();
            assertTrue(rs1.isClosed());
            ps.close();
            assertTrue(rs2.isClosed());
        }
    }

    public static void test_statements_auto_closed_on_conn_close() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        Statement stmt1 = conn.createStatement();
        stmt1.execute("select 42");
        PreparedStatement stmt2 = conn.prepareStatement("select 43");
        stmt2.execute();
        Statement stmt3 = conn.createStatement();
        stmt3.execute("select 44");
        stmt3.close();
        conn.close();
        assertTrue(stmt1.isClosed());
        assertTrue(stmt2.isClosed());
    }

    public static void test_appender_auto_closed_on_conn_close() throws Exception {
        DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 VARCHAR)");
        }
        DuckDBAppender appender = conn.createAppender("tab1");
        appender.beginRow().append(42).append("foo").endRow().flush();
        conn.close();
        assertTrue(appender.isClosed());
    }

    // The rows of an appender, that cannot be written, are reported when the connection is closed
    public static void test_appender_failure_on_conn_close() throws Exception {
        DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT PRIMARY KEY)");
        }
        DuckDBAppender appender = conn.createAppender("tab1");
        appender.beginRow().append(42).endRow().beginRow().append(42).endRow();
        String message = assertThrows(conn::close, SQLException.class);
        assertTrue(message.contains("Constraint Error"), message);
        assertTrue(appender.isClosed());
        assertTrue(conn.isClosed());
        conn.close();
    }

    public static void test_results_auto_closed_on_conn_close() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        Statement stmt = conn.createStatement();
        ResultSet rs = stmt.executeQuery("select 42");
        rs.next();
        conn.close();
        assertTrue(rs.isClosed());
        assertTrue(stmt.isClosed());
    }

    public static void test_results_execute_auto_closed_on_conn_close() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        Statement stmt = conn.createStatement();
        stmt.execute("select 42");
        ResultSet rs = stmt.getResultSet();
        assertNull(stmt.getResultSet());
        rs.next();
        conn.close();
        assertTrue(rs.isClosed());
        assertTrue(stmt.isClosed());
    }

    public static void test_results_auto_closed_on_conn_close_prepared() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        PreparedStatement ps = conn.prepareStatement("select 42");
        ResultSet rs = ps.executeQuery();
        rs.next();
        conn.close();
        assertTrue(rs.isClosed());
        assertTrue(ps.isClosed());
    }

    public static void test_results_execute_auto_closed_on_conn_close_prepared() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        PreparedStatement ps = conn.prepareStatement("select 42");
        ps.execute();
        ResultSet rs = ps.getResultSet();
        assertNull(ps.getResultSet());
        rs.next();
        conn.close();
        assertTrue(rs.isClosed());
        assertTrue(ps.isClosed());
    }

    public static void test_result_chunked_auto_closed_on_conn_close_prepared() throws Exception {
        DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
        DuckDBPreparedStatement ps = conn.prepare("select 42");
        DuckDBChunkedResult rs = ps.query();
        rs.nextChunk();
        conn.close();
        assertTrue(rs.isClosed());
        assertTrue(ps.isClosed());
    }

    public static void test_statement_auto_closed_on_completion() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Statement stmt = conn.createStatement();
            stmt.closeOnCompletion();
            assertTrue(stmt.isCloseOnCompletion());
            try (ResultSet rs = stmt.executeQuery("select 42")) {
                rs.next();
            }
            assertTrue(stmt.isClosed());
        }
    }

    public static void test_prepared_statement_auto_closed_on_completion() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            PreparedStatement ps = conn.prepareStatement("select 42");
            ps.closeOnCompletion();
            assertTrue(ps.isCloseOnCompletion());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
            }
            assertTrue(ps.isClosed());
        }
    }

    public static void test_prepared_statement_chunked_auto_closed_on_completion() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class)) {
            DuckDBPreparedStatement ps = conn.prepare("select 42");
            ps.closeOnCompletion();
            assertTrue(ps.isCloseOnCompletion());
            try (DuckDBChunkedResult rs = ps.query()) {
                rs.nextChunk();
            }
            assertTrue(ps.isClosed());
        }
    }

    // closeOnCompletion has no effect on the executions that produce no result sets
    public static void test_close_on_completion_update() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Statement stmt = conn.createStatement();
            stmt.closeOnCompletion();
            assertFalse(stmt.execute("CREATE TABLE tab1 (col1 INTEGER)"));
            assertFalse(stmt.isClosed());
            assertEquals(stmt.executeUpdate("INSERT INTO tab1 VALUES (41)"), 1);
            assertFalse(stmt.isClosed());
            assertFalse(stmt.execute("INSERT INTO tab1 VALUES (42)"));
            assertEquals(stmt.getUpdateCount(), 1);
            assertFalse(stmt.isClosed());

            PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES (?)");
            ps.closeOnCompletion();
            ps.setInt(1, 43);
            assertEquals(ps.executeUpdate(), 1);
            assertFalse(ps.isClosed());
            ps.setInt(1, 44);
            assertFalse(ps.execute());
            assertEquals(ps.getUpdateCount(), 1);
            assertFalse(ps.isClosed());
            ps.close();

            PreparedStatement psKeys =
                conn.prepareStatement("INSERT INTO tab1 VALUES (?)", Statement.RETURN_GENERATED_KEYS);
            psKeys.closeOnCompletion();
            psKeys.setInt(1, 45);
            assertEquals(psKeys.executeUpdate(), 1);
            assertFalse(psKeys.isClosed());
            psKeys.close();

            // the statement is still closed with its result set
            try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 5L);
                assertFalse(stmt.isClosed());
            }
            assertTrue(stmt.isClosed());
        }
    }

    public static void test_close_on_completion_batch() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Statement stmt = conn.createStatement();
            stmt.closeOnCompletion();
            stmt.addBatch("CREATE TABLE tab1 (col1 INTEGER)");
            stmt.addBatch("INSERT INTO tab1 VALUES (41)");
            stmt.addBatch("INSERT INTO tab1 VALUES (42), (43)");
            int[] counts = stmt.executeBatch();
            assertEquals(counts.length, 3);
            assertEquals(counts[1], 1);
            assertEquals(counts[2], 2);
            assertFalse(stmt.isClosed());

            PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES (?)");
            ps.closeOnCompletion();
            for (int i = 44; i < 47; i++) {
                ps.setInt(1, i);
                ps.addBatch();
            }
            int[] psCounts = ps.executeBatch();
            assertEquals(psCounts.length, 3);
            for (int count : psCounts) {
                assertEquals(count, 1);
            }
            assertFalse(ps.isClosed());
            assertEquals(ps.getUpdateCount(), 1);
            // the statement can be used again
            ps.setInt(1, 47);
            ps.addBatch();
            assertEquals(ps.executeBatch()[0], 1);
            assertFalse(ps.isClosed());
            ps.close();

            try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 7L);
            }
            assertTrue(stmt.isClosed());
        }
    }

    public static void test_long_query_conn_close() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        Statement stmt = conn.createStatement();
        stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
        stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
        enableQueryProgress(stmt);
        AtomicBoolean queryFinished = new AtomicBoolean(false);
        long start = System.currentTimeMillis();
        Thread th = new Thread(() -> {
            try {
                waitForQueryStart(stmt, queryFinished);
                conn.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        th.start();
        try {
            assertThrows(()
                             -> stmt.executeQuery("WITH RECURSIVE cte AS ("
                                                  + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, "
                                                  + "cte.p + cte.f from cte WHERE cte.i < 1000000) "
                                                  + "SELECT avg(f) FROM cte"),
                         SQLException.class);
        } finally {
            queryFinished.set(true);
        }
        th.join();
        long elapsed = System.currentTimeMillis() - start;
        assertTrue(elapsed < 2000);
        assertTrue(stmt.isClosed());
        assertTrue(conn.isClosed());
    }

    public static void test_long_query_conn_close_prepared() throws Exception {
        Connection conn = DriverManager.getConnection(JDBC_URL);
        Statement stmt = conn.createStatement();
        stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
        stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
        PreparedStatement ps = conn.prepareStatement(
            "WITH RECURSIVE cte AS ("
            +
            "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, cte.p + cte.f from cte WHERE cte.i < 1000000) "
            + "SELECT avg(f) FROM cte");
        enableQueryProgress(stmt);
        AtomicBoolean queryFinished = new AtomicBoolean(false);
        long start = System.currentTimeMillis();
        Thread th = new Thread(() -> {
            try {
                waitForQueryStart(ps, queryFinished);
                conn.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        th.start();
        try {
            assertThrows(ps::executeQuery, SQLException.class);
        } finally {
            queryFinished.set(true);
        }
        th.join();
        long elapsed = System.currentTimeMillis() - start;
        assertTrue(elapsed < 2000);
        assertTrue(stmt.isClosed());
        assertTrue(ps.isClosed());
        assertTrue(conn.isClosed());
    }

    public static void test_long_query_stmt_close() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Statement stmt = conn.createStatement();
            stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            enableQueryProgress(stmt);
            AtomicBoolean queryFinished = new AtomicBoolean(false);
            long start = System.currentTimeMillis();
            Thread th = new Thread(() -> {
                try {
                    waitForQueryStart(stmt, queryFinished);
                    stmt.cancel();
                    stmt.close();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            th.start();
            try {
                assertThrows(()
                                 -> stmt.executeQuery("WITH RECURSIVE cte AS ("
                                                      + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, "
                                                      + "cte.p + cte.f from cte WHERE cte.i < 1000000) "
                                                      + "SELECT avg(f) FROM cte"),
                             SQLException.class);
            } finally {
                queryFinished.set(true);
            }
            th.join();
            long elapsed = System.currentTimeMillis() - start;
            assertTrue(elapsed < 2000);
            assertTrue(stmt.isClosed());
            assertFalse(conn.isClosed());
        }
    }

    public static void test_long_query_prepared_stmt_close() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();) {
            stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            PreparedStatement ps = conn.prepareStatement("WITH RECURSIVE cte AS ("
                                                         + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, "
                                                         + "cte.f, cte.p + cte.f from cte WHERE cte.i < 1000000) "
                                                         + "SELECT avg(f) FROM cte"

            );
            enableQueryProgress(stmt);
            AtomicBoolean queryFinished = new AtomicBoolean(false);
            long start = System.currentTimeMillis();
            Thread th = new Thread(() -> {
                try {
                    waitForQueryStart(ps, queryFinished);
                    ps.cancel();
                    ps.close();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            th.start();
            try {
                assertThrows(ps::executeQuery, SQLException.class);
            } finally {
                queryFinished.set(true);
            }
            th.join();
            long elapsed = System.currentTimeMillis() - start;
            assertTrue(elapsed < 2000);
            assertTrue(ps.isClosed());
            assertFalse(conn.isClosed());
        }
    }

    public static void test_conn_close_no_crash() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            for (int i = 0; i < 1 << 7; i++) {
                Connection conn = DriverManager.getConnection(JDBC_URL);
                Statement stmt = conn.createStatement();
                Future<?> future = executor.submit(() -> {
                    try {
                        long millis = ThreadLocalRandom.current().nextInt(1, 20);
                        Thread.sleep(millis);
                        conn.close();
                    } catch (SQLException e) {
                        fail();
                    } catch (InterruptedException e) {
                        throw new RuntimeException();
                    }
                });
                try {
                    long millis = ThreadLocalRandom.current().nextInt(1, 20);
                    Thread.sleep(millis);
                    stmt.executeQuery("SELECT 42");
                } catch (SQLException e) {
                    // suppress
                } finally {
                    stmt.close();
                }
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_conn_close_no_crash_prepared() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            for (int i = 0; i < 1 << 7; i++) {
                Connection conn = DriverManager.getConnection(JDBC_URL);
                PreparedStatement ps = conn.prepareStatement("SELECT 42");
                Future<?> future = executor.submit(() -> {
                    try {
                        long millis = ThreadLocalRandom.current().nextInt(1, 20);
                        Thread.sleep(millis);
                        conn.close();
                    } catch (SQLException e) {
                        fail();
                    } catch (InterruptedException e) {
                        throw new RuntimeException();
                    }
                });
                try {
                    long millis = ThreadLocalRandom.current().nextInt(1, 20);
                    Thread.sleep(millis);
                    ps.executeQuery();
                } catch (SQLException e) {
                    // suppress
                } finally {
                    ps.close();
                }
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_stmt_close_no_crash() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
                for (int i = 0; i < 1 << 10; i++) {
                    Statement stmt = conn.createStatement();
                    Future<?> future = executor.submit(() -> {
                        try {
                            stmt.close();
                        } catch (SQLException e) {
                            fail();
                        }
                    });
                    try {
                        stmt.executeQuery("select 42");
                    } catch (SQLException e) {
                    }
                    future.get();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_prepared_stmt_close_no_crash() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
                for (int i = 0; i < 1 << 10; i++) {
                    PreparedStatement ps = conn.prepareStatement("select 42");
                    Future<?> future = executor.submit(() -> {
                        try {
                            ps.close();
                        } catch (SQLException e) {
                            fail();
                        }
                    });
                    try {
                        ps.executeQuery();
                    } catch (SQLException e) {
                    }
                    future.get();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_results_close_no_crash() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
                for (int i = 0; i < 1 << 12; i++) {
                    ResultSet rs = stmt.executeQuery("select 42");
                    Future<?> future = executor.submit(() -> {
                        try {
                            rs.close();
                        } catch (SQLException e) {
                            fail();
                        }
                    });
                    try {
                        rs.next();
                    } catch (SQLException e) {
                    }
                    future.get();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_results_close_prepared_stmt_no_crash() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL);
                 PreparedStatement stmt = conn.prepareStatement("select 42")) {
                for (int i = 0; i < 1 << 12; i++) {
                    ResultSet rs = stmt.executeQuery();
                    Future<?> future = executor.submit(() -> {
                        try {
                            rs.close();
                        } catch (SQLException e) {
                            fail();
                        }
                    });
                    try {
                        rs.next();
                    } catch (SQLException e) {
                    }
                    future.get();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @SuppressWarnings("try")
    public static void test_results_fetch_no_hang() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Properties config = new Properties();
            config.put(DuckDBDriver.JDBC_STREAM_RESULTS, true);
            long rowsCount = 1 << 26;
            int iterations = 1;
            for (int i = 0; i < iterations; i++) {
                try (Connection conn = DriverManager.getConnection(JDBC_URL, config);
                     Statement stmt = conn.createStatement();
                     ResultSet rs =
                         stmt.executeQuery("SELECT i, i::VARCHAR FROM range(0, " + rowsCount + ") AS t(i)")) {
                    executor.submit(() -> {
                        try {
                            Thread.sleep(200);
                            conn.close();
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    });
                    long[] resultsCount = new long[1];
                    assertThrows(() -> {
                        while (rs.next()) {
                            resultsCount[0]++;
                        }
                    }, SQLException.class);
                    assertTrue(resultsCount[0] > 0);
                    assertTrue(resultsCount[0] < rowsCount);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @SuppressWarnings("try")
    public static void test_results_fetch_no_hang_prepared() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Properties config = new Properties();
            config.put(DuckDBDriver.JDBC_STREAM_RESULTS, true);
            long rowsCount = 1 << 26;
            int iterations = 1;
            for (int i = 0; i < iterations; i++) {
                try (Connection conn = DriverManager.getConnection(JDBC_URL, config);
                     PreparedStatement ps =
                         conn.prepareStatement("SELECT i, i::VARCHAR FROM range(0, " + rowsCount + ") AS t(i)");
                     ResultSet rs = ps.executeQuery()) {
                    executor.submit(() -> {
                        try {
                            Thread.sleep(100);
                            conn.close();
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    });
                    long[] resultsCount = new long[1];
                    assertThrows(() -> {
                        while (rs.next()) {
                            resultsCount[0]++;
                        }
                    }, SQLException.class);
                    assertTrue(resultsCount[0] > 0);
                    assertTrue(resultsCount[0] < rowsCount);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @SuppressWarnings("try")
    public static void test_results_fetch_no_hang_prepared_chunked() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            long rowsCount = 1 << 25;
            int iterations = 1;
            for (int i = 0; i < iterations; i++) {
                try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
                     DuckDBPreparedStatement ps =
                         conn.prepare("SELECT i, i::VARCHAR FROM range(0, " + rowsCount + ") AS t(i)");
                     DuckDBChunkedResult rs = ps.query()) {
                    executor.submit(() -> {
                        try {
                            Thread.sleep(400);
                            conn.close();
                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    });
                    long[] resultsCount = new long[1];
                    assertThrows(() -> {
                        while (rs.nextChunk()) {
                            resultsCount[0] += rs.chunk().rowCount();
                            Thread.sleep(5);
                        }
                    }, IllegalStateException.class);
                    assertTrue(resultsCount[0] > 0);
                    assertTrue(resultsCount[0] < rowsCount);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public static void test_stmt_can_only_cancel_self() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt1 = conn.createStatement();
             Statement stmt2 = conn.createStatement()) {
            stmt1.execute("DROP TABLE IF EXISTS test_fib1");
            stmt1.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt1.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            enableQueryProgress(stmt1);
            AtomicBoolean queryFinished = new AtomicBoolean(false);
            AtomicBoolean runningAfterOtherCancel = new AtomicBoolean(false);
            Thread th = new Thread(() -> {
                try {
                    waitForQueryStart(stmt2, queryFinished);
                    stmt1.cancel();
                } catch (Exception e) {
                    e.printStackTrace();
                }
                try {
                    // the query on stmt2 must not be interrupted by the cancel on stmt1,
                    // its bound is set to run it for much longer than this on a fast machine
                    Thread.sleep(500);
                    runningAfterOtherCancel.set(!queryFinished.get());
                    assertFalse(stmt2.isClosed());
                    stmt2.cancel();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            th.start();
            String msg;
            try {
                msg = assertThrows(() -> {
                    stmt2.executeQuery("WITH RECURSIVE cte AS ("
                                       + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, cte.p + cte.f "
                                       + "from cte WHERE cte.i < 10000000) "
                                       + "SELECT avg(f) FROM cte");
                }, SQLException.class);
            } finally {
                queryFinished.set(true);
            }
            assertTrue(msg.startsWith("INTERRUPT Error"));
            th.join();
            assertTrue(runningAfterOtherCancel.get());
            assertFalse(conn.isClosed());
            assertFalse(stmt1.isClosed());
            assertTrue(stmt2.isClosed());
        }
    }

    public static void test_prepared_stmt_can_only_cancel_self() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt1 = conn.createStatement();) {
            stmt1.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt1.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            try (PreparedStatement ps1 = conn.prepareStatement("SELECT 42");
                 PreparedStatement ps2 =
                     conn.prepareStatement("WITH RECURSIVE cte AS ("
                                           + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, cte.p + "
                                           + "cte.f from cte WHERE cte.i < 10000000) "
                                           + "SELECT avg(f) FROM cte")) {
                enableQueryProgress(stmt1);
                AtomicBoolean queryFinished = new AtomicBoolean(false);
                AtomicBoolean runningAfterOtherCancel = new AtomicBoolean(false);
                Thread th = new Thread(() -> {
                    try {
                        waitForQueryStart(ps2, queryFinished);
                        ps1.cancel();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                    try {
                        // the query on ps2 must not be interrupted by the cancel on ps1,
                        // its bound is set to run it for much longer than this on a fast machine
                        Thread.sleep(500);
                        runningAfterOtherCancel.set(!queryFinished.get());
                        assertFalse(ps2.isClosed());
                        ps2.cancel();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                });
                th.start();
                String msg;
                try {
                    msg = assertThrows(ps2::executeQuery, SQLException.class);
                } finally {
                    queryFinished.set(true);
                }
                assertTrue(msg.startsWith("INTERRUPT Error"));
                th.join();
                assertTrue(runningAfterOtherCancel.get());
                assertFalse(conn.isClosed());
                assertFalse(ps1.isClosed());
                assertTrue(ps2.isClosed());
            }
        }
    }

    public static void test_stmt_query_timeout() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(1);
            stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            long start = System.currentTimeMillis();
            // the query bound is set to run it for much longer than the timeout on a fast machine
            assertThrows(()
                             -> stmt.executeQuery("WITH RECURSIVE cte AS ("
                                                  + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, "
                                                  + "cte.p + cte.f from cte WHERE cte.i < 10000000) "
                                                  + "SELECT avg(f) FROM cte"),
                         SQLTimeoutException.class);
            long elapsed = System.currentTimeMillis() - start;
            assertTrue(elapsed < 1500);
            assertFalse(conn.isClosed());
            assertTrue(stmt.isClosed());
            assertEquals(DuckDBDriver.scheduler.getQueue().size(), 0);
        }
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(1);
            assertThrows(() -> { stmt.execute("FAIL"); }, SQLException.class);
            assertEquals(DuckDBDriver.scheduler.getQueue().size(), 0);
        }
    }

    public static void test_prepared_stmt_query_timeout() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();) {
            stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            // the query bound is set to run it for much longer than the timeout on a fast machine
            try (PreparedStatement ps = conn.prepareStatement("WITH RECURSIVE cte AS ("
                                                              + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, "
                                                              + "cte.f, cte.p + cte.f from cte WHERE cte.i < 10000000) "
                                                              + "SELECT avg(f) FROM cte")) {
                ps.setQueryTimeout(1);
                long start = System.currentTimeMillis();
                assertThrows(ps::executeQuery, SQLTimeoutException.class);
                long elapsed = System.currentTimeMillis() - start;
                assertTrue(elapsed < 1500);
                assertFalse(conn.isClosed());
                assertTrue(ps.isClosed());
                assertEquals(DuckDBDriver.scheduler.getQueue().size(), 0);
            }
        }
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(1);
            assertThrows(() -> { stmt.execute("FAIL"); }, SQLException.class);
            assertEquals(DuckDBDriver.scheduler.getQueue().size(), 0);
        }
    }

    // JDBC contract (java.sql.Connection): getMetaData(), createArrayOf() and createStruct() must
    // keep working on an open connection and must throw SQLException once it is closed.
    public static void test_open_connection_factories_return_objects() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            assertNotNull(conn.getMetaData());
            assertNotNull(conn.createArrayOf("INTEGER", new Object[] {1, 2}));
            assertNotNull(conn.createStruct("STRUCT(a INTEGER, b INTEGER)", new Object[] {1, 2}));
        }
    }

    @SuppressWarnings("try")
    public static void test_closed_connection_getMetaData_throws() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            conn.close();
            assertTrue(conn.isClosed());
            try {
                conn.getMetaData();
                fail("getMetaData() on a closed connection should throw SQLException");
            } catch (SQLException e) {
                assertEquals(e.getMessage(), "Connection was closed");
                assertEquals(e.getSQLState(), "08003");
            }
        }
    }

    @SuppressWarnings("try")
    public static void test_closed_connection_createArrayOf_throws() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            conn.close();
            assertTrue(conn.isClosed());
            try {
                conn.createArrayOf("INTEGER", new Object[] {1, 2});
                fail("createArrayOf() on a closed connection should throw SQLException");
            } catch (SQLException e) {
                assertEquals(e.getMessage(), "Connection was closed");
                assertEquals(e.getSQLState(), "08003");
            }
        }
    }

    @SuppressWarnings("try")
    public static void test_closed_connection_createStruct_throws() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            conn.close();
            assertTrue(conn.isClosed());
            try {
                conn.createStruct("STRUCT(a INTEGER, b INTEGER)", new Object[] {1, 2});
                fail("createStruct() on a closed connection should throw SQLException");
            } catch (SQLException e) {
                assertEquals(e.getMessage(), "Connection was closed");
                assertEquals(e.getSQLState(), "08003");
            }
        }
    }

    public static void manual_test_set_query_timeout_wo_scheduler() throws Exception {
        assertTrue(DuckDBDriver.shutdownQueryCancelScheduler());
        assertFalse(DuckDBDriver.shutdownQueryCancelScheduler());
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(1);
            stmt.execute("CREATE TABLE test_fib1(i bigint, p double, f double)");
            stmt.execute("INSERT INTO test_fib1 values(1, 0, 1)");
            long start = System.currentTimeMillis();
            stmt.executeQuery("WITH RECURSIVE cte AS ("
                              + "SELECT * from test_fib1 UNION ALL SELECT cte.i + 1, cte.f, cte.p + cte.f from cte "
                              + "WHERE cte.i < 50000) "
                              + "SELECT avg(f) FROM cte");
            long elapsed = System.currentTimeMillis() - start;
            assertTrue(elapsed > 1500);
        }
    }
}
