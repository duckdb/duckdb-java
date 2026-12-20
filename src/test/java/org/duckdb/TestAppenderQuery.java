package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.math.BigDecimal;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;

public class TestAppenderQuery {

    private static long queryLong(Statement stmt, String sql) throws SQLException {
        try (ResultSet rs = stmt.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    public static void test_appender_query_insert() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 VARCHAR)");
            // the default names of the appended rows and of their columns
            try (DuckDBAppender appender = conn.createQueryAppender(
                     "INSERT INTO tab1 SELECT col1 * 2, upper(col2) FROM appended_data WHERE col1 % 2 = 0",
                     new String[] {"INTEGER", "VARCHAR"})) {
                for (int i = 0; i < 10; i++) {
                    appender.beginRow().append(i).append("foo" + i).endRow();
                }
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 0L);
                // the number of the appended rows
                assertEquals(appender.flush(), 10L);
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 5L);
                appender.beginRow().append(10).append("foo10").endRow();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT col1, col2 FROM tab1 ORDER BY col1")) {
                for (int i = 0; i <= 10; i += 2) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), i * 2);
                    assertEquals(rs.getString(2), "FOO" + i);
                }
                assertFalse(rs.next());
            }

            // the names that are quoted in the query
            stmt.execute("TRUNCATE tab1");
            try (DuckDBAppender appender = conn.createQueryAppender(
                     "INSERT INTO tab1 SELECT \"my id\", \"Name\" FROM \"my rows\"",
                     new String[] {"INTEGER", "VARCHAR"}, "my rows", new String[] {"my id", "Name"})) {
                appender.beginRow().append(42).append("foo").endRow();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT col1, col2 FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getString(2), "foo");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_query_upsert() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(id INTEGER PRIMARY KEY, name VARCHAR, updates INTEGER DEFAULT 0)");
            stmt.execute("INSERT INTO tab1 SELECT i, 'old' || i, 0 FROM range(0, 6000) r(i)");
            try (DuckDBAppender appender = conn.createQueryAppender(
                     "INSERT INTO tab1 (id, name) SELECT id, name FROM rows"
                         + " ON CONFLICT (id) DO UPDATE SET name = excluded.name, updates = updates + 1",
                     new String[] {"INTEGER", "VARCHAR"}, "rows", new String[] {"id", "name"})) {
                // the rows of the buffer and of the chunk
                for (int i = 3000; i < 8000; i++) {
                    appender.beginRow().append(i).append("new" + i).endRow();
                }
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1 WHERE name LIKE 'new%'"), 0L);
            }
            try (ResultSet rs = stmt.executeQuery("SELECT count(*), count(*) FILTER (name = 'old' || id), "
                                                  + "count(*) FILTER (name = 'new' || id), sum(updates) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 8000L);
                assertEquals(rs.getLong(2), 3000L);
                assertEquals(rs.getLong(3), 5000L);
                assertEquals(rs.getLong(4), 3000L);
            }
        }
    }

    public static void test_appender_query_merge_update_delete() throws Exception {
        String[] types = new String[] {"INTEGER", "VARCHAR"};
        String[] names = new String[] {"id", "name"};
        String summary =
            "SELECT count(*) || ' ' || count(*) FILTER (name = 'old' || id) || ' ' || "
            + "count(*) FILTER (name = 'new' || id) || ' ' || count(*) FILTER (name = 'NEW' || id) FROM tab1";
        String[][] queries = {
            {"MERGE INTO tab1 USING appended_data a ON tab1.id = a.id WHEN MATCHED THEN UPDATE SET name = a.name"
                 + " WHEN NOT MATCHED THEN INSERT VALUES (a.id, upper(a.name))",
             "8000 3000 3000 2000"},
            {"UPDATE tab1 SET name = a.name FROM appended_data a WHERE tab1.id = a.id", "6000 3000 3000 0"},
            {"DELETE FROM tab1 USING appended_data a WHERE tab1.id = a.id", "3000 3000 0 0"}};
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            for (String[] query : queries) {
                stmt.execute("CREATE OR REPLACE TABLE tab1(id INTEGER PRIMARY KEY, name VARCHAR)");
                stmt.execute("INSERT INTO tab1 SELECT i, 'old' || i FROM range(0, 6000) r(i)");
                try (DuckDBAppender appender = conn.createQueryAppender(query[0], types, null, names)) {
                    for (int i = 3000; i < 8000; i++) {
                        appender.beginRow().append(i).append("new" + i).endRow();
                    }
                }
                try (ResultSet rs = stmt.executeQuery(summary)) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), query[1], query[0]);
                }
            }
        }
    }

    public static void test_appender_query_types() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 INTEGER[], col3 STRUCT(a INTEGER, b VARCHAR),"
                         + " col4 DECIMAL(18, 3), col5 mood, col6 DATE, col7 DOUBLE[2])");
            try (DuckDBAppender appender =
                     conn.createQueryAppender("INSERT INTO tab1 SELECT * FROM appended_data",
                                              new String[] {"INTEGER", "INTEGER[]", "STRUCT(a INTEGER, b VARCHAR)",
                                                            "DECIMAL(18, 3)", "mood", "DATE", "DOUBLE[2]"})) {
                appender.beginRow()
                    .append(1)
                    .append(new int[] {41, 42, 43})
                    .beginStruct()
                    .append(44)
                    .append("foo")
                    .endStruct()
                    .append(new BigDecimal("12345.678"))
                    .append("happy")
                    .append(LocalDate.of(2024, 7, 21))
                    .append(new double[] {1.5, 2.5})
                    .endRow();
                appender.beginRow()
                    .append(2)
                    .appendNull()
                    .appendNull()
                    .appendNull()
                    .appendNull()
                    .appendNull()
                    .appendNull()
                    .endRow();
            }
            try (ResultSet rs = stmt.executeQuery(
                     "SELECT col1, col2::VARCHAR, col3::VARCHAR, col4, col5::VARCHAR, col6, col7::VARCHAR "
                     + "FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
                assertEquals(rs.getString(2), "[41, 42, 43]");
                assertEquals(rs.getString(3), "{'a': 44, 'b': foo}");
                assertEquals(rs.getBigDecimal(4), new BigDecimal("12345.678"));
                assertEquals(rs.getString(5), "happy");
                assertEquals(rs.getObject(6, LocalDate.class), LocalDate.of(2024, 7, 21));
                assertEquals(rs.getString(7), "[1.5, 2.5]");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 2);
                for (int i = 2; i <= 7; i++) {
                    assertNull(rs.getObject(i));
                }
                assertFalse(rs.next());
            }

            // the type of the appended value is checked
            try (DuckDBAppender appender = conn.createQueryAppender(
                     "INSERT INTO tab1 (col1) SELECT col1 FROM appended_data", new String[] {"INTEGER"})) {
                assertThrows(() -> { appender.beginRow().append("foo"); }, SQLException.class);
            }
        }
    }

    // The query is executed when the buffer is full
    public static void test_appender_query_auto_flush() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            long count = DuckDBV2Appender.FLUSH_ROWS;
            stmt.execute("CREATE TABLE tab1(col1 BIGINT)");
            try (DuckDBAppender appender = conn.createQueryAppender(
                     "INSERT INTO tab1 SELECT col1 + 1 FROM appended_data", new String[] {"BIGINT"})) {
                for (long i = 0; i < count + 10; i++) {
                    appender.beginRow().append(i).endRow();
                    if (i == count - 2) {
                        assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 0L);
                    }
                }
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), count);
            }
            assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), count + 10);
            assertEquals(queryLong(stmt, "SELECT sum(col1) FROM tab1"), (count + 10) * (count + 11) / 2);
        }
    }

    public static void test_appender_query_transaction() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             DuckDBConnection other = conn.duplicate(); Statement stmt = conn.createStatement();
             Statement otherStmt = other.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            conn.setAutoCommit(false);
            try (DuckDBAppender appender = conn.createQueryAppender("INSERT INTO tab1 SELECT col1 FROM appended_data",
                                                                    new String[] {"INTEGER"})) {
                conn.rollback();
                for (int i = 0; i < 10; i++) {
                    appender.beginRow().append(i).endRow();
                }
                assertEquals(appender.flush(), 10L);
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 10L);
                assertEquals(queryLong(otherStmt, "SELECT count(*) FROM tab1"), 0L);
                conn.rollback();
                assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 0L);
                conn.rollback();
                for (int i = 0; i < 5; i++) {
                    appender.beginRow().append(i).endRow();
                }
            }
            assertEquals(queryLong(otherStmt, "SELECT count(*) FROM tab1"), 0L);
            conn.commit();
            assertEquals(queryLong(otherStmt, "SELECT count(*) FROM tab1"), 5L);
        }
    }

    public static void test_appender_query_failure() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER PRIMARY KEY)");
            DuckDBAppender appender =
                conn.createQueryAppender("INSERT INTO tab1 SELECT col1 FROM appended_data", new String[] {"INTEGER"});
            appender.beginRow().append(1).endRow().beginRow().append(1).endRow();
            String message = assertThrows(appender::flush, SQLException.class);
            assertTrue(message.contains("Constraint Error"), message);

            // the rows are discarded, the appender can be used
            appender.beginRow().append(2).endRow();
            assertEquals(appender.flush(), 1L);

            appender.beginRow().append(3).endRow().beginRow().append(3).endRow();
            message = assertThrows(appender::close, SQLException.class);
            assertTrue(message.contains("Constraint Error"), message);
            assertTrue(appender.isClosed());

            assertEquals(queryLong(stmt, "SELECT count(*) FROM tab1"), 1L);
            assertEquals(queryLong(stmt, "SELECT col1 FROM tab1"), 2L);
        }
    }

    public static void test_appender_query_default_not_supported() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER DEFAULT 42)");
            try (DuckDBAppender appender = conn.createQueryAppender("INSERT INTO tab1 SELECT col1 FROM appended_data",
                                                                    new String[] {"INTEGER"})) {
                String message = assertThrows(() -> { appender.beginRow().appendDefault(); }, SQLException.class);
                assertTrue(message.contains("default values are only supported when appending to a table"), message);
                appender.append(43).endRow();
            }
            assertEquals(queryLong(stmt, "SELECT col1 FROM tab1"), 43L);
        }
    }

    private static void assertInvalid(DuckDBConnection conn, String expected, String query, String[] types,
                                      String tableName, String[] names) throws Exception {
        String message =
            assertThrows(() -> { conn.createQueryAppender(query, types, tableName, names); }, SQLException.class);
        // the message has the query before the description of the failure
        String description = message.substring(message.indexOf(", message: "));
        assertTrue(description.contains(expected), message);
        assertEquals(conn.appenders.size(), 0);
    }

    public static void test_appender_query_invalid() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            String insert = "INSERT INTO tab1 SELECT col1 FROM appended_data";
            String[] types = new String[] {"INTEGER"};

            // arguments
            assertInvalid(conn, "the query of the appender is not specified", null, types, null, null);
            assertInvalid(conn, "the query of the appender is not specified", "", types, null, null);
            assertInvalid(conn, "the types of the columns of the appender are not specified", insert, null, null, null);
            assertInvalid(conn, "the types of the columns of the appender are not specified", insert, new String[0],
                          null, null);
            assertInvalid(conn, "the type of the column 2 of the appender is not specified", insert,
                          new String[] {"INTEGER", null}, null, null);
            assertInvalid(conn, "1 column types and 2 column names", insert, types, null, new String[] {"a", "b"});
            assertInvalid(conn, "the name of the column 1 of the appender is not specified", insert, types, null,
                          new String[] {null});

            // types
            assertInvalid(conn, "no_such_type", insert, new String[] {"no_such_type"}, null, null);
            assertInvalid(conn, "can not be converted to a DuckDB Type", insert, new String[] {"INTEGER, VARCHAR"},
                          null, null);
            // the type that cannot be appended
            assertInvalid(conn, "unsupported", insert, new String[] {"INTERVAL"}, null, null);

            // query
            String statementError = "must be an INSERT, UPDATE, DELETE or MERGE INTO statement";
            assertInvalid(conn, statementError, "SELECT col1 FROM appended_data", types, null, null);
            assertInvalid(conn, statementError, "CREATE TABLE tab2 AS SELECT col1 FROM appended_data", types, null,
                          null);
            assertInvalid(conn, statementError, "COPY (SELECT col1 FROM appended_data) TO 'out.csv'", types, null,
                          null);
            assertInvalid(conn, "exactly one statement", insert + "; " + insert, types, null, null);
            assertInvalid(conn, "cannot have parameters", "INSERT INTO tab1 SELECT col1 + ? FROM appended_data", types,
                          null, null);
            assertInvalid(conn, "syntax error", "INSERT INTO tab1 SELEC col1 FROM appended_data", types, null, null);
            assertInvalid(conn, "no_such_table", "INSERT INTO no_such_table SELECT col1 FROM appended_data", types,
                          null, null);
            assertInvalid(conn, "no_such_column", "INSERT INTO tab1 SELECT no_such_column FROM appended_data", types,
                          null, null);
            // the name of the appended rows
            assertInvalid(conn, "Table with name appended_data does not exist", insert, types, "rows", null);
            assertInvalid(conn, "already has a common table expression named appended_data",
                          "WITH appended_data AS (SELECT 1 AS col1) " + insert, types, null, null);

            // the connection can be used
            try (DuckDBAppender appender = conn.createQueryAppender(insert, types)) {
                appender.beginRow().append(42).endRow();
            }
            assertEquals(queryLong(stmt, "SELECT col1 FROM tab1"), 42L);
        }
    }

    public static void test_appender_query_closed_on_conn_close() throws Exception {
        try (DuckDBConnection other = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement otherStmt = other.createStatement()) {
            otherStmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            DuckDBConnection conn = other.duplicate();
            DuckDBAppender appender =
                conn.createQueryAppender("INSERT INTO tab1 SELECT col1 FROM appended_data", new String[] {"INTEGER"});
            appender.beginRow().append(42).endRow();
            conn.close();
            assertTrue(appender.isClosed());
            assertEquals(queryLong(otherStmt, "SELECT col1 FROM tab1"), 42L);
        }
    }
}
