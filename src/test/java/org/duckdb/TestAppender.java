package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.Collections.nCopies;
import static org.duckdb.DuckDBHugeInt.HUGE_INT_MAX;
import static org.duckdb.DuckDBHugeInt.HUGE_INT_MIN;
import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.security.SecureRandom;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;

public class TestAppender {

    public static void test_appender_basic() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 VARCHAR)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(Integer.MAX_VALUE).append("foo").endRow();
                assertEquals(appender.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), Integer.MAX_VALUE);
                assertEquals(rs.getString(2), "foo");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_null_basic() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 VARCHAR)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                String str = null;
                appender.beginRow().append(41).append(str).endRow();
                appender.beginRow().append(42).appendNull().endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), 41);
                assertEquals(rs.getString(2), null);
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), 42);
                assertEquals(rs.getString(2), null);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_default() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER DEFAULT 42, col2 VARCHAR DEFAULT 'foo')");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().appendDefault().appendDefault().endRow();
                assertEquals(appender.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getString(2), "foo");
                assertFalse(rs.next());
            }
        }
    }

    private static void assertDefaultRows(Statement stmt, String table, int col1, String col2) throws Exception {
        try (ResultSet rs = stmt.executeQuery("SELECT col1, col2 FROM " + table + " ORDER BY col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getInt(1), 1);
            assertEquals(rs.getString(2), "explicit");
            assertTrue(rs.next());
            assertEquals(rs.getInt(1), col1);
            assertEquals(rs.getString(2), col2);
            assertFalse(rs.next());
        }
    }

    private static void appendDefaultRows(DuckDBAppender appender) throws Exception {
        try {
            appender.beginRow().append(1).append("explicit").endRow();
            appender.beginRow().appendDefault().appendDefault().endRow();
            assertEquals(appender.flush(), 2L);
        } finally {
            appender.close();
        }
    }

    public static void test_appender_default_table_name_case() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE SCHEMA \"Sch1\"");
            stmt.execute("CREATE TABLE \"Sch1\".\"Tab1\"(col1 INTEGER DEFAULT 42, col2 VARCHAR DEFAULT 'foo')");
            // the names are matched like in SQL, regardless of the case
            appendDefaultRows(conn.createAppender("sch1", "tab1"));
            assertDefaultRows(stmt, "\"Sch1\".\"Tab1\"", 42, "foo");
            stmt.execute("DELETE FROM \"Sch1\".\"Tab1\"");
            appendDefaultRows(conn.createAppender("MEMORY", "SCH1", "TAB1"));
            assertDefaultRows(stmt, "\"Sch1\".\"Tab1\"", 42, "foo");
        }
    }

    public static void test_appender_default_same_table_name() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            // the tables with the same name have different default values
            stmt.execute("CREATE TABLE main.tab1(col1 INTEGER DEFAULT 42, col2 VARCHAR DEFAULT 'foo')");
            stmt.execute("CREATE SCHEMA sch1");
            stmt.execute("CREATE TABLE sch1.tab1(col1 INTEGER DEFAULT 43, col2 VARCHAR DEFAULT 'bar')");
            stmt.execute("ATTACH ':memory:' AS db1");
            stmt.execute("CREATE TABLE db1.main.tab1(col1 INTEGER DEFAULT 44, col2 VARCHAR DEFAULT 'baz')");

            appendDefaultRows(conn.createAppender("tab1"));
            assertDefaultRows(stmt, "memory.main.tab1", 42, "foo");
            appendDefaultRows(conn.createAppender("sch1", "tab1"));
            assertDefaultRows(stmt, "memory.sch1.tab1", 43, "bar");
            appendDefaultRows(conn.createAppender("db1", "main", "tab1"));
            assertDefaultRows(stmt, "db1.main.tab1", 44, "baz");

            // the temporary table is the one that the name without a schema is resolved to
            stmt.execute("CREATE TEMPORARY TABLE tab1(col1 INTEGER DEFAULT 45, col2 VARCHAR DEFAULT 'boo')");
            appendDefaultRows(conn.createAppender("tab1"));
            assertDefaultRows(stmt, "temp.main.tab1", 45, "boo");
            assertDefaultRows(stmt, "memory.main.tab1", 42, "foo");
        }
    }

    public static void test_appender_default_all_rows() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER DEFAULT 42, col2 VARCHAR DEFAULT 'foo', col3 INTEGER, "
                         + "col4 VARCHAR DEFAULT 'bar')");
            // more rows than a chunk has
            int count = (1 << 12) + 7;
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                for (int i = 0; i < count; i++) {
                    // col1 and col2 have the default values in all the rows, col3 has the NULL default
                    appender.beginRow().appendDefault().appendDefault();
                    if (i % 2 == 0) {
                        appender.append(i);
                    } else {
                        appender.appendDefault();
                    }
                    appender.append("row" + i).endRow();
                }
                appender.flush();
                // all the columns have the default values
                appender.beginRow().appendDefault().appendDefault().appendDefault().appendDefault().endRow();
                appender.beginRow().appendDefault().appendDefault().appendDefault().appendDefault().endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (ResultSet rs = stmt.executeQuery(
                     "SELECT count(*), count(*) FILTER (col1 = 42 AND col2 = 'foo'), count(col3), sum(col3), "
                     + "count(*) FILTER (col4 = 'bar'), count(DISTINCT col4) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), count + 2L);
                assertEquals(rs.getLong(2), count + 2L);
                long evenCount = (count + 1) / 2;
                assertEquals(rs.getLong(3), evenCount);
                assertEquals(rs.getLong(4), evenCount * (evenCount - 1));
                assertEquals(rs.getLong(5), 2L);
                assertEquals(rs.getLong(6), count + 1L);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_default_some_rows() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(id INTEGER, col1 INTEGER DEFAULT 42, col2 VARCHAR DEFAULT 'foo', "
                         + "col3 VARCHAR[] DEFAULT ['bar', 'baz'], col4 DECIMAL(10,2) DEFAULT 1.5)");
            int count = (1 << 11) + 100;
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                for (int i = 0; i < count; i++) {
                    appender.beginRow().append(i);
                    if (i % 3 == 0) {
                        appender.appendDefault();
                    } else {
                        appender.append(i);
                    }
                    if (i % 5 == 0) {
                        appender.append("row" + i);
                    } else {
                        appender.appendDefault();
                    }
                    if (i % 2 == 0) {
                        appender.appendDefault();
                    } else {
                        appender.appendNull();
                    }
                    if (i == 7) {
                        appender.append(new BigDecimal("7.25"));
                    } else {
                        appender.appendDefault();
                    }
                    appender.endRow();
                }
            }

            try (ResultSet rs = stmt.executeQuery("SELECT id, col1, col2, col3::VARCHAR, col4 FROM tab1 ORDER BY id")) {
                for (int i = 0; i < count; i++) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), i);
                    assertEquals(rs.getInt(2), i % 3 == 0 ? 42 : i);
                    assertEquals(rs.getString(3), i % 5 == 0 ? "row" + i : "foo");
                    assertEquals(rs.getString(4), i % 2 == 0 ? "[bar, baz]" : null);
                    assertEquals(rs.getBigDecimal(5), new BigDecimal(i == 7 ? "7.25" : "1.50"));
                }
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_default_volatile() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE SEQUENCE seq1");
            stmt.execute("CREATE TABLE tab1(id BIGINT DEFAULT nextval('seq1'), col1 VARCHAR, "
                         + "col2 UUID DEFAULT uuid(), col3 TIMESTAMP DEFAULT now())");
            int count = (1 << 11) + 100;
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                // the default values are evaluated for every row
                for (int i = 0; i < count; i++) {
                    appender.beginRow().appendDefault().append("all").appendDefault().appendDefault().endRow();
                }
                appender.flush();
                // also when only some of the rows have them
                for (int i = 0; i < count; i++) {
                    appender.beginRow();
                    if (i % 2 == 0) {
                        appender.appendDefault();
                    } else {
                        appender.append(-1L - i);
                    }
                    appender.append("some").appendDefault().appendDefault().endRow();
                }
                appender.flush();
            }

            try (ResultSet rs = stmt.executeQuery(
                     "SELECT col1, count(*), count(DISTINCT id), min(id), max(id), count(DISTINCT col2), "
                     + "count(col3) FROM tab1 GROUP BY col1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "all");
                assertEquals(rs.getLong(2), (long) count);
                assertEquals(rs.getLong(3), (long) count);
                assertEquals(rs.getLong(4), 1L);
                assertEquals(rs.getLong(5), (long) count);
                assertEquals(rs.getLong(6), (long) count);
                assertEquals(rs.getLong(7), (long) count);
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "some");
                assertEquals(rs.getLong(2), (long) count);
                assertEquals(rs.getLong(3), (long) count);
                assertEquals(rs.getLong(4), (long) -count);
                assertEquals(rs.getLong(5), count + count / 2L);
                assertEquals(rs.getLong(6), (long) count);
                assertEquals(rs.getLong(7), (long) count);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_default_not_null() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER NOT NULL, col2 VARCHAR DEFAULT 'foo')");
            // the column has no default value
            DuckDBAppender appender = conn.createAppender("tab1");
            appender.beginRow().appendDefault().appendDefault().endRow();
            String message = assertThrows(appender::flush, SQLException.class);
            assertTrue(message.contains("NOT NULL constraint failed"), message);
            appender.close();

            try (DuckDBAppender appender2 = conn.createAppender("tab1")) {
                appender2.beginRow().append(42).appendDefault().endRow();
                assertEquals(appender2.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT col1, col2 FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getString(2), "foo");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_generated_column() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 INTEGER GENERATED ALWAYS AS (col1 * 2), col3 VARCHAR)");
            // the values of the generated column are not appended
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(41).append("foo").endRow();
                appender.beginRow().append(42).append("bar").endRow();
                assertEquals(appender.flush(), 2L);
                appender.beginRow().append(43).appendNull().endRow();
                // a row has two values
                appender.beginRow().append(44).append("baz");
                assertThrows(() -> { appender.append(88); }, SQLException.class);
                appender.endRow();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT col1, col2, col3 FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 41);
                assertEquals(rs.getInt(2), 82);
                assertEquals(rs.getString(3), "foo");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getInt(2), 84);
                assertEquals(rs.getString(3), "bar");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 43);
                assertEquals(rs.getInt(2), 86);
                assertNull(rs.getString(3));
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 44);
                assertEquals(rs.getInt(2), 88);
                assertEquals(rs.getString(3), "baz");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_generated_column_default() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            // the generated columns come before the columns with the default values
            stmt.execute("CREATE TABLE tab1(gen1 INTEGER GENERATED ALWAYS AS (col1 + 1) VIRTUAL, "
                         + "col1 INTEGER DEFAULT 42, gen2 VARCHAR AS (col2 || 'bar'), col2 VARCHAR DEFAULT 'foo', "
                         + "col3 INTEGER)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().appendDefault().appendDefault().appendDefault().endRow();
                appender.beginRow().append(1).append("baz").append(2).endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT gen1, col1, gen2, col2, col3 FROM tab1 ORDER BY col1 DESC")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 43);
                assertEquals(rs.getInt(2), 42);
                assertEquals(rs.getString(3), "foobar");
                assertEquals(rs.getString(4), "foo");
                assertNull(rs.getObject(5));
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 2);
                assertEquals(rs.getInt(2), 1);
                assertEquals(rs.getString(3), "bazbar");
                assertEquals(rs.getString(4), "baz");
                assertEquals(rs.getInt(5), 2);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_boolean() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INT, col2 BOOLEAN)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(41).append(true).endRow();
                appender.beginRow().append(42).append(false).endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getBoolean(2), true);
                assertTrue(rs.next());
                assertEquals(rs.getBoolean(2), false);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_unsigned() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INT, col2 UTINYINT, col3 USMALLINT, col4 UINTEGER, col5 UBIGINT)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow()
                    .append(41)
                    .append((byte) -1)
                    .append((short) -1)
                    .append(-1)
                    .append((long) -1)
                    .endRow();
                appender.beginRow()
                    .append(42)
                    .append((byte) -2)
                    .append((short) -2)
                    .append(-2)
                    .append((long) -2)
                    .endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getShort(2), (short) ((1 << 8) - 1));
                assertEquals(rs.getInt(3), (1 << 16) - 1);
                assertEquals(rs.getLong(4), (1L << 32) - 1);
                assertEquals(rs.getObject(5, BigInteger.class),
                             BigInteger.ONE.shiftLeft(64).subtract(BigInteger.valueOf(1)));
                assertTrue(rs.next());
                assertEquals(rs.getShort(2), (short) ((1 << 8) - 2));
                assertEquals(rs.getInt(3), (1 << 16) - 2);
                assertEquals(rs.getLong(4), (1L << 32) - 2);
                assertEquals(rs.getObject(5, BigInteger.class),
                             BigInteger.ONE.shiftLeft(64).subtract(BigInteger.valueOf(2)));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_uuid() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1(col1 INT, col2 UUID)");
            UUID uuid1 = UUID.fromString("777dfbdb-83e7-40f5-ae1b-e12215bdd798");
            UUID uuid2 = UUID.fromString("b8708825-3b58-45a1-9a6e-dab053c3f387");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(1).append(uuid1).endRow();
                appender.beginRow().append(2).append(uuid2).endRow();
                assertEquals(appender.flush(), 2L);
            }

            try (DuckDBResultSet rs =
                     stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1").unwrap(DuckDBResultSet.class)) {
                assertTrue(rs.next());
                assertEquals(rs.getUuid(2), uuid1);
                assertEquals(rs.getObject(2, UUID.class), uuid1);
                assertTrue(rs.next());
                assertEquals(rs.getUuid(2), uuid2);
                assertEquals(rs.getObject(2, UUID.class), uuid2);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_long_string() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 VARCHAR)");

            String inlineStr = "foobar";
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 1 << 10; i++) {
                sb.append(i);
            }
            String longStr = sb.toString();
            String emptyStr = "";

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(41).append(inlineStr).endRow();
                appender.beginRow().append(42).append(longStr).endRow();
                appender.beginRow().append(43).append(emptyStr).endRow();
                assertEquals(appender.flush(), 3L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getString(2), inlineStr);
                assertTrue(rs.next());
                assertEquals(rs.getString(2), longStr);
                assertTrue(rs.next());
                assertEquals(rs.getString(2), emptyStr);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_huge_integer() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 HUGEINT, col3 UHUGEINT)");

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(41).append(HUGE_INT_MIN).append(BigInteger.ZERO).endRow();
                appender.beginRow().append(42).append(HUGE_INT_MIN.add(BigInteger.ONE)).append(BigInteger.ONE).endRow();
                appender.beginRow().append(43).append(HUGE_INT_MAX).append(HUGE_INT_MAX).endRow();
                appender.beginRow()
                    .append(44)
                    .append(HUGE_INT_MAX.subtract(BigInteger.ONE))
                    .append(HUGE_INT_MAX.subtract(BigInteger.ONE))
                    .endRow();
                assertEquals(appender.flush(), 4L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(2, BigInteger.class), HUGE_INT_MIN);
                assertEquals(rs.getObject(3, BigInteger.class), BigInteger.ZERO);
                assertTrue(rs.next());
                assertEquals(rs.getObject(2, BigInteger.class), HUGE_INT_MIN.add(BigInteger.ONE));
                assertEquals(rs.getObject(3, BigInteger.class), BigInteger.ONE);
                assertTrue(rs.next());
                assertEquals(rs.getObject(2, BigInteger.class), HUGE_INT_MAX);
                assertEquals(rs.getObject(3, BigInteger.class), HUGE_INT_MAX);
                assertTrue(rs.next());
                assertEquals(rs.getObject(2, BigInteger.class), HUGE_INT_MAX.subtract(BigInteger.ONE));
                assertEquals(rs.getObject(3, BigInteger.class), HUGE_INT_MAX.subtract(BigInteger.ONE));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_timestamp_local() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute(
                "CREATE TABLE tab1(col1 INT, col2 TIMESTAMP_S, col3 TIMESTAMP_MS, col4 TIMESTAMP, col5 TIMESTAMP_NS)");

            LocalDateTime ldt = LocalDateTime.of(2025, 6, 25, 12, 34, 45, 678901234);
            java.util.Date dt = java.util.Date.from(ldt.toInstant(UTC));

            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES(?, ?, ?, ?, ?)")) {
                ps.setInt(1, 41);
                ps.setObject(2, ldt);
                ps.setObject(3, ldt);
                ps.setObject(4, ldt);
                ps.setObject(5, ldt);
                ps.execute();
            }

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(42).append(ldt).append(ldt).append(ldt).append(ldt).endRow();
                appender.beginRow().append(43).append(dt).append(dt).append(dt).append(dt).endRow();
                assertEquals(appender.flush(), 2L);
            }

            // todo: check rounding rules
            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 41);
                assertEquals(rs.getObject(2, LocalDateTime.class).toString(), "2025-06-25T12:34:46");
                assertEquals(rs.getObject(3, LocalDateTime.class).toString(), "2025-06-25T12:34:45.679");
                assertEquals(rs.getObject(4, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678901");
                assertEquals(rs.getObject(5, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678901234");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getObject(2, LocalDateTime.class).toString(), "2025-06-25T12:34:45");
                assertEquals(rs.getObject(3, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678");
                assertEquals(rs.getObject(4, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678901");
                assertEquals(rs.getObject(5, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678901234");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 43);
                assertEquals(rs.getObject(2, LocalDateTime.class).toString(), "2025-06-25T12:34:45");
                assertEquals(rs.getObject(3, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678");
                assertEquals(rs.getObject(4, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678");
                assertEquals(rs.getObject(5, LocalDateTime.class).toString(), "2025-06-25T12:34:45.678");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_timestamp_tz() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone activeTimeZone = TimeZone.getTimeZone("Europe/Sofia");
        TimeZone.setDefault(activeTimeZone);
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 TIMESTAMP WITH TIME ZONE)");

            OffsetDateTime odt = OffsetDateTime.of(2025, 6, 25, 12, 34, 45, 678901234, ZoneOffset.ofHours(8));

            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES(?, ?)")) {
                ps.setInt(1, 41);
                ps.setObject(2, odt);
                ps.execute();
            }

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(42).append(odt).endRow();
                assertEquals(appender.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 41);
                assertEquals(rs.getObject(2, LocalDateTime.class).toString(), "2025-06-25T07:34:45.678901");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getObject(2, LocalDateTime.class).toString(), "2025-06-25T07:34:45.678901");
                assertFalse(rs.next());
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_appender_time_local() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 TIME)");

            LocalTime lt = LocalTime.of(12, 34, 45, 678901234);

            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES(?, ?)")) {
                ps.setInt(1, 41);
                ps.setObject(2, lt);
                ps.execute();
            }

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(42).append(lt).endRow();
                assertEquals(appender.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 41);
                assertEquals(rs.getObject(2, Time.class).toString(), "12:34:45");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getObject(2, Time.class).toString(), "12:34:45");
                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_time_tz() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone activeTimeZone = TimeZone.getTimeZone("Europe/Sofia");
        TimeZone.setDefault(activeTimeZone);
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 TIME WITH TIME ZONE)");

            ZoneId zoneId = ZoneId.of("Australia/Melbourne");
            LocalDateTime ldt = LocalDateTime.of(2025, 6, 25, 12, 34, 45, 678901234);
            ZoneOffset zoneOffset = zoneId.getRules().getOffset(ldt.toInstant(UTC));
            OffsetTime ot = ldt.toLocalTime().atOffset(zoneOffset);
            Instant instant = ldt.toInstant(zoneOffset);
            Calendar cal = new GregorianCalendar();
            cal.setTimeZone(TimeZone.getTimeZone(zoneId));
            cal.setTime(java.util.Date.from(instant));

            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES(?, ?)")) {
                ps.setInt(1, 41);
                ps.setTime(2, Time.valueOf(ldt.toLocalTime()), cal);
                ps.execute();
            }

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(42).append(ot).endRow();
                assertEquals(appender.flush(), 1L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 41);
                assertEquals(rs.getObject(2, Time.class).toString(), "20:34:45");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getObject(2, Time.class).toString(), "12:34:45");
                assertFalse(rs.next());
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    private static long countRows(Statement stmt, String table) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    public static void test_appender_basic_auto_flush() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            int count = (int) DuckDBV2Appender.FLUSH_ROWS; // one flush
            int tail = (1 << 12) + 16;                     // flushed on close

            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 VARCHAR)");
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "tab1")) {
                for (int i = 0; i < count + tail; i++) {
                    appender.beginRow().append(Integer.MAX_VALUE - i).append("foo" + i).endRow();
                    if (i == count - 2) {
                        // the rows are buffered
                        assertEquals(countRows(stmt, "tab1"), 0L);
                    }
                }

                try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1 DESC")) {
                    for (int i = 0; i < count; i++) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), Integer.MAX_VALUE - i);
                        assertEquals(rs.getString(2), "foo" + i);
                    }
                    assertFalse(rs.next());
                }
            }

            assertEquals(countRows(stmt, "tab1"), (long) (count + tail));
        }
    }

    // The buffer of the wide rows is flushed by its size
    public static void test_appender_auto_flush_size() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            long vectorSize = DuckDBBindings.duckdb_vector_size();
            // 5 chunks of the strings are larger than the threshold
            int strLen = (int) (DuckDBV2Appender.FLUSH_BYTES / (4 * vectorSize));
            int strCount = (int) (5 * vectorSize) + 16;
            assertTrue(strCount < DuckDBV2Appender.FLUSH_ROWS);
            String str = String.join("", nCopies(strLen, "x"));

            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 VARCHAR)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                for (int i = 0; i < strCount; i++) {
                    appender.beginRow().append(i).append(str).endRow();
                }
                long flushed = countRows(stmt, "tab1");
                assertTrue(flushed > 0 && flushed <= 5 * vectorSize, "flushed strings: " + flushed);
                assertEquals(flushed % vectorSize, 0L);
            }
            try (ResultSet rs = stmt.executeQuery("SELECT count(*), sum(col1), sum(length(col2)) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), (long) strCount);
                assertEquals(rs.getLong(2), (long) strCount * (strCount - 1) / 2);
                assertEquals(rs.getLong(3), (long) strCount * strLen);
            }

            // 3 chunks of the lists are larger than the threshold
            int[] list = new int[(int) (DuckDBV2Appender.FLUSH_BYTES / (2 * vectorSize * Integer.BYTES))];
            int listCount = (int) (3 * vectorSize) + 16;
            for (int i = 0; i < list.length; i++) {
                list[i] = i;
            }

            stmt.execute("CREATE TABLE tab2(col1 INTEGER, col2 INTEGER[])");
            try (DuckDBAppender appender = conn.createAppender("tab2")) {
                for (int i = 0; i < listCount; i++) {
                    appender.beginRow().append(i).append(list).endRow();
                }
                long flushed = countRows(stmt, "tab2");
                assertTrue(flushed > 0 && flushed <= 3 * vectorSize, "flushed lists: " + flushed);
                assertEquals(flushed % vectorSize, 0L);
            }
            try (ResultSet rs =
                     stmt.executeQuery("SELECT count(*), sum(col1), sum(len(col2)), sum(col2[-1]) FROM tab2")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), (long) listCount);
                assertEquals(rs.getLong(2), (long) listCount * (listCount - 1) / 2);
                assertEquals(rs.getLong(3), (long) listCount * list.length);
                assertEquals(rs.getLong(4), (long) listCount * (list.length - 1));
            }
        }
    }

    // The flush writes the rows of the buffer and the rows of the chunk
    public static void test_appender_flush_buffered_rows() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                assertEquals(appender.flush(), 0L);
                for (int i = 0; i < 5000; i++) {
                    appender.beginRow().append(i).endRow();
                }
                assertEquals(countRows(stmt, "tab1"), 0L);
                assertEquals(appender.flush(), 5000L);
                assertEquals(countRows(stmt, "tab1"), 5000L);
                assertEquals(appender.flush(), 0L);
                appender.beginRow().append(5000).endRow();
                assertEquals(appender.flush(), 1L);
            }
            assertEquals(countRows(stmt, "tab1"), 5001L);
        }
    }

    public static void test_appender_close_reports_failure() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER PRIMARY KEY)");
            for (int count : new int[] {10, 5000}) {
                DuckDBAppender appender = conn.createAppender("tab1");
                for (int i = 0; i < count; i++) {
                    appender.beginRow().append(i / 2).endRow();
                }
                String message = assertThrows(appender::close, SQLException.class);
                assertTrue(message.contains("Constraint Error"), message);
                assertTrue(appender.isClosed());
                // the appender is closed once
                appender.close();
                assertEquals(countRows(stmt, "tab1"), 0L);
            }
            // the failure is reported by try-with-resources
            assertThrows(() -> {
                try (DuckDBAppender appender = conn.createAppender("tab1")) {
                    appender.beginRow().append(1).endRow().beginRow().append(1).endRow();
                }
            }, SQLException.class);
            assertEquals(countRows(stmt, "tab1"), 0L);
        }
    }

    // The rows that cannot be written are discarded, the appender can be used after that
    public static void test_appender_failed_flush_discards_rows() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER PRIMARY KEY)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                // the rows of the buffer and of the chunk
                for (int i = 0; i < 5000; i++) {
                    appender.beginRow().append(i == 4999 ? 0 : i).endRow();
                }
                String message = assertThrows(appender::flush, SQLException.class);
                assertTrue(message.contains("Constraint Error"), message);
                assertEquals(appender.flush(), 0L);
                assertEquals(countRows(stmt, "tab1"), 0L);

                appender.beginRow().append(41).endRow().beginRow().append(42).endRow();
                assertEquals(appender.flush(), 2L);
                appender.beginRow().append(43).endRow();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT count(*), min(col1), max(col1) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 3L);
                assertEquals(rs.getInt(2), 41);
                assertEquals(rs.getInt(3), 43);
            }
        }
    }

    public static void test_appender_failed_auto_flush_discards_rows() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            int count = (int) DuckDBV2Appender.FLUSH_ROWS;
            stmt.execute("CREATE TABLE tab1(col1 INTEGER PRIMARY KEY)");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                for (int i = 0; i < count - 1; i++) {
                    appender.beginRow().append(i == 5 ? 4 : i).endRow();
                }
                // the last row of the buffer is appended, the failure of the flush is reported
                appender.beginRow().append(count - 1);
                String message = assertThrows(appender::endRow, SQLException.class);
                assertTrue(message.contains("Constraint Error"), message);
                assertEquals(countRows(stmt, "tab1"), 0L);

                // the appender is ready for a new row
                for (int i = 0; i < 5000; i++) {
                    appender.beginRow().append(count + i).endRow();
                }
            }
            try (ResultSet rs = stmt.executeQuery("SELECT count(*), min(col1), max(col1) FROM tab1")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 5000L);
                assertEquals(rs.getInt(2), count);
                assertEquals(rs.getInt(3), count + 4999);
            }
        }
    }

    // The completed rows are written when the appender is closed, the row that is not completed is discarded
    public static void test_appender_close_incomplete_row() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER[], col2 VARCHAR, col3 INTEGER)");
            for (int count : new int[] {2, 5000}) {
                stmt.execute("TRUNCATE tab1");
                try (DuckDBAppender appender = conn.createAppender("tab1")) {
                    for (int i = 0; i < count; i++) {
                        appender.beginRow().append(new int[] {i, i + 1}).append("foo" + i).append(i).endRow();
                    }
                    appender.beginRow().append(new int[] {-1, -2, -3}).append("a string that is not inlined");
                }
                try (ResultSet rs = stmt.executeQuery("SELECT count(*), sum(col1[1]), sum(col1[2]), sum(len(col1)), "
                                                      + "count(*) FILTER (col2 = 'foo' || col3) FROM tab1")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getLong(1), (long) count);
                    assertEquals(rs.getLong(2), (long) count * (count - 1) / 2);
                    assertEquals(rs.getLong(3), (long) count * (count + 1) / 2);
                    assertEquals(rs.getLong(4), 2L * count);
                    assertEquals(rs.getLong(5), (long) count);
                }
            }
        }
    }

    // Another thread, that closes the appender, writes the rows that are buffered
    public static void test_appender_close_from_another_thread() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            long vectorSize = DuckDBBindings.duckdb_vector_size();
            stmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            DuckDBAppender appender = conn.createAppender("tab1");
            for (int i = 0; i < 2 * vectorSize; i++) {
                appender.beginRow().append(i).endRow();
            }
            AtomicBoolean closed = new AtomicBoolean(false);
            Thread th = new Thread(() -> {
                try {
                    appender.close();
                    closed.set(true);
                } catch (SQLException e) {
                    e.printStackTrace();
                }
            });
            th.start();
            th.join();
            assertTrue(closed.get());
            assertTrue(appender.isClosed());
            assertEquals(countRows(stmt, "tab1"), 2 * vectorSize);
        }
    }

    // The rows are written in the transaction of the connection, that is started by the appender
    public static void test_appender_transaction() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             DuckDBConnection other = conn.duplicate(); Statement stmt = conn.createStatement();
             Statement otherStmt = other.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            conn.setAutoCommit(false);

            // no statement is executed before the appender is used
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                for (int i = 0; i < 5000; i++) {
                    appender.beginRow().append(i).endRow();
                }
                assertEquals(appender.flush(), 5000L);
                assertEquals(countRows(stmt, "tab1"), 5000L);
                assertEquals(countRows(otherStmt, "tab1"), 0L);
                conn.rollback();
                assertEquals(countRows(stmt, "tab1"), 0L);
                conn.rollback();

                // the flush of the buffer
                for (int i = 0; i < DuckDBV2Appender.FLUSH_ROWS; i++) {
                    appender.beginRow().append(i).endRow();
                }
                assertEquals(countRows(otherStmt, "tab1"), 0L);
                assertEquals(countRows(stmt, "tab1"), DuckDBV2Appender.FLUSH_ROWS);
                conn.rollback();
                assertEquals(countRows(stmt, "tab1"), 0L);
                conn.rollback();

                // the flush on close
                for (int i = 0; i < 10; i++) {
                    appender.beginRow().append(i).endRow();
                }
            }
            assertEquals(countRows(otherStmt, "tab1"), 0L);
            conn.commit();
            assertEquals(countRows(otherStmt, "tab1"), 10L);

            // every flush is committed in the auto-commit mode
            conn.setAutoCommit(true);
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(10).endRow();
                assertEquals(appender.flush(), 1L);
                assertEquals(countRows(otherStmt, "tab1"), 11L);
            }
        }
    }

    // The rows of the transaction, that is not committed, are not written when the connection is closed
    public static void test_appender_transaction_not_committed() throws Exception {
        try (DuckDBConnection other = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement otherStmt = other.createStatement()) {
            otherStmt.execute("CREATE TABLE tab1(col1 INTEGER)");
            try (DuckDBConnection conn = other.duplicate()) {
                conn.setAutoCommit(false);
                DuckDBAppender appender = conn.createAppender("tab1");
                for (int i = 0; i < 5000; i++) {
                    appender.beginRow().append(i).endRow();
                }
                appender.flush();
                appender.beginRow().append(5000).endRow();
            }
            assertEquals(countRows(otherStmt, "tab1"), 0L);
        }
    }

    public static void test_appender_numbers() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            // int8, int4, int2, int1, float8, float4
            stmt.execute("CREATE TABLE numbers (a BIGINT, b INTEGER, c SMALLINT, d TINYINT, e DOUBLE, f FLOAT)");
            try (DuckDBAppender appender = conn.createAppender("numbers")) {
                int count = 50;
                for (int i = 0; i < count; i++) {
                    appender.beginRow()
                        .append(Long.MAX_VALUE - i)
                        .append(Integer.MAX_VALUE - i)
                        .append((short) (Short.MAX_VALUE - i))
                        .append((byte) (Byte.MAX_VALUE - i))
                        .append((double) i)
                        .append((float) i)
                        .endRow();
                }
                assertEquals(appender.flush(), (long) count);
            }

            try (ResultSet rs =
                     stmt.executeQuery("SELECT max(a), max(b), max(c), max(d), max(e), max(f) FROM numbers")) {
                assertFalse(rs.isClosed());
                assertTrue(rs.next());

                long resA = rs.getLong(1);
                assertEquals(resA, Long.MAX_VALUE);

                int resB = rs.getInt(2);
                assertEquals(resB, Integer.MAX_VALUE);

                short resC = rs.getShort(3);
                assertEquals(resC, Short.MAX_VALUE);

                byte resD = rs.getByte(4);
                assertEquals(resD, Byte.MAX_VALUE);

                double resE = rs.getDouble(5);
                assertEquals(resE, 49.0d);

                float resF = rs.getFloat(6);
                assertEquals(resF, 49.0f);
            }
        }
    }

    public static void test_appender_date() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            LocalDate ld1 = LocalDate.now();
            // TODO: https://github.com/duckdb/duckdb-java/issues/200
            LocalDate ld2 = LocalDate.of(/*-*/ 23434, 3, 5);
            LocalDate ld3 = LocalDate.of(1970, 1, 1);
            LocalDate ld4 = LocalDate.of(11111, 12, 31);
            LocalDate ld5 = LocalDate.of(999999999, 12, 31);

            stmt.execute("CREATE TABLE date_only (id INT4, a DATE)");
            try (DuckDBAppender appender = conn.createAppender("date_only")) {
                appender.beginRow()
                    .append(1)
                    .appendEpochDays((int) ld1.toEpochDay())
                    .endRow()
                    .beginRow()
                    .append(2)
                    .append(ld2)
                    .endRow()
                    .beginRow()
                    .append(3)
                    .append(ld3)
                    .endRow()
                    .beginRow()
                    .append(4)
                    .append(ld4)
                    .endRow()
                    .beginRow()
                    .append(5);
                assertThrows(() -> { appender.append(ld5); }, SQLException.class);
                long count = appender.append(ld4).endRow().flush();
                assertEquals(count, 5L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT a FROM date_only ORDER BY id")) {
                assertFalse(rs.isClosed());

                assertTrue(rs.next());
                LocalDate res1 = rs.getObject(1, LocalDate.class);
                assertEquals(res1, ld1);

                assertTrue(rs.next());
                LocalDate res2 = rs.getObject(1, LocalDate.class);
                assertEquals(res2, ld2);

                assertTrue(rs.next());
                LocalDate res3 = rs.getObject(1, LocalDate.class);
                assertEquals(res3, ld3);

                assertTrue(rs.next());
                LocalDate res4 = rs.getObject(1, LocalDate.class);
                assertEquals(res4, ld4);

                assertTrue(rs.next());
                LocalDate res5 = rs.getObject(1, LocalDate.class);
                assertEquals(res5, ld4);

                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_string_with_emoji() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE data (id INTEGER, str_value VARCHAR(10))");
            String expectedValue = "\u4B54\uD86D\uDF7C\uD83D\uDD25\uD83D\uDE1C";
            char cjk1 = '\u4b54';
            char cjk2 = '\u5b57';

            try (DuckDBAppender appender = conn.createAppender("data")) {
                appender.beginRow().append(1).append(expectedValue).endRow();
                // append char
                appender.beginRow().append(2).append(cjk1).endRow();
                // append char array
                appender.beginRow().append(3).append(new char[] {cjk1, cjk2}).endRow();
                assertEquals(appender.flush(), 3L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT str_value FROM data ORDER BY id")) {
                assertTrue(rs.next());
                String row1 = rs.getString(1);
                assertEquals(row1, expectedValue);

                assertTrue(rs.next());
                String row2 = rs.getString(1);
                assertEquals(row2, String.valueOf(cjk1));

                assertTrue(rs.next());
                String row3 = rs.getString(1);
                assertEquals(row3, String.valueOf(new char[] {cjk1, cjk2}));

                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_table_does_not_exist() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class)) {
            assertThrows(() -> { conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data"); }, SQLException.class);
        }
    }

    public static void test_appender_table_deleted() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE data (a INTEGER)");
            try (DuckDBAppender appender =
                     conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data").beginRow().append(1).endRow()) {
                stmt.execute("DROP TABLE data");
                appender.beginRow().append(2).endRow();
                assertThrows(appender::flush, SQLException.class);
            }
        }
    }

    public static void test_appender_append_too_many_columns() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE data (a INTEGER)");

            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data")) {
                assertThrows(() -> { appender.beginRow().append(1).append(2).flush(); }, SQLException.class);
            }
        }
    }

    public static void test_appender_append_too_few_columns() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE data (a INTEGER, b INTEGER)");
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data")) {
                assertThrows(() -> { appender.beginRow().append(1).endRow(); }, SQLException.class);
            }
        }
    }

    public static void test_appender_type_mismatch() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE data (a INTEGER)");
            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data")) {
                assertThrows(() -> { appender.beginRow().append("str"); }, SQLException.class);
            }
        }
    }

    public static void test_appender_null_integer() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE data (a INTEGER)");

            try (DuckDBAppender appender = conn.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "data")) {
                long count = appender.beginRow().appendNull().endRow().flush();
                assertEquals(count, 1L);
            }

            try (ResultSet results = stmt.executeQuery("SELECT * FROM data")) {
                assertTrue(results.next());
                // java.sql.ResultSet.getInt(int) returns 0 if the value is NULL
                assertEquals(0, results.getInt(1));
                assertTrue(results.wasNull());
            }
        }
    }

    public static void test_appender_decimal() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            BigDecimal bigdec16 = new BigDecimal("12.34").setScale(2);
            BigDecimal bigdec32 = new BigDecimal("1234.5678").setScale(4);
            BigDecimal bigdec64 = new BigDecimal("123456789012.345678").setScale(6);
            BigDecimal bigdec128 = new BigDecimal("123456789012345678.90123456789012345678").setScale(20);
            BigDecimal negbigdec16 = new BigDecimal("-12.34").setScale(2);
            BigDecimal negbigdec32 = new BigDecimal("-1234.5678").setScale(4);
            BigDecimal negbigdec64 = new BigDecimal("-123456789012.345678").setScale(6);
            BigDecimal negbigdec128 = new BigDecimal("-123456789012345678.90123456789012345678").setScale(20);
            BigDecimal smallbigdec16 = new BigDecimal("-1.34").setScale(2);
            BigDecimal smallbigdec32 = new BigDecimal("-123.5678").setScale(4);
            BigDecimal smallbigdec64 = new BigDecimal("-12345678901.345678").setScale(6);
            BigDecimal smallbigdec128 = new BigDecimal("-12345678901234567.90123456789012345678").setScale(20);
            BigDecimal intbigdec16 = new BigDecimal("-1").setScale(2);
            BigDecimal intbigdec32 = new BigDecimal("-123").setScale(4);
            BigDecimal intbigdec64 = new BigDecimal("-12345678901").setScale(6);
            BigDecimal intbigdec128 = new BigDecimal("-12345678901234567").setScale(20);
            BigDecimal onebigdec16 = new BigDecimal("1").setScale(2);
            BigDecimal onebigdec32 = new BigDecimal("1").setScale(4);
            BigDecimal onebigdec64 = new BigDecimal("1").setScale(6);
            BigDecimal onebigdec128 = new BigDecimal("1").setScale(20);

            stmt.execute(
                "CREATE TABLE decimals (id INT4, a DECIMAL(4,2), b DECIMAL(8,4), c DECIMAL(18,6), d DECIMAL(38,20))");

            try (DuckDBAppender appender = conn.createAppender("decimals")) {
                long count = appender.beginRow()
                                 .append(1)
                                 .append(bigdec16)
                                 .append(bigdec32)
                                 .append(bigdec64)
                                 .append(bigdec128)
                                 .endRow()
                                 .beginRow()
                                 .append(2)
                                 .append(negbigdec16)
                                 .append(negbigdec32)
                                 .append(negbigdec64)
                                 .append(negbigdec128)
                                 .endRow()
                                 .beginRow()
                                 .append(3)
                                 .append(smallbigdec16)
                                 .append(smallbigdec32)
                                 .append(smallbigdec64)
                                 .append(smallbigdec128)
                                 .endRow()
                                 .beginRow()
                                 .append(4)
                                 .append(intbigdec16)
                                 .append(intbigdec32)
                                 .append(intbigdec64)
                                 .append(intbigdec128)
                                 .endRow()
                                 .beginRow()
                                 .append(5)
                                 .append(onebigdec16)
                                 .append(onebigdec32)
                                 .append(onebigdec64)
                                 .append(onebigdec128)
                                 .endRow()
                                 .flush();
                assertEquals(count, 5L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT a,b,c,d FROM decimals ORDER BY id")) {
                assertFalse(rs.isClosed());
                assertTrue(rs.next());

                BigDecimal rs1 = rs.getObject(1, BigDecimal.class);
                BigDecimal rs2 = rs.getObject(2, BigDecimal.class);
                BigDecimal rs3 = rs.getObject(3, BigDecimal.class);
                BigDecimal rs4 = rs.getObject(4, BigDecimal.class);

                assertEquals(rs1, bigdec16);
                assertEquals(rs2, bigdec32);
                assertEquals(rs3, bigdec64);
                assertEquals(rs4, bigdec128);
                assertTrue(rs.next());

                BigDecimal nrs1 = rs.getObject(1, BigDecimal.class);
                BigDecimal nrs2 = rs.getObject(2, BigDecimal.class);
                BigDecimal nrs3 = rs.getObject(3, BigDecimal.class);
                BigDecimal nrs4 = rs.getObject(4, BigDecimal.class);

                assertEquals(nrs1, negbigdec16);
                assertEquals(nrs2, negbigdec32);
                assertEquals(nrs3, negbigdec64);
                assertEquals(nrs4, negbigdec128);
                assertTrue(rs.next());

                BigDecimal srs1 = rs.getObject(1, BigDecimal.class);
                BigDecimal srs2 = rs.getObject(2, BigDecimal.class);
                BigDecimal srs3 = rs.getObject(3, BigDecimal.class);
                BigDecimal srs4 = rs.getObject(4, BigDecimal.class);

                assertEquals(srs1, smallbigdec16);
                assertEquals(srs2, smallbigdec32);
                assertEquals(srs3, smallbigdec64);
                assertEquals(srs4, smallbigdec128);
                assertTrue(rs.next());

                BigDecimal irs1 = rs.getObject(1, BigDecimal.class);
                BigDecimal irs2 = rs.getObject(2, BigDecimal.class);
                BigDecimal irs3 = rs.getObject(3, BigDecimal.class);
                BigDecimal irs4 = rs.getObject(4, BigDecimal.class);

                assertEquals(irs1, intbigdec16);
                assertEquals(irs2, intbigdec32);
                assertEquals(irs3, intbigdec64);
                assertEquals(irs4, intbigdec128);
                assertTrue(rs.next());

                BigDecimal oners1 = rs.getObject(1, BigDecimal.class);
                BigDecimal oners2 = rs.getObject(2, BigDecimal.class);
                BigDecimal oners3 = rs.getObject(3, BigDecimal.class);
                BigDecimal oners4 = rs.getObject(4, BigDecimal.class);

                assertEquals(oners1, onebigdec16);
                assertEquals(oners2, onebigdec32);
                assertEquals(oners3, onebigdec64);
                assertEquals(oners4, onebigdec128);
            }
        }
    }

    public static void test_appender_decimal_wrong_scale() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute(
                "CREATE TABLE decimals (id INT4, a DECIMAL(4,2), b DECIMAL(8,4), c DECIMAL(18,6), d DECIMAL(38,20))");

            assertThrows(() -> {
                try (DuckDBAppender appender = conn.createAppender("decimals")) {
                    appender.beginRow().append(1).append(new BigDecimal("121.14").setScale(2));
                }
            }, SQLException.class);

            assertThrows(() -> {
                try (DuckDBAppender appender = conn.createAppender("decimals")) {
                    appender.beginRow()
                        .append(2)
                        .append(new BigDecimal("21.1").setScale(2))
                        .append(new BigDecimal("12111.1411").setScale(4));
                }
            }, SQLException.class);

            assertThrows(() -> {
                try (DuckDBAppender appender = conn.createAppender("decimals")) {
                    appender.beginRow()
                        .append(3)
                        .append(new BigDecimal("21.1").setScale(2))
                        .append(new BigDecimal("21.1").setScale(4))
                        .append(new BigDecimal("1234567890123.123456").setScale(6));
                }
            }, SQLException.class);
        }
    }

    public static void test_appender_roundtrip_blob() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            SecureRandom random = SecureRandom.getInstanceStrong();
            byte[] data = new byte[512];
            random.nextBytes(data);

            stmt.execute("CREATE TABLE data (a BLOB)");

            try (DuckDBAppender appender = conn.createAppender("data")) {
                long count = appender.beginRow().append(data).endRow().flush();
                assertEquals(count, 1L);
            }

            try (ResultSet results = stmt.executeQuery("SELECT * FROM data")) {
                assertTrue(results.next());

                Blob resultBlob = results.getBlob(1);
                byte[] resultBytes = resultBlob.getBytes(1, (int) resultBlob.length());
                assertTrue(Arrays.equals(resultBytes, data), "byte[] data is round tripped untouched");
            }
        }
    }

    public static void test_appender_begin_misuse() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1 (col1 INTEGER, col2 STRUCT(s1 INTEGER, s2 VARCHAR))");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                assertThrows(() -> { appender.beginRow().beginRow(); }, SQLException.class);
            }
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                assertThrows(() -> { appender.beginStruct().beginStruct(); }, SQLException.class);
            }
        }
    }

    public static void test_appender_incomplete_flush() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1 (col1 INTEGER, col2 STRUCT(s1 INTEGER, s2 VARCHAR))");
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                assertThrows(() -> { appender.beginRow().append(42).flush(); }, SQLException.class);
            }
        }
    }

    public static void test_appender_varchar_as_bytes() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1 (col1 INTEGER, col2 VARCHAR)");
            String cjkValue = "\u4B54\uD86D\uDF7C\uD83D\uDD25\uD83D\uDE1C";

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow()
                    .append(41)
                    .append("foo".getBytes(UTF_8))
                    .endRow()
                    .beginRow()
                    .append(42)
                    .append(cjkValue.getBytes(UTF_8))
                    .endRow();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT col2 FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "foo");

                assertTrue(rs.next());
                assertEquals(rs.getString(1), cjkValue);

                assertFalse(rs.next());
            }
        }
    }

    public static void test_appender_basic_enum() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');");
            stmt.execute("CREATE TABLE tab1(col1 INTEGER, col2 mood)");

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(41).append("sad").endRow();
                appender.beginRow().append(42).append("happy").endRow();
                appender.beginRow().append(43).appendDefault().endRow();
                appender.beginRow().append(44).appendNull().endRow();
                appender.beginRow().append(45).append("ok").endRow();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT CAST(col2 AS VARCHAR) FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "sad");

                assertTrue(rs.next());
                assertEquals(rs.getString(1), "happy");

                assertTrue(rs.next());
                assertNull(rs.getObject(1));
                assertTrue(rs.wasNull());

                assertTrue(rs.next());
                assertNull(rs.getObject(1));
                assertTrue(rs.wasNull());

                assertTrue(rs.next());
                assertEquals(rs.getString(1), "ok");

                assertFalse(rs.next());
            }

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                assertThrows(() -> { appender.beginRow().append(44).append("foobar").endRow(); }, SQLException.class);
            }
        }
    }

    public static void test_lots_appender_concurrent_flush() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1 (col1 INTEGER[], col2 VARCHAR[])");
            AtomicBoolean completed = new AtomicBoolean(false);
            AtomicLong concurrentlyFlushed = new AtomicLong(0);

            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                AtomicBoolean flushThrown = new AtomicBoolean(false);
                Thread thFail = new Thread(() -> {
                    try {
                        assertThrows(appender::flush, SQLException.class);
                        flushThrown.set(true);
                    } catch (Exception e) {
                        flushThrown.set(false);
                    }
                });
                thFail.start();
                thFail.join();
                assertTrue(flushThrown.get());

                Lock appenderLock = appender.unsafeBreakThreadConfinement();

                Thread th = new Thread(() -> {
                    long count = 0;
                    while (!completed.get()) {
                        appenderLock.lock();
                        try {
                            count += appender.flush();
                        } catch (SQLException e) {
                            // suppress
                        } finally {
                            appenderLock.unlock();
                        }
                        try {
                            Thread.sleep(50);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    }
                    concurrentlyFlushed.set(count);
                });
                th.start();

                for (int i = 0; i < 1 << 18; i++) {
                    int[] arr1 = new int[i % 128];
                    List<String> arr2 = new ArrayList<>();
                    for (int j = 0; j < arr1.length; j++) {
                        arr1[j] = j;
                        arr2.add(String.join("", nCopies(j % 32, String.valueOf(i))));
                    }
                    appenderLock.lock();
                    try {
                        appender.beginRow().append(arr1).append(arr2).endRow();
                    } finally {
                        appenderLock.unlock();
                    }
                }

                completed.set(true);
                th.join();
                assertTrue(concurrentlyFlushed.get() > 0);
            }
        }
    }

    public static void test_appender_basic_geometry() throws Exception {
        byte[] geometryBytes =
            new byte[] {1, 1, 0, 0, 0, -51, -52, -52, -52, -52, -116, 68, 64, -102, -103, -103, -103, -103, 25, 69, 64};
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1 (col1 INT, col2 GEOMETRY)");
            stmt.execute("INSERT INTO tab1 VALUES (0, 'POINT(41.1 42.2)'::GEOMETRY)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tab1 VALUES(?, ST_GeomFromWKB(?))")) {
                ps.setInt(1, 1);
                ps.setBytes(2, geometryBytes);
                ps.execute();
            }
            try (DuckDBAppender appender = conn.createAppender("tab1")) {
                appender.beginRow().append(2).append(geometryBytes).endRow().flush();
            }
            try (ResultSet rs = stmt.executeQuery("FROM tab1 ORDER BY col1")) {
                for (int i = 0; i < 3; i++) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), i);
                    byte[] bytes = rs.getBytes(2);
                    List<Byte> list = new ArrayList<>();
                    for (byte b : bytes) {
                        list.add(b);
                    }
                    List<Byte> expected = new ArrayList<>();
                    for (byte b : geometryBytes) {
                        expected.add(b);
                    }
                    assertListsEqual(expected, list);
                }
                assertFalse(rs.next());
            }
        }
    }
}
