package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.sql.*;
import java.time.Duration;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import org.duckdb.user.DuckDBMap;

public class TestInterval {

    public static void test_interval_value() throws Exception {
        DuckDBInterval iv = new DuckDBInterval(14, 3, 14706789000L);
        assertEquals(iv.getMonths(), 14);
        assertEquals(iv.getDays(), 3);
        assertEquals(iv.getMicros(), 14706789000L);

        DuckDBInterval month = new DuckDBInterval(1, 0, 0);
        assertTrue(month.equals(new DuckDBInterval(1, 0, 0)));
        assertEquals(month.hashCode(), new DuckDBInterval(1, 0, 0).hashCode());
        // stored fields are compared, DuckDB's SQL comparison normalises 1 month to 30 days
        assertFalse(month.equals(new DuckDBInterval(0, 30, 0)));
        assertFalse(month.equals(null));
    }

    public static void test_interval_to_string_matches_cast() throws Exception {
        assertEquals(new DuckDBInterval(14, 3, 14706789000L).toString(), "1 year 2 months 3 days 04:05:06.789");
        assertEquals(new DuckDBInterval(0, 0, 0).toString(), "00:00:00");
        assertEquals(new DuckDBInterval(-1, -2, -1000000L).toString(), "-1 month -2 days -00:00:01");

        int[] ints = {0, 1, -1, 11, 12, 13, -12, Integer.MIN_VALUE, Integer.MAX_VALUE};
        long[] longs = {
            0, 1, -1, 999999, 1000000, -1000000, 3600000000L, -36000000000L, Long.MIN_VALUE, Long.MAX_VALUE};
        List<long[]> values = new ArrayList<>();
        for (int m : ints) {
            for (int d : ints) {
                for (long u : longs) {
                    values.add(new long[] {m, d, u});
                }
            }
        }
        Random random = new Random(580);
        for (int i = 0; i < 2000; i++) {
            values.add(new long[] {random.nextInt(), random.nextInt(), random.nextLong()});
        }
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT (to_months(?::INT) + to_days(?::INT) + to_microseconds(?::BIGINT))::VARCHAR")) {
            for (long[] v : values) {
                ps.setInt(1, (int) v[0]);
                ps.setInt(2, (int) v[1]);
                ps.setLong(3, v[2]);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    assertEquals(new DuckDBInterval((int) v[0], (int) v[1], v[2]).toString(), rs.getString(1),
                                 v[0] + " " + v[1] + " " + v[2]);
                }
            }
        }
    }

    private static Object first(Connection conn, String sql) throws Exception {
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            return rs.getObject(1);
        }
    }

    public static void test_interval_get_object() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT INTERVAL '1 year 2 months 3 days 04:05:06.789' x")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), new DuckDBInterval(14, 3, 14706789000L));
                assertEquals(rs.getObject("x"), new DuckDBInterval(14, 3, 14706789000L));
                assertEquals(rs.getString(1), "1 year 2 months 3 days 04:05:06.789");
            }
            assertEquals(first(conn, "SELECT INTERVAL '-1 month -2 days -00:00:01'"),
                         new DuckDBInterval(-1, -2, -1000000L));
            try (ResultSet rs = stmt.executeQuery("SELECT INTERVAL '0 seconds', NULL::INTERVAL")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), new DuckDBInterval(0, 0, 0));
                assertEquals(rs.getString(1), "00:00:00");
                assertNull(rs.getObject(2));
                assertTrue(rs.wasNull());
                assertNull(rs.getString(2));
                assertTrue(rs.wasNull());
            }
            assertEquals(first(conn, "SELECT to_months(" + Integer.MIN_VALUE + ") + to_days(" + Integer.MIN_VALUE +
                                         ") + to_microseconds(" + Long.MIN_VALUE + ")"),
                         new DuckDBInterval(Integer.MIN_VALUE, Integer.MIN_VALUE, Long.MIN_VALUE));
            assertEquals(first(conn, "SELECT to_months(" + Integer.MAX_VALUE + ") + to_days(" + Integer.MAX_VALUE +
                                         ") + to_microseconds(" + Long.MAX_VALUE + ")"),
                         new DuckDBInterval(Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE));
        }
    }

    public static void test_interval_get_object_class() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT INTERVAL 1 DAY, 1")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1, DuckDBInterval.class), new DuckDBInterval(0, 1, 0));
                String msg = assertThrows(() -> rs.getObject(2, DuckDBInterval.class), SQLException.class);
                assertEquals(msg, "Can't convert value to DuckDBInterval, SQL type: INTEGER");
                assertThrows(() -> rs.getObject(1, Duration.class), SQLException.class);
                assertThrows(() -> rs.getObject(1, String.class), SQLException.class);
            }
        }
    }

    public static void test_interval_metadata() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT INTERVAL 1 DAY")) {
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(meta.getColumnTypeName(1), "INTERVAL");
            assertEquals(meta.getColumnType(1), Types.OTHER);
            assertEquals(meta.getColumnClassName(1), "org.duckdb.DuckDBInterval");
            try (PreparedStatement ps = conn.prepareStatement("SELECT ?::INTERVAL")) {
                assertEquals(ps.getParameterMetaData().getParameterClassName(1), "org.duckdb.DuckDBInterval");
            }
        }
    }

    public static void test_interval_nested() throws Exception {
        DuckDBInterval day = new DuckDBInterval(0, 1, 0);
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT [INTERVAL 1 DAY, NULL]")) {
                assertTrue(rs.next());
                Object[] items = (Object[]) rs.getArray(1).getArray();
                assertEquals(items[0], day);
                assertNull(items[1]);
                assertEquals(rs.getString(1), "[1 day, NULL]");
                try (ResultSet elements = rs.getArray(1).getResultSet()) {
                    assertTrue(elements.next());
                    assertEquals(elements.getString(2), "1 day");
                }
            }
            DuckDBStruct struct = (DuckDBStruct) first(conn, "SELECT {'i': INTERVAL 1 DAY, 'n': 1}");
            assertEquals(struct.getMap().get("i"), day);
            assertEquals(struct.toString(), "{i=1 day, n=1}");
            assertEquals(((Map<?, ?>) first(conn, "SELECT MAP {'k': INTERVAL 1 DAY}")).get("k"), day);
            assertEquals(((Map<?, ?>) first(conn, "SELECT MAP {INTERVAL 1 DAY: 1}")).keySet().iterator().next(), day);
            Object[] fixed =
                (Object[]) ((Array) first(conn, "SELECT [INTERVAL 1 DAY, INTERVAL 1 DAY]::INTERVAL[2]")).getArray();
            assertEquals(fixed[0], day);
            assertEquals(fixed[1], day);
        }
    }

    public static void test_interval_union_variant() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            for (String sql : new String[] {"SELECT INTERVAL 1 DAY::UNION(i INTERVAL, s VARCHAR)",
                                            "SELECT INTERVAL 1 DAY::VARIANT"}) {
                try (ResultSet rs = stmt.executeQuery(sql)) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject(1), new DuckDBInterval(0, 1, 0), sql);
                    assertEquals(rs.getString(1), "1 day", sql);
                }
            }
        }
    }

    public static void test_interval_many_chunks() throws Exception {
        for (boolean streaming : new boolean[] {false, true}) {
            Properties config = new Properties();
            config.put(DuckDBDriver.JDBC_STREAM_RESULTS, streaming);
            try (Connection conn = DriverManager.getConnection(JDBC_URL, config);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT CASE WHEN i % 7 = 0 THEN NULL ELSE to_days(i::INT) + "
                                                  + "to_microseconds(i) END FROM range(10000) r(i)")) {
                int i = 0;
                while (rs.next()) {
                    Object expected = i % 7 == 0 ? null : new DuckDBInterval(0, i, i);
                    assertEquals(rs.getObject(1), expected, "streaming=" + streaming + " row " + i);
                    i++;
                }
                assertEquals(i, 10000);
            }
        }
    }

    public static void test_interval_bind() throws Exception {
        DuckDBInterval[] values = {new DuckDBInterval(14, 3, 14706789000L), new DuckDBInterval(0, 0, 0),
                                   new DuckDBInterval(Integer.MIN_VALUE, Integer.MIN_VALUE, Long.MIN_VALUE),
                                   new DuckDBInterval(Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE)};
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            try (PreparedStatement ps = conn.prepareStatement("SELECT ?, typeof(?)")) {
                for (DuckDBInterval iv : values) {
                    ps.setObject(1, iv);
                    ps.setObject(2, iv);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                        assertEquals(rs.getObject(1), iv);
                        assertEquals(rs.getString(2), "INTERVAL");
                    }
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT ? = INTERVAL '1 month'")) {
                ps.setObject(1, new DuckDBInterval(0, 30, 0));
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1));
                }
            }
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE intervals(i INTERVAL)");
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO intervals VALUES (?)")) {
                    ps.setObject(1, values[0]);
                    ps.execute();
                }
                assertEquals(first(conn, "SELECT i FROM intervals"), values[0]);
            }
        }
    }

    public static void test_interval_bind_nested() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            DuckDBInterval iv = (DuckDBInterval) first(conn, "SELECT INTERVAL '1 year 2 days 00:00:01'");
            try (PreparedStatement ps = conn.prepareStatement("SELECT ?, ?, ?")) {
                ps.setObject(1, conn.createArrayOf("INTERVAL", new Object[] {iv, null}));
                ps.setObject(2, conn.createStruct("STRUCT(i INTERVAL)", new Object[] {iv}));
                ps.setObject(3, new DuckDBMap<>("MAP(VARCHAR, INTERVAL)", Collections.singletonMap("k", iv)));
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    Object[] list = (Object[]) rs.getArray(1).getArray();
                    assertEquals(list[0], iv);
                    assertNull(list[1]);
                    assertEquals(((DuckDBStruct) rs.getObject(2)).getMap().get("i"), iv);
                    assertEquals(((Map<?, ?>) rs.getObject(3)).get("k"), iv);
                }
            }
        }
    }

    public static void test_interval_bind_unchanged() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            for (Object param : new Object[] {Duration.ofDays(1), Period.ofDays(1)}) {
                // a failed execution closes the statement, so each value gets its own
                try (PreparedStatement ps = conn.prepareStatement("SELECT typeof(?)")) {
                    ps.setObject(1, param);
                    assertThrows(() -> ps.executeQuery().close(), SQLException.class);
                }
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT typeof(?)")) {
                ps.setObject(1, "5 days");
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "VARCHAR");
                }
            }
        }
    }
}
