package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;
import static org.duckdb.test.Assertions.assertFalse;

import java.sql.*;
import java.time.*;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.Locale;
import java.util.TimeZone;

public class TestTimestamp {

    public static void test_timestamp_ms() throws Exception {
        String expectedString = "2022-08-17 12:11:10.999";
        String sql = "SELECT '2022-08-17T12:11:10.999'::TIMESTAMP_MS as ts_ms";
        assert_timestamp_match(sql, expectedString, "TIMESTAMP_MS");
    }

    public static void test_timestamp_ns() throws Exception {
        String expectedString = "2022-08-17 12:11:10.999999999";
        String sql = "SELECT '2022-08-17T12:11:10.999999999'::TIMESTAMP_NS as ts_ns";
        assert_timestamp_match(sql, expectedString, "TIMESTAMP_NS");
    }

    public static void test_timestamp_s() throws Exception {
        String expectedString = "2022-08-17 12:11:10";
        String sql = "SELECT '2022-08-17T12:11:10'::TIMESTAMP_S as ts_s";
        assert_timestamp_match(sql, expectedString, "TIMESTAMP_S");
    }

    private static void assert_timestamp_match(String fetchSql, String expectedString, String expectedTypeName)
        throws Exception {
        String originalTzProperty = System.getProperty("user.timezone");
        TimeZone originalTz = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            System.setProperty("user.timezone", "UTC");
            try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(fetchSql)) {
                assertTrue(rs.next());
                Timestamp actual = rs.getTimestamp(1);

                Timestamp expected = Timestamp.valueOf(expectedString);

                assertEquals(expected.getTime(), actual.getTime());
                assertEquals(expected.getNanos(), actual.getNanos());

                assertEquals(Types.TIMESTAMP, rs.getMetaData().getColumnType(1));
                assertEquals(expectedTypeName, rs.getMetaData().getColumnTypeName(1));
            }
        } finally {
            TimeZone.setDefault(originalTz);
            System.setProperty("user.timezone", originalTzProperty);
        }
    }

    public static void test_timestamp_tz() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE t (id INT, t1 TIMESTAMPTZ)");
            stmt.execute("INSERT INTO t (id, t1) VALUES (1, '2022-01-01T12:11:10+02')");
            stmt.execute("INSERT INTO t (id, t1) VALUES (2, '2022-01-01T12:11:10Z')");

            PreparedStatement ps = conn.prepareStatement("INSERT INTO T (id, t1) VALUES (?, ?)");

            OffsetDateTime odt1 = OffsetDateTime.of(2020, 10, 7, 13, 15, 7, 12345, ZoneOffset.ofHours(7));
            OffsetDateTime odt1Rounded = OffsetDateTime.of(2020, 10, 7, 13, 15, 7, 12000, ZoneOffset.ofHours(7));
            OffsetDateTime odt2 = OffsetDateTime.of(1878, 10, 2, 1, 15, 7, 12345, ZoneOffset.ofHours(-5));
            // Pre-epoch 1878: the sub-microsecond fraction .345us micro-truncates consistently to 12000ns
            // (floor semantics), not 13000ns which reflected the old toward-zero rounding.
            OffsetDateTime odt2Rounded = OffsetDateTime.of(1878, 10, 2, 1, 15, 7, 12000, ZoneOffset.ofHours(-5));
            OffsetDateTime odt3 = OffsetDateTime.of(2022, 1, 1, 12, 11, 10, 0, ZoneOffset.ofHours(2));
            OffsetDateTime odt4 = OffsetDateTime.of(2022, 1, 1, 12, 11, 10, 0, ZoneOffset.ofHours(0));
            OffsetDateTime odt5 = OffsetDateTime.of(1900, 11, 27, 23, 59, 59, 0, ZoneOffset.ofHours(1));

            ps.setObject(1, 3);
            ps.setObject(2, odt1);
            ps.execute();
            ps.setObject(1, 4);
            ps.setObject(2, odt5, Types.TIMESTAMP_WITH_TIMEZONE);
            ps.execute();
            ps.setObject(1, 5);
            ps.setObject(2, odt2);
            ps.execute();

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM t ORDER BY id")) {
                ResultSetMetaData meta = rs.getMetaData();
                rs.next();
                assertTrue(rs.getObject(2, OffsetDateTime.class).isEqual(odt3));
                rs.next();
                assertEquals(rs.getObject(2, OffsetDateTime.class), odt4);
                rs.next();
                assertTrue(rs.getObject(2, OffsetDateTime.class).isEqual(odt1Rounded));
                rs.next();
                assertTrue(rs.getObject(2, OffsetDateTime.class).isEqual(odt5));
                rs.next();
                assertTrue(rs.getObject(2, OffsetDateTime.class).isEqual(odt2Rounded));
                assertTrue(((OffsetDateTime) rs.getObject(2)).isEqual(odt2Rounded));

                // Metadata tests
                assertEquals(Types.TIMESTAMP_WITH_TIMEZONE,
                             DuckDBResultSetMetaData.type_to_int(DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE));
                assertEquals(OffsetDateTime.class.getName(), meta.getColumnClassName(2));
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_timestamp_as_long() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE t (id INT, t1 TIMESTAMP)");
            stmt.execute("INSERT INTO t (id, t1) VALUES (1, '2022-01-01T12:11:10')");
            stmt.execute("INSERT INTO t (id, t1) VALUES (2, '2022-01-01T12:11:11')");

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM t ORDER BY id")) {
                rs.next();
                assertEquals(rs.getLong(2), 1641039070000000L);
                rs.next();
                assertEquals(rs.getLong(2), 1641039071000000L);
            }
        }
    }

    public static void test_timestamptz_as_long() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            stmt.execute("SET CALENDAR='gregorian'");
            stmt.execute("SET TIMEZONE='America/Los_Angeles'");
            stmt.execute("CREATE TABLE t (id INT, t1 TIMESTAMPTZ)");
            stmt.execute("INSERT INTO t (id, t1) VALUES (1, '2022-01-01T12:11:10Z')");
            stmt.execute("INSERT INTO t (id, t1) VALUES (2, '2022-01-01T12:11:11Z')");

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM t ORDER BY id")) {
                rs.next();
                assertEquals(rs.getLong(2), 1641039070000000L);
                rs.next();
                assertEquals(rs.getLong(2), 1641039071000000L);
            }
        }
    }

    public static void test_consecutive_timestamps() throws Exception {
        long expected = 986860800000L;
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery(
                     "select range from range(TIMESTAMP '2001-04-10', TIMESTAMP '2001-04-11', INTERVAL 30 MINUTE)")) {
                Calendar cal = GregorianCalendar.getInstance();
                cal.setTimeZone(TimeZone.getTimeZone("UTC"));
                while (rs.next()) {
                    Timestamp actual = rs.getTimestamp(1, cal);
                    assertEquals(expected, actual.getTime());
                    expected += 30 * 60 * 1_000;
                }
            }
        }
    }

    public static void test_timestamp_getters() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone activeTimeZone = TimeZone.getTimeZone("Europe/Sofia");
        TimeZone.setDefault(activeTimeZone);
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement s = conn.createStatement()) {
                try (ResultSet rs = s.executeQuery(
                         "SELECT '2020-01-01 01:23:45.678901 Australia/Darwin'::TIMESTAMP WITH TIME ZONE")) {
                    rs.next();
                    assertEquals("2019-12-31 17:53:45.678901", rs.getTimestamp(1).toString());
                    assertEquals(1577807625678L, rs.getTimestamp(1).getTime());
                    assertEquals("2019-12-31", rs.getDate(1).toString());
                    assertEquals("Tue Dec 31 00:00:00 EET 2019",
                                 new java.util.Date(rs.getDate(1).getTime()).toString());
                    assertEquals("17:53:45", rs.getTime(1).toString());
                    assertEquals("2019-12-31T17:53:45.678901", rs.getTimestamp(1).toLocalDateTime().toString());
                    Calendar cal = GregorianCalendar.getInstance();
                    cal.setTimeZone(TimeZone.getTimeZone("America/New_York"));
                    assertEquals("2019-12-31 10:53:45.678901", rs.getTimestamp(1, cal).toString());
                    assertEquals(1577782425678L, rs.getTimestamp(1, cal).getTime());
                }
                try (ResultSet rs =
                         s.executeQuery("SELECT '2020-01-01 01:23:45.678901'::TIMESTAMP WITHOUT TIME ZONE")) {
                    rs.next();
                    assertEquals("2020-01-01 01:23:45.678901", rs.getTimestamp(1).toString());
                    assertEquals(1577834625678L, rs.getTimestamp(1).getTime());
                    Calendar cal = GregorianCalendar.getInstance();
                    cal.setTimeZone(TimeZone.getTimeZone("America/New_York"));
                    assertEquals("2020-01-01 08:23:45.678901", rs.getTimestamp(1, cal).toString());
                    assertEquals(1577859825678L, rs.getTimestamp(1, cal).getTime());
                }
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_duckdb_timestamp() throws Exception {
        duckdb_timestamp_test();

        // Store default time zone
        TimeZone defaultTZ = TimeZone.getDefault();

        // Test with different time zones
        TimeZone.setDefault(TimeZone.getTimeZone("America/Lima"));
        duckdb_timestamp_test();

        // Test with different time zones
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin"));
        duckdb_timestamp_test();

        // Restore default time zone
        TimeZone.setDefault(defaultTZ);
    }

    public static void duckdb_timestamp_test() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE a (ts TIMESTAMP)");

                // Generate tests without database
                Timestamp ts0 = Timestamp.valueOf("1970-01-01 00:00:00");
                Timestamp ts1 = Timestamp.valueOf("2021-07-29 21:13:11");
                Timestamp ts2 = Timestamp.valueOf("2021-07-29 21:13:11.123456");
                Timestamp ts3 = Timestamp.valueOf("1921-07-29 21:13:11");
                Timestamp ts4 = Timestamp.valueOf("1921-07-29 21:13:11.123456");

                Timestamp cts0 = new DuckDBTimestamp(ts0).toSqlTimestamp();
                Timestamp cts1 = new DuckDBTimestamp(ts1).toSqlTimestamp();
                Timestamp cts2 = new DuckDBTimestamp(ts2).toSqlTimestamp();
                Timestamp cts3 = new DuckDBTimestamp(ts3).toSqlTimestamp();
                Timestamp cts4 = new DuckDBTimestamp(ts4).toSqlTimestamp();

                assertTrue(ts0.getTime() == cts0.getTime());
                assertTrue(ts0.compareTo(cts0) == 0);
                assertTrue(ts1.getTime() == cts1.getTime());
                assertTrue(ts1.compareTo(cts1) == 0);
                assertTrue(ts2.getTime() == cts2.getTime());
                assertTrue(ts2.compareTo(cts2) == 0);
                assertTrue(ts3.getTime() == cts3.getTime());
                assertTrue(ts3.compareTo(cts3) == 0);
                assertTrue(ts4.getTime() == cts4.getTime());
                assertTrue(ts4.compareTo(cts4) == 0);

                DuckDBTimestamp dts4 = new DuckDBTimestamp(ts1);
                assertTrue(dts4.toSqlTimestamp().compareTo(ts1) == 0);
                DuckDBTimestamp dts5 = new DuckDBTimestamp(ts2);
                assertTrue(dts5.toSqlTimestamp().compareTo(ts2) == 0);

                // Insert and read a timestamp
                stmt.execute("INSERT INTO a (ts) VALUES ('2005-11-02 07:59:58')");
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM a")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("ts"), Timestamp.valueOf("2005-11-02 07:59:58"));
                    assertEquals(rs.getTimestamp("ts"), Timestamp.valueOf("2005-11-02 07:59:58"));
                }
            }

            try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(ts) FROM a WHERE ts = ?")) {
                ps.setTimestamp(1, Timestamp.valueOf("2005-11-02 07:59:58"));
                try (ResultSet rs2 = ps.executeQuery()) {
                    assertTrue(rs2.next());
                    assertEquals(rs2.getInt(1), 1);
                }
            }

            try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(ts) FROM a WHERE ts = ?")) {
                ps.setObject(1, Timestamp.valueOf("2005-11-02 07:59:58"));
                try (ResultSet rs3 = ps.executeQuery()) {
                    assertTrue(rs3.next());
                    assertEquals(rs3.getInt(1), 1);
                }
            }

            try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(ts) FROM a WHERE ts = ?")) {
                ps.setObject(1, Timestamp.valueOf("2005-11-02 07:59:58"), Types.TIMESTAMP);
                ResultSet rs4 = ps.executeQuery();
                assertTrue(rs4.next());
                assertEquals(rs4.getInt(1), 1);
                rs4.close();
            }

            try (Statement stmt2 = conn.createStatement()) {
                stmt2.execute("INSERT INTO a (ts) VALUES ('1905-11-02 07:59:58.12345')");
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(ts) FROM a WHERE ts = ?")) {
                ps.setTimestamp(1, Timestamp.valueOf("1905-11-02 07:59:58.12345"));
                try (ResultSet rs5 = ps.executeQuery()) {
                    assertTrue(rs5.next());
                    assertEquals(rs5.getInt(1), 1);
                }
            }

            try (PreparedStatement ps = conn.prepareStatement("SELECT ts FROM a WHERE ts = ?")) {
                ps.setTimestamp(1, Timestamp.valueOf("1905-11-02 07:59:58.12345"));
                try (ResultSet rs6 = ps.executeQuery()) {
                    assertTrue(rs6.next());
                    assertEquals(rs6.getTimestamp(1), Timestamp.valueOf("1905-11-02 07:59:58.12345"));
                }
            }
        }
    }

    public static void test_duckdb_localdatetime() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE x (ts TIMESTAMP)");

            LocalDateTime ldt = LocalDateTime.of(2021, 1, 18, 21, 20, 7);

            try (PreparedStatement ps1 = conn.prepareStatement("INSERT INTO x VALUES (?)")) {
                ps1.setObject(1, ldt);
                ps1.execute();
            }

            try (PreparedStatement ps2 = conn.prepareStatement("SELECT * FROM x"); ResultSet rs2 = ps2.executeQuery()) {

                rs2.next();
                assertEquals(rs2.getTimestamp(1), rs2.getObject(1, Timestamp.class));
                assertEquals(rs2.getObject(1, LocalDateTime.class), ldt);
            }
        }
    }

    public static void test_duckdb_localdate() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE x (dt Date)");

            LocalDate ld = LocalDate.of(2024, 7, 22);
            Date date = Date.valueOf(ld);

            try (PreparedStatement ps1 = conn.prepareStatement("INSERT INTO x VALUES (?)")) {
                ps1.setObject(1, date);
                ps1.execute();

                ps1.setObject(1, ld);
                ps1.execute();
            }

            try (PreparedStatement ps2 = conn.prepareStatement("SELECT * FROM x"); ResultSet rs2 = ps2.executeQuery()) {
                rs2.next();
                assertEquals(rs2.getDate(1), rs2.getObject(1, Date.class));
                assertEquals(rs2.getObject(1, LocalDate.class), ld);
                assertEquals(rs2.getObject("dt", LocalDate.class), ld);

                rs2.next();
                assertEquals(rs2.getDate(1), rs2.getObject(1, Date.class));
                assertEquals(rs2.getObject(1, LocalDate.class), ld);
                assertEquals(rs2.getObject("dt", LocalDate.class), ld);
            }
        }
    }

    public static void test_localdate_historical_dates() throws Exception {
        String sql = "SELECT DATE '0001-01-01 (BC)', DATE '1582-10-10' AS reform_date, NULL::DATE";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1, LocalDate.class), LocalDate.of(0, 1, 1));
            assertEquals(rs.getObject("reform_date", LocalDate.class), LocalDate.of(1582, 10, 10));
            assertNull(rs.getObject(3, LocalDate.class));
            assertTrue(rs.wasNull());
        }
    }

    // Longer, resource intensive test - might be commented out for a quick test run
    public static void test_lots_of_timestamps() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL)) {
            Timestamp ts = Timestamp.valueOf("1970-01-01 01:01:01");

            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE a (ts TIMESTAMP)");
                for (long i = 134234533L; i < 13423453300L; i = i + 735127) {
                    ts.setTime(i);
                    stmt.execute("INSERT INTO a (ts) VALUES ('" + ts + "')");
                }
            }

            for (long i = 134234533L; i < 13423453300L; i = i + 735127) {
                try (PreparedStatement ps = conn.prepareStatement("SELECT COUNT(ts) FROM a WHERE ts = ?")) {
                    ps.setTimestamp(1, ts);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), 1);
                    }
                }
            }
        }
    }

    public static void test_set_date() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Sofia"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement stmt = conn.prepareStatement("SELECT ?::DATE")) {

            try (Statement st = conn.createStatement()) {
                st.execute("SET TimeZone = 'Europe/Sofia'");
            }

            // default time zone
            Date date = Date.valueOf(LocalDate.of(1969, 1, 1));
            stmt.setDate(1, date);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getDate(1), date);
            }

            // custom time zone
            stmt.clearParameters();
            Calendar cal = new GregorianCalendar();
            cal.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"));
            Date dateWithCal = Date.valueOf(LocalDate.of(2000, 1, 1));
            stmt.setDate(1, dateWithCal, cal);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getDate(1), Date.valueOf(LocalDate.of(1999, 12, 31)));
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_set_time() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Sofia"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement stmt = conn.prepareStatement("SELECT ?::TIME")) {

            // default time zone
            Time time = Time.valueOf(LocalTime.of(12, 40, 0));
            stmt.setTime(1, time);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getTime(1), time);
            }

            // custom time zone
            stmt.clearParameters();
            Calendar cal = new GregorianCalendar();
            cal.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"));
            Time timeWithCal = Time.valueOf(LocalTime.of(0, 0, 0));
            stmt.setTime(1, timeWithCal, cal);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getTime(1), Time.valueOf(LocalTime.of(14, 0, 0)));
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_set_timestamp() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Sofia"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement stmt = conn.prepareStatement("SELECT ?::TIMESTAMP")) {

            // default time zone
            Timestamp timestamp = Timestamp.valueOf(LocalDateTime.of(2021, 7, 16, 12, 34, 45));
            stmt.setTimestamp(1, timestamp);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getTimestamp(1), timestamp);
            }

            // custom time zone
            stmt.clearParameters();
            Calendar cal = new GregorianCalendar();
            cal.setTimeZone(TimeZone.getTimeZone("America/Los_Angeles"));
            Timestamp timestampWithCal = Timestamp.valueOf(LocalDateTime.of(2000, 1, 1, 0, 0, 0));
            stmt.setTimestamp(1, timestampWithCal, cal);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                assertEquals(rs.getTimestamp(1), Timestamp.valueOf(LocalDateTime.of(1999, 12, 31, 14, 0, 0)));
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_set_timestamp_with_calendar_preserves_micros() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?::TIMESTAMP")) {
            Calendar utcCal = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.US);
            // micro-aligned timestamp (6 fractional digits) so the expected value is independent of
            // any nanosecond-to-microsecond rounding behavior
            Timestamp ts = Timestamp.valueOf("2024-03-05 06:07:08.123456");
            LocalDateTime expected = LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC"));
            assertEquals(expected.getNano(), 123456000);

            ps.setTimestamp(1, ts, utcCal);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertEquals(rs.getObject(1, LocalDateTime.class), expected);
            }
        }
    }

    public static void test_set_timestamp_with_calendar_before_epoch_micros() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?::TIMESTAMP")) {
            Calendar utcCal = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.US);
            // pre-1970 micro-aligned timestamp (6 fractional digits, independent of Chrono MICRO rounding)
            Timestamp ts = Timestamp.valueOf("1969-07-20 20:17:40.987654");
            LocalDateTime expected = LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC"));
            assertEquals(expected.getNano(), 987654000);

            ps.setTimestamp(1, ts, utcCal);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertEquals(rs.getObject(1, LocalDateTime.class), expected);
            }
        }
    }

    public static void test_set_timestamp_with_calendar_zones_and_nulls() throws Exception {
        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?::TIMESTAMP, ?::TIMESTAMP, ?::TIMESTAMP")) {
            Timestamp ts = Timestamp.valueOf("2021-07-16 12:34:45.123456");
            Calendar utcCal = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.US);
            Calendar laCal = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"), Locale.US);

            ps.setTimestamp(1, ts);         // no calendar: resolved in the JVM default zone (UTC here)
            ps.setTimestamp(2, ts, utcCal); // UTC calendar
            ps.setTimestamp(3, ts, laCal);  // explicit non-default zone

            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                LocalDateTime noCal = rs.getObject(1, LocalDateTime.class);
                // no-calendar and UTC-calendar bindings agree when the default zone is UTC
                assertEquals(noCal, LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC")));
                assertEquals(rs.getObject(2, LocalDateTime.class), noCal);
                assertEquals(rs.getObject(3, LocalDateTime.class),
                             LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("America/Los_Angeles")));
            }

            // null timestamp and null calendar keep the existing fall-through behavior
            try (PreparedStatement nullPs = conn.prepareStatement("SELECT ?::TIMESTAMP, ?::TIMESTAMP")) {
                nullPs.setTimestamp(1, null, utcCal);
                nullPs.setTimestamp(2, ts, null);
                try (ResultSet rs = nullPs.executeQuery()) {
                    rs.next();
                    assertNull(rs.getObject(1));
                    assertEquals(rs.getObject(2, LocalDateTime.class),
                                 LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC")));
                }
            }
        } finally {
            TimeZone.setDefault(originalTz);
        }
    }

    public static void test_calendar_types() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Sofia"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();

             ResultSet rs = stmt.executeQuery(
                 "SELECT '2019-11-26 21:11:43.123456'::timestamp ts, '2019-11-26'::date dt, '21:11:00'::time te")) {
            Calendar cal = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"), Locale.US);

            assertTrue(rs.next());
            assertEquals(rs.getTimestamp("ts", cal), Timestamp.valueOf("2019-11-27 07:11:43.123456"));
            assertEquals(rs.getDate("dt", cal), Date.valueOf("2019-11-26"));
            assertEquals(rs.getTime("te", cal), Time.valueOf("21:11:00"));
            assertFalse(rs.next());
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_temporal_nulls() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();

             ResultSet rs = stmt.executeQuery("SELECT NULL::timestamp ts, NULL::date dt, NULL::time te")) {
            assertTrue(rs.next());
            assertNull(rs.getObject("ts"));
            assertNull(rs.getTimestamp("ts"));

            assertNull(rs.getObject("dt"));
            assertNull(rs.getDate("dt"));

            assertNull(rs.getObject("te"));
            assertNull(rs.getTime("te"));

            assertFalse(rs.next());
        }
    }

    public static void test_evil_date() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT '5131-08-05 (BC)'::date d")) {
            assertTrue(rs.next());
            assertEquals(rs.getDate("d"), Date.valueOf(LocalDate.of(-5130, 8, 5)));

            assertFalse(rs.next());
        }
    }

    // The text of the parameter in DuckDB, the BCE values are printed there as '2639-06-22 (BC)'
    private static String executeForText(PreparedStatement ps) throws Exception {
        try (ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next());
            return rs.getString(1);
        }
    }

    public static void test_bce_date_params() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT CAST(?::DATE AS VARCHAR)")) {
            // the year 2639 BCE is the year -2638 of java.time, 1 BCE is the year 0
            ps.setObject(1, LocalDate.of(-2638, 6, 22));
            assertEquals(executeForText(ps), "2639-06-22 (BC)");
            ps.setObject(1, LocalDate.of(0, 1, 1));
            assertEquals(executeForText(ps), "0001-01-01 (BC)");
            ps.setObject(1, LocalDate.of(1, 1, 1));
            assertEquals(executeForText(ps), "0001-01-01");
            // the days that are skipped by the Gregorian reform
            ps.setObject(1, LocalDate.of(1582, 10, 10));
            assertEquals(executeForText(ps), "1582-10-10");

            ps.setDate(1, Date.valueOf(LocalDate.of(-2638, 6, 22)));
            assertEquals(executeForText(ps), "2639-06-22 (BC)");
            ps.setObject(1, Date.valueOf(LocalDate.of(0, 12, 31)));
            assertEquals(executeForText(ps), "0001-12-31 (BC)");
            ps.setDate(1, Date.valueOf(LocalDate.of(1, 1, 1)));
            assertEquals(executeForText(ps), "0001-01-01");
            ps.setDate(1, Date.valueOf(LocalDate.of(1000, 1, 1)));
            assertEquals(executeForText(ps), "1000-01-01");
            ps.setDate(1, Date.valueOf(LocalDate.of(2024, 7, 21)));
            assertEquals(executeForText(ps), "2024-07-21");
        }
    }

    public static void test_bce_timestamp_params() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT CAST(?::TIMESTAMP AS VARCHAR)")) {
            LocalDateTime bce = LocalDateTime.of(-490, 9, 12, 9, 0, 0, 123456000);
            ps.setObject(1, bce);
            assertEquals(executeForText(ps), "0491-09-12 (BC) 09:00:00.123456");
            ps.setTimestamp(1, Timestamp.valueOf(bce));
            assertEquals(executeForText(ps), "0491-09-12 (BC) 09:00:00.123456");
            ps.setObject(1, Timestamp.valueOf(bce));
            assertEquals(executeForText(ps), "0491-09-12 (BC) 09:00:00.123456");

            // the last second of the BCE era and the first one of the CE era
            ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(0, 12, 31, 23, 59, 59)));
            assertEquals(executeForText(ps), "0001-12-31 (BC) 23:59:59");
            ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(1, 1, 1, 0, 0, 0)));
            assertEquals(executeForText(ps), "0001-01-01 00:00:00");

            ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(1000, 1, 1, 10, 30, 0)));
            assertEquals(executeForText(ps), "1000-01-01 10:30:00");
            ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(2024, 7, 21, 12, 34, 56, 123456000)));
            assertEquals(executeForText(ps), "2024-07-21 12:34:56.123456");
        }

        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT CAST(? AS VARCHAR)")) {
            Struct struct = conn.createStruct("STRUCT(d DATE, ts TIMESTAMP)",
                                              new Object[] {Date.valueOf(LocalDate.of(-2638, 6, 22)),
                                                            Timestamp.valueOf(LocalDateTime.of(-490, 9, 12, 9, 0, 0))});
            ps.setObject(1, struct);
            assertEquals(executeForText(ps), "{'d': '2639-06-22 (BC)', 'ts': '0491-09-12 (BC) 09:00:00'}");
        }
    }

    public static void test_bce_params_with_calendar() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        // the time zones with fixed offsets are used, they have the same offsets in java.util and in java.time
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement psTimestamp = conn.prepareStatement("SELECT CAST(?::TIMESTAMP AS VARCHAR)");
             PreparedStatement psDate = conn.prepareStatement("SELECT CAST(?::DATE AS VARCHAR)")) {
            Calendar utc = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
            Calendar plusTwo = new GregorianCalendar(TimeZone.getTimeZone("GMT+02:00"));

            Timestamp bce = Timestamp.valueOf(LocalDateTime.of(-490, 9, 12, 23, 0, 0, 123456000));
            psTimestamp.setTimestamp(1, bce, utc);
            assertEquals(executeForText(psTimestamp), "0491-09-12 (BC) 23:00:00.123456");
            psTimestamp.setTimestamp(1, bce, plusTwo);
            assertEquals(executeForText(psTimestamp), "0491-09-13 (BC) 01:00:00.123456");

            // the date and the time of the day are not changed for the CE timestamps before the Gregorian reform
            Timestamp julian = Timestamp.valueOf(LocalDateTime.of(1000, 1, 1, 10, 30, 0));
            psTimestamp.setTimestamp(1, julian, utc);
            assertEquals(executeForText(psTimestamp), "1000-01-01 10:30:00");
            psTimestamp.setTimestamp(1, julian, plusTwo);
            assertEquals(executeForText(psTimestamp), "1000-01-01 12:30:00");

            Timestamp modern = Timestamp.valueOf(LocalDateTime.of(2024, 7, 21, 12, 34, 56, 123456000));
            psTimestamp.setTimestamp(1, modern, plusTwo);
            assertEquals(executeForText(psTimestamp), "2024-07-21 14:34:56.123456");

            psDate.setDate(1, Date.valueOf(LocalDate.of(-2638, 6, 22)), utc);
            assertEquals(executeForText(psDate), "2639-06-22 (BC)");
            psDate.setDate(1, Date.valueOf(LocalDate.of(-2638, 6, 22)), plusTwo);
            assertEquals(executeForText(psDate), "2639-06-22 (BC)");
            psDate.setDate(1, Date.valueOf(LocalDate.of(1000, 1, 1)), utc);
            assertEquals(executeForText(psDate), "1000-01-01");
            psDate.setDate(1, Date.valueOf(LocalDate.of(2024, 7, 21)), plusTwo);
            assertEquals(executeForText(psDate), "2024-07-21");
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_bce_timestamp_read() throws Exception {
        String sql = "SELECT TIMESTAMP '0491-09-12 (BC) 09:00:00.123456' AS ts,"
                     + " '0001-01-01 (BC) 00:00:00'::TIMESTAMP_S AS ts_s,"
                     + " '0002-12-31 (BC) 23:59:59.123'::TIMESTAMP_MS AS ts_ms,"
                     + " TIMESTAMP '1000-01-01 10:30:00' AS ts_julian,"
                     + " DATE '2639-06-22 (BC)' AS d";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());

            LocalDateTime ts = LocalDateTime.of(-490, 9, 12, 9, 0, 0, 123456000);
            assertEquals(rs.getObject("ts", LocalDateTime.class), ts);
            // the legacy values have the same fields, the era is not printed by them
            assertEquals(rs.getTimestamp("ts"), Timestamp.valueOf(ts));
            assertEquals(rs.getObject("ts"), Timestamp.valueOf(ts));
            assertEquals(rs.getTimestamp("ts").toString(), "0491-09-12 09:00:00.123456");
            assertEquals(rs.getDate("ts"), Date.valueOf(ts.toLocalDate()));
            // the text has the year of java.time, the same as the text of the dates
            assertEquals(rs.getString("ts"), "-0490-09-12 09:00:00.123456");

            assertEquals(rs.getObject("ts_s", LocalDateTime.class), LocalDateTime.of(0, 1, 1, 0, 0, 0));
            assertEquals(rs.getString("ts_s"), "0000-01-01 00:00:00.0");
            assertEquals(rs.getObject("ts_ms", LocalDateTime.class),
                         LocalDateTime.of(-1, 12, 31, 23, 59, 59, 123000000));
            assertEquals(rs.getString("ts_ms"), "-0001-12-31 23:59:59.123");

            assertEquals(rs.getObject("ts_julian", LocalDateTime.class), LocalDateTime.of(1000, 1, 1, 10, 30, 0));
            assertEquals(rs.getString("ts_julian"), "1000-01-01 10:30:00.0");

            assertEquals(rs.getObject("d"), LocalDate.of(-2638, 6, 22));
            assertEquals(rs.getObject("d", LocalDate.class), LocalDate.of(-2638, 6, 22));
            assertEquals(rs.getDate("d"), Date.valueOf(LocalDate.of(-2638, 6, 22)));
            assertEquals(rs.getString("d"), "-2638-06-22");
            assertEquals(rs.getObject("d", LocalDateTime.class), LocalDateTime.of(-2638, 6, 22, 0, 0, 0));

            assertFalse(rs.next());
        }

        // the text of the BCE values is accepted by DuckDB
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT TIMESTAMP '-0490-09-12 09:00:00.123456' = TIMESTAMP "
                                              + "'0491-09-12 (BC) 09:00:00.123456', DATE '-2638-06-22' = DATE "
                                              + "'2639-06-22 (BC)'")) {
            assertTrue(rs.next());
            assertTrue(rs.getBoolean(1));
            assertTrue(rs.getBoolean(2));
        }
    }

    // The values that are read from a table are found there when they are bound back as the parameters
    public static void test_bce_round_trip() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE bce (id INTEGER, d DATE, ts TIMESTAMP)");
            stmt.execute("INSERT INTO bce VALUES"
                         + " (1, '2639-06-22 (BC)', '0491-09-12 (BC) 09:00:00.123456'),"
                         + " (2, '0001-01-01 (BC)', '0001-12-31 (BC) 23:59:59'),"
                         + " (3, '0001-01-01', '0001-01-01 00:00:00'),"
                         + " (4, '1000-01-01', '1000-01-01 10:30:00'),"
                         + " (5, '1582-10-04', '1582-10-15 00:00:00'),"
                         + " (6, '2024-07-21', '2024-07-21 12:34:56.123456')");
            try (ResultSet rs = stmt.executeQuery("SELECT id, d, ts FROM bce ORDER BY id");
                 PreparedStatement ps = conn.prepareStatement("SELECT id FROM bce WHERE d = ? AND ts = ?")) {
                int rows = 0;
                while (rs.next()) {
                    rows++;
                    int id = rs.getInt(1);

                    ps.setDate(1, rs.getDate(2));
                    ps.setTimestamp(2, rs.getTimestamp(3));
                    assertRoundTrip(ps, id);

                    // LocalDate and java.sql.Timestamp
                    ps.setObject(1, rs.getObject(2));
                    ps.setObject(2, rs.getObject(3));
                    assertRoundTrip(ps, id);

                    ps.setObject(1, rs.getObject(2, LocalDate.class));
                    ps.setObject(2, rs.getObject(3, LocalDateTime.class));
                    assertRoundTrip(ps, id);

                    // the text of the values
                    ps.setString(1, rs.getString(2));
                    ps.setString(2, rs.getString(3));
                    assertRoundTrip(ps, id);
                }
                assertEquals(rows, 6);
            }
        }
    }

    private static void assertRoundTrip(PreparedStatement ps, int id) throws Exception {
        try (ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next(), "row " + id + " is not found");
            assertEquals(rs.getInt(1), id);
            assertFalse(rs.next());
        }
    }

    // The conversions of the legacy values are the opposite ones to the conversions of the JDK in all time zones
    public static void test_bce_sql_types_conversion() throws Exception {
        LocalDateTime[] values = {LocalDateTime.of(-5000, 3, 1, 0, 0, 0),
                                  LocalDateTime.of(-490, 9, 12, 9, 0, 0, 123456000),
                                  LocalDateTime.of(-100, 2, 28, 12, 0, 0),
                                  LocalDateTime.of(-1, 12, 31, 23, 59, 59),
                                  LocalDateTime.of(0, 1, 1, 0, 0, 0),
                                  LocalDateTime.of(0, 12, 31, 23, 59, 59, 999999000),
                                  LocalDateTime.of(1, 1, 1, 0, 0, 0),
                                  LocalDateTime.of(4, 2, 29, 6, 0, 0),
                                  LocalDateTime.of(1000, 1, 1, 10, 30, 0),
                                  LocalDateTime.of(1582, 10, 4, 12, 0, 0),
                                  LocalDateTime.of(1582, 10, 15, 0, 0, 0),
                                  LocalDateTime.of(1582, 12, 31, 23, 0, 0),
                                  LocalDateTime.of(1583, 1, 1, 0, 0, 0),
                                  LocalDateTime.of(1700, 6, 15, 12, 0, 0),
                                  LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654000),
                                  LocalDateTime.of(2024, 7, 21, 12, 34, 56, 123456000)};
        TimeZone defaultTimeZone = TimeZone.getDefault();
        try {
            for (String id : new String[] {"UTC", "America/New_York", "Asia/Kolkata", "Europe/Dublin",
                                           "Pacific/Kiritimati", "Pacific/Pago_Pago"}) {
                TimeZone.setDefault(TimeZone.getTimeZone(id));
                for (LocalDateTime ldt : values) {
                    String label = ldt + " in " + id;
                    Timestamp timestamp = Timestamp.valueOf(ldt);
                    assertEquals(DuckDBTimestamp.sqlTimestampToLocalDateTime(timestamp), ldt, label);
                    assertEquals(new DuckDBTimestamp(timestamp).toLocalDateTime(), ldt, label);
                    assertEquals(new DuckDBTimestamp(timestamp).toSqlTimestamp(), timestamp, label);

                    LocalDate ld = ldt.toLocalDate();
                    Date date = Date.valueOf(ld);
                    assertEquals(DuckDBTimestamp.sqlDateToLocalDate(date), ld, label);
                    assertEquals(new DuckDBDate(date).getDaysSinceEpoch(), ld.toEpochDay(), label);
                    assertEquals(new DuckDBDate(ld).getDaysSinceEpoch(), ld.toEpochDay(), label);
                }
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_bce_varchar() throws Exception {
        LocalDateTime ldt = LocalDateTime.of(-490, 9, 12, 9, 0, 0, 123456000);
        LocalDate ld = LocalDate.of(-2638, 6, 22);
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            // the text of DuckDB and the text with the year of java.time
            for (String text : new String[] {"0491-09-12 (BC) 09:00:00.123456", "-0490-09-12 09:00:00.123456",
                                             "  491-9-12 (BC) 9:0:0.123456000 "}) {
                try (ResultSet rs = stmt.executeQuery("SELECT '" + text + "'::VARCHAR")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getTimestamp(1), Timestamp.valueOf(ldt), text);
                    assertEquals(DuckDBTimestamp.sqlTimestampToLocalDateTime(rs.getTimestamp(1)), ldt, text);
                    assertEquals(rs.getTimestamp(1, new GregorianCalendar(TimeZone.getTimeZone("GMT+02:00"))),
                                 Timestamp.valueOf(ldt), text);
                }
            }
            for (String text : new String[] {"2639-06-22 (BC)", "-2638-06-22", " 2639-6-22 (BC) "}) {
                try (ResultSet rs = stmt.executeQuery("SELECT '" + text + "'::VARCHAR")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), Date.valueOf(ld), text);
                    assertEquals(DuckDBTimestamp.sqlDateToLocalDate(rs.getDate(1)), ld, text);
                }
            }
            try (ResultSet rs = stmt.executeQuery("SELECT '0491-09-12 (BC) 09:00:00'::VARCHAR, '0001-01-01 (BC)'")) {
                assertTrue(rs.next());
                assertEquals(rs.getTimestamp(1), Timestamp.valueOf(LocalDateTime.of(-490, 9, 12, 9, 0, 0)));
                assertEquals(rs.getDate(2), Date.valueOf(LocalDate.of(0, 1, 1)));
            }

            // the text, that DuckDB and getString return for the values, is read as the same values
            try (ResultSet rs =
                     stmt.executeQuery("SELECT ts, CAST(ts AS VARCHAR), d, CAST(d AS VARCHAR) FROM (VALUES"
                                       + " (TIMESTAMP '0491-09-12 (BC) 09:00:00.123456', DATE '0491-09-12 (BC)'),"
                                       + " (TIMESTAMP '0001-12-31 (BC) 23:59:59', DATE '0001-01-01 (BC)'),"
                                       + " (TIMESTAMP '0002-01-01 (BC) 00:00:00', DATE '0002-12-31 (BC)'),"
                                       + " (TIMESTAMP '5001-03-01 (BC) 00:00:00.5', DATE '2639-06-22 (BC)'),"
                                       + " (TIMESTAMP '290309-12-22 (BC) 00:00:00', DATE '5877642-06-25 (BC)'),"
                                       + " (TIMESTAMP '0001-01-01 00:00:00', DATE '0001-01-01'),"
                                       + " (TIMESTAMP '1000-01-01 10:30:00', DATE '1000-01-01'),"
                                       + " (TIMESTAMP '2024-07-21 12:34:56.123456', DATE '2024-07-21')"
                                       + ") t(ts, d)");
                 PreparedStatement ps = conn.prepareStatement("SELECT ?::VARCHAR, ?::VARCHAR")) {
                int rows = 0;
                while (rs.next()) {
                    String label = rs.getString(2) + ", " + rs.getString(4);
                    assertEquals(rs.getTimestamp(2), rs.getTimestamp(1), label);
                    assertEquals(rs.getDate(4), rs.getDate(3), label);
                    ps.setString(1, rs.getString(1));
                    ps.setString(2, rs.getString(3));
                    try (ResultSet rsText = ps.executeQuery()) {
                        assertTrue(rsText.next());
                        assertEquals(rsText.getTimestamp(1), rs.getTimestamp(1), label);
                        assertEquals(rsText.getDate(2), rs.getDate(3), label);
                    }
                    rows++;
                }
                assertEquals(rows, 8);
            }

            // the time is required in the text of a timestamp and is not allowed in the text of a date
            for (String text :
                 new String[] {"0491-09-12 (BC)", "-0490-09-12", "0491-09-12 (BC) 09:00", "0491-09-12 (BC) 09:00:00+00",
                               "0491-09-12 09:00:00 (BC)", "0491-13-12 (BC) 09:00:00", "0491-09-12 (BC) 24:00:00",
                               "-0490-09-12 (BC) 09:00:00", "0000-09-12 (BC) 09:00:00", "-0000-09-12 09:00:00"}) {
                try (ResultSet rs = stmt.executeQuery("SELECT '" + text + "'::VARCHAR")) {
                    assertTrue(rs.next());
                    try {
                        rs.getTimestamp(1);
                        fail("no exception for: " + text);
                    } catch (SQLException e) {
                        assertEquals(e.getErrorCode(), ErrorCode.VECTOR_BCE_TEXT_INVALID.getCode(), text);
                        assertTrue(e.getMessage().contains(text), e.getMessage());
                    }
                }
            }
            for (String text : new String[] {"0491-09-12 (BC) 09:00:00", "-0490-09-12 09:00:00", "0491-02-30 (BC)",
                                             "-0490-09", "0491-09-12(BC)", "(BC)", "-"}) {
                try (ResultSet rs = stmt.executeQuery("SELECT '" + text + "'::VARCHAR")) {
                    assertTrue(rs.next());
                    try {
                        rs.getDate(1);
                        fail("no exception for: " + text);
                    } catch (SQLException e) {
                        assertEquals(e.getErrorCode(), ErrorCode.VECTOR_BCE_TEXT_INVALID.getCode(), text);
                        assertTrue(e.getMessage().contains(text), e.getMessage());
                    }
                }
            }
        }
    }

    public static void test_time_end_of_day() throws Exception {
        String sql = "SELECT TIME '24:00:00', TIME_NS '24:00:00', TIMETZ '24:00:00+05:30', "
                     + "TIME '23:59:59.999999', TIME_NS '23:59:59.999999999'";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1, LocalTime.class), LocalTime.MAX);
            assertEquals(rs.getObject(2, LocalTime.class), LocalTime.MAX);
            assertEquals(rs.getObject(3, OffsetTime.class), LocalTime.MAX.atOffset(ZoneOffset.of("+05:30")));
            assertEquals(rs.getObject(3, LocalTime.class), LocalTime.MAX);
            for (int i = 1; i <= 3; i++) {
                assertEquals(rs.getTime(i), Time.valueOf("23:59:59"));
            }
            assertEquals(rs.getString(1), "24:00:00");
            assertEquals(rs.getString(2), "24:00:00");
            assertEquals(rs.getString(3), "24:00:00+05:30");

            assertEquals(rs.getObject(4), LocalTime.parse("23:59:59.999999"));
            assertEquals(rs.getObject(5), LocalTime.MAX);
            assertEquals(rs.getString(5), "23:59:59.999999999");
        }
    }

    public static void test_time_end_of_day_nested() throws Exception {
        String sql = "SELECT [TIME '24:00:00', TIME '01:02:03'], [TIME_NS '24:00:00'], "
                     + "{'a': TIMETZ '24:00:00+01', 'b': TIME '24:00:00'}, "
                     + "MAP {TIME '24:00:00': TIMETZ '24:00:00-02'}, union_value(t := TIME '24:00:00')";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            Object[] times = (Object[]) rs.getArray(1).getArray();
            assertEquals(times.length, 2);
            assertEquals(times[0], LocalTime.MAX);
            assertEquals(times[1], LocalTime.of(1, 2, 3));
            Object[] timesNs = (Object[]) rs.getArray(2).getArray();
            assertEquals(timesNs.length, 1);
            assertEquals(timesNs[0], LocalTime.MAX);
            Object[] fields = ((Struct) rs.getObject(3)).getAttributes();
            assertEquals(fields.length, 2);
            assertEquals(fields[0], LocalTime.MAX.atOffset(ZoneOffset.ofHours(1)));
            assertEquals(fields[1], LocalTime.MAX);
            assertEquals(rs.getObject(4),
                         Collections.singletonMap(LocalTime.MAX, LocalTime.MAX.atOffset(ZoneOffset.ofHours(-2))));
            assertEquals(rs.getObject(5), LocalTime.MAX);
            // the text of the nested values is the one of DuckDB
            for (int i = 1; i <= 5; i++) {
                String text = rs.getString(i);
                assertTrue(text.contains("24:00:00"), text);
                assertFalse(text.contains("23:59:59"), text);
            }
            assertFalse(rs.next());
        }
    }

    public static void test_time_end_of_day_variant() throws Exception {
        String sql = "SELECT TIME '24:00:00'::VARIANT, TIME_NS '24:00:00'::VARIANT, TIMETZ '24:00:00+05:30'::VARIANT, "
                     + "TIME_NS '23:59:59.999999999'::VARIANT, TIME '12:34:56'::VARIANT, NULL::VARIANT";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1), LocalTime.MAX);
            assertEquals(rs.getString(1), "24:00:00");
            assertEquals(rs.getObject(2), LocalTime.MAX);
            assertEquals(rs.getString(2), "24:00:00");
            assertEquals(rs.getObject(3), LocalTime.MAX.atOffset(ZoneOffset.of("+05:30")));
            assertEquals(rs.getString(3), "24:00:00+05:30");
            assertEquals(rs.getObject(4), LocalTime.MAX);
            assertEquals(rs.getString(4), "23:59:59.999999999");
            assertEquals(rs.getString(5), "12:34:56");
            assertNull(rs.getString(6));
            assertTrue(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    public static void test_time_end_of_day_round_trip() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE src AS SELECT TIME '24:00:00' AS t, TIMETZ '24:00:00+05:30' AS tz");
            stmt.execute("CREATE TABLE dst (id INTEGER, t TIME, tz TIMETZ)");
            LocalTime time;
            OffsetTime timeTz;
            try (ResultSet rs = stmt.executeQuery("SELECT t, tz FROM src")) {
                assertTrue(rs.next());
                time = rs.getObject(1, LocalTime.class);
                timeTz = rs.getObject(2, OffsetTime.class);
            }

            // the values that were read are written back unchanged
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO dst VALUES (1, ?, NULL)")) {
                ps.setObject(1, time);
                assertEquals(ps.executeUpdate(), 1);
            }
            try (DuckDBAppender appender = conn.createAppender("dst")) {
                appender.beginRow().append(2).append(time).append(timeTz).endRow();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT dst.t::VARCHAR, dst.tz::VARCHAR, dst.t = src.t, "
                                                  + "dst.tz = src.tz FROM dst, src ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "24:00:00");
                assertTrue(rs.getBoolean(3));
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "24:00:00");
                assertEquals(rs.getString(2), "24:00:00+05:30");
                assertTrue(rs.getBoolean(3));
                assertTrue(rs.getBoolean(4));
                assertFalse(rs.next());
            }

            // a parameter is equal to the value it was read from
            try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM src WHERE t = ?")) {
                ps.setObject(1, time);
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getLong(1), 1L);
                }
            }

            // only LocalTime.MAX is written as 24:00:00, other values are truncated to microseconds
            LocalTime beforeMax = LocalTime.MAX.minusNanos(1);
            stmt.execute("DELETE FROM dst");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO dst VALUES (1, ?, NULL)")) {
                ps.setObject(1, beforeMax);
                assertEquals(ps.executeUpdate(), 1);
            }
            try (DuckDBAppender appender = conn.createAppender("dst")) {
                appender.beginRow().append(2).append(beforeMax).append(beforeMax.atOffset(ZoneOffset.UTC)).endRow();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT t, tz FROM dst ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), LocalTime.parse("23:59:59.999999"));
                assertTrue(rs.next());
                assertEquals(rs.getObject(1), LocalTime.parse("23:59:59.999999"));
                assertEquals(rs.getObject(2), OffsetTime.parse("23:59:59.999999Z"));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_time_tz_get_local_time() throws Exception {
        String sql = "SELECT TIMETZ '01:02:03.456789+12:30:45' AS i, TIMETZ '24:00:00-08' AS j, NULL::TIMETZ AS k";
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             DuckDBResultSet rs = (DuckDBResultSet) stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            // the offset is dropped, the time is not moved to another offset
            LocalTime expected = LocalTime.of(1, 2, 3, 456789000);
            assertEquals(rs.getLocalTime(1), expected);
            assertFalse(rs.wasNull());
            assertEquals(rs.getLocalTime("i"), expected);
            assertEquals(rs.getObject(1, LocalTime.class), expected);
            assertEquals(rs.getObject("i", LocalTime.class), expected);
            assertEquals(rs.getLocalTime(2), LocalTime.MAX);
            assertEquals(rs.getObject(2, LocalTime.class), LocalTime.MAX);
            assertNull(rs.getLocalTime(3));
            assertTrue(rs.wasNull());
            assertNull(rs.getObject(3, LocalTime.class));
            assertTrue(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    public static void test_time_tz() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement s = conn.createStatement()) {
            s.execute("set timezone = 'UTC'");
            s.executeUpdate("create table t (i time with time zone)");
            try (ResultSet rs = conn.getMetaData().getColumns(null, "%", "t", "i");) {
                rs.next();

                assertEquals(rs.getString("TYPE_NAME"), "TIME WITH TIME ZONE");
                assertEquals(rs.getInt("DATA_TYPE"), Types.TIME_WITH_TIMEZONE);
            }

            s.execute(
                "INSERT INTO t VALUES ('01:01:00'), ('01:02:03+12:30:45'), ('04:05:06-03:10'), ('07:08:09+15:59:59');");
            try (ResultSet rs = s.executeQuery("SELECT * FROM t")) {
                rs.next();
                assertEquals(rs.getObject(1), OffsetTime.of(LocalTime.of(1, 1), ZoneOffset.UTC));
                rs.next();
                assertEquals(rs.getObject(1),
                             OffsetTime.of(LocalTime.of(1, 2, 3), ZoneOffset.ofHoursMinutesSeconds(12, 30, 45)));
                rs.next();
                assertEquals(rs.getObject(1),
                             OffsetTime.of(LocalTime.of(4, 5, 6), ZoneOffset.ofHoursMinutesSeconds(-3, -10, 0)));
                rs.next();
                assertEquals(rs.getObject(1),
                             OffsetTime.of(LocalTime.of(7, 8, 9), ZoneOffset.ofHoursMinutesSeconds(15, 59, 59)));
            }
        }
    }

    public static void test_time_tz_get_object_offset_time() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try {
            try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement s = conn.createStatement()) {
                s.executeUpdate("CREATE TABLE t (i TIME WITH TIME ZONE)");
                s.execute("INSERT INTO t VALUES ('01:02:03+12:30:45'), ('04:05:06-03:10'), (NULL)");
                try (ResultSet rs = s.executeQuery("SELECT * FROM t")) {
                    assertEquals(rs.getMetaData().getColumnClassName(1), OffsetTime.class.getName());
                    assertTrue(rs.next());
                    assertEquals(rs.getObject(1, LocalTime.class), LocalTime.of(1, 2, 3));
                    assertEquals(rs.getObject(1, OffsetTime.class),
                                 OffsetTime.of(LocalTime.of(1, 2, 3), ZoneOffset.ofHoursMinutesSeconds(12, 30, 45)));
                    assertEquals(rs.getObject("i", OffsetTime.class),
                                 OffsetTime.of(LocalTime.of(1, 2, 3), ZoneOffset.ofHoursMinutesSeconds(12, 30, 45)));
                    assertTrue(rs.next());
                    assertEquals(rs.getObject(1, OffsetTime.class),
                                 OffsetTime.of(LocalTime.of(4, 5, 6), ZoneOffset.ofHoursMinutesSeconds(-3, -10, 0)));
                    assertTrue(rs.next());
                    assertNull(rs.getObject(1, OffsetTime.class));
                    assertTrue(rs.wasNull());
                    assertFalse(rs.next());
                }
                try (ResultSet rs = s.executeQuery("SELECT '01:02:03'::TIME, 'foo'")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject(1, OffsetTime.class),
                                 OffsetTime.of(LocalTime.of(1, 2, 3), ZoneOffset.UTC));
                    assertThrows(() -> { rs.getObject(2, OffsetTime.class); }, SQLException.class);
                }
            }
        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_time_ns() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement s = conn.createStatement()) {
            s.executeUpdate("create table t (i time_ns)");
            try (ResultSet rs = conn.getMetaData().getColumns(null, "%", "t", "i");) {
                rs.next();

                assertEquals(rs.getString("TYPE_NAME"), "TIME_NS");
                assertEquals(rs.getInt("DATA_TYPE"), Types.OTHER);
            }

            s.execute("INSERT INTO t VALUES ('01:01:00'), ('01:02:03.456789012')");
            try (ResultSet rs = s.executeQuery("SELECT * FROM t")) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1, LocalTime.class), LocalTime.of(1, 1));
                assertTrue(rs.next());
                assertEquals(rs.getObject(1, LocalTime.class), LocalTime.of(1, 2, 3, 456789012));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_local_time_getter_ns() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE t (i TIME_NS)");
            stmt.execute("INSERT INTO t VALUES ('01:02:03.456789012')");
            try (DuckDBResultSet rs = (DuckDBResultSet) stmt.executeQuery("SELECT i FROM t")) {
                assertTrue(rs.next());
                assertEquals(rs.getLocalTime(1), LocalTime.of(1, 2, 3, 456789012));
                assertFalse(rs.wasNull());
                assertEquals(rs.getLocalTime("i"), LocalTime.of(1, 2, 3, 456789012));
                assertFalse(rs.wasNull());
                assertFalse(rs.next());
            }
        }
    }

    public static void test_local_time_getter_null() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE t (i TIME_NS)");
            stmt.execute("INSERT INTO t VALUES ('01:02:03.456789012'), (NULL)");
            try (DuckDBResultSet rs = (DuckDBResultSet) stmt.executeQuery("SELECT i FROM t ORDER BY rowid")) {
                assertTrue(rs.next());
                assertEquals(rs.getLocalTime(1), LocalTime.of(1, 2, 3, 456789012));
                assertFalse(rs.wasNull());

                assertTrue(rs.next());
                assertNull(rs.getLocalTime(1));
                assertTrue(rs.wasNull());
                assertNull(rs.getLocalTime("i"));
                assertTrue(rs.wasNull());

                assertFalse(rs.next());
            }
        }
    }

    public static void test_local_time_getter_invalid_index() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             DuckDBResultSet rs = (DuckDBResultSet) stmt.executeQuery("SELECT TIME '01:02:03' AS t")) {
            assertThrows(() -> rs.getLocalTime(1), SQLException.class);
            assertThrows(() -> rs.getLocalTime("t"), SQLException.class);
            assertTrue(rs.next());
            assertThrows(() -> rs.getLocalTime(0), SQLException.class);
            assertThrows(() -> rs.getLocalTime(2), SQLException.class);
            assertThrows(() -> rs.getLocalTime("nope"), SQLException.class);
            assertFalse(rs.next());
            assertThrows(() -> rs.getLocalTime(1), SQLException.class);
            assertThrows(() -> rs.getLocalTime("t"), SQLException.class);
        }
    }

    public static void test_local_time_getter_closed() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            DuckDBResultSet rs = (DuckDBResultSet) stmt.executeQuery("SELECT TIME '01:02:03' AS t");
            assertTrue(rs.next());
            rs.close();
            assertThrows(() -> rs.getLocalTime(1), SQLException.class);
            assertThrows(() -> rs.getLocalTime("t"), SQLException.class);
        }
    }

    public static void test_bug532_timestamp() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE t0(c0 DATETIME);");
            stmt.execute("INSERT INTO t0 VALUES(DATE '1-1-1');");
            try (ResultSet rs = stmt.executeQuery("SELECT t0.c0 FROM t0; ")) {
                rs.next();
                rs.getObject(1);
            }
        }
    }

    public static void test_negative_fractional_timestamp_micros() throws Exception {
        // Whole microseconds since the epoch must round toward negative infinity (floor).
        // The previous RefLocalDateTime.until(..., MICROS) truncated toward zero, rounding a
        // pre-epoch sub-microsecond remainder up by one microsecond.

        // -1ns since the epoch -> floor -1us
        LocalDateTime minus1Ns = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999999);
        assertEquals(-1L, DuckDBTimestamp.localDateTime2Micros(minus1Ns));
        assertEquals(-1L, new DuckDBTimestamp(minus1Ns).getMicrosEpoch());
        assertEquals(-1L, new DuckDBTimestamp(Timestamp.valueOf(minus1Ns)).getMicrosEpoch());

        // -1001ns since the epoch -> floor -2us
        LocalDateTime minus1001Ns = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999998999);
        assertEquals(-2L, DuckDBTimestamp.localDateTime2Micros(minus1001Ns));
        assertEquals(-2L, new DuckDBTimestamp(minus1001Ns).getMicrosEpoch());

        // Pre-1970 with a sub-microsecond remainder: .987654321 floors to .987654, not .987655
        LocalDateTime pre1970 = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654321);
        assertEquals(-12346L, DuckDBTimestamp.localDateTime2Micros(pre1970));
        assertEquals(-12346L, new DuckDBTimestamp(pre1970).getMicrosEpoch());
        assertEquals(-12346L, new DuckDBTimestamp(Timestamp.valueOf(pre1970)).getMicrosEpoch());
        assertEquals(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654000),
                     new DuckDBTimestamp(pre1970).toLocalDateTime());

        // Pre-epoch but already a whole number of microseconds: exact, unchanged
        LocalDateTime wholeMicrosPreEpoch = LocalDateTime.of(1965, 1, 1, 0, 0, 0, 123456000);
        assertEquals(-157766399876544L, DuckDBTimestamp.localDateTime2Micros(wholeMicrosPreEpoch));
        assertEquals(wholeMicrosPreEpoch, new DuckDBTimestamp(wholeMicrosPreEpoch).toLocalDateTime());

        // Positive fraction still floors (truncates) as before
        LocalDateTime positive = LocalDateTime.of(2021, 7, 29, 21, 13, 11, 123456789);
        assertEquals(1627593191123456L, DuckDBTimestamp.localDateTime2Micros(positive));
        assertEquals(1627593191123456L, new DuckDBTimestamp(positive).getMicrosEpoch());
        assertEquals(1627593191123456L, new DuckDBTimestamp(Timestamp.valueOf(positive)).getMicrosEpoch());

        // The same instant expressed with different offsets must map to the same micros
        Instant instant = Instant.ofEpochSecond(1627679591L, 123456789L);
        ZoneOffset[] offsets = {ZoneOffset.UTC, ZoneOffset.ofHours(5), ZoneOffset.ofHoursMinutes(5, 30),
                                ZoneOffset.ofHours(-8)};
        for (ZoneOffset offset : offsets) {
            OffsetDateTime odt = OffsetDateTime.ofInstant(instant, offset);
            assertEquals(1627679591123456L, DuckDBTimestamp.localDateTime2Micros(
                                                odt.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime()));
            assertEquals(1627679591123456L, new DuckDBTimestamp(odt).getMicrosEpoch());
        }
    }

    public static void test_timestamp_negative_fraction_jdbc() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?::TIMESTAMP")) {
            ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654321)));
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654000),
                             rs.getObject(1, LocalDateTime.class));
                assertEquals("1969-12-31 23:59:59.987654", rs.getTimestamp(1).toString());
            }
        }
    }

    public static void test_timestamp_before_epoch() throws Exception {
        TimeZone defaultTimeZone = TimeZone.getDefault();
        TimeZone activeTimeZone = TimeZone.getTimeZone("Europe/Sofia");
        TimeZone.setDefault(activeTimeZone);
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            try (ResultSet rs = stmt.executeQuery("SELECT TIMESTAMP '1969-01-01 00:00:00.123456'")) {
                rs.next();
                assertEquals(rs.getObject(1, LocalDateTime.class), LocalDateTime.of(1969, 1, 1, 0, 0, 0, 123456000));
            }

            try (ResultSet rs = stmt.executeQuery("SELECT TIMESTAMP_NS '1969-01-01 00:00:00.123456789'")) {
                rs.next();
                assertEquals(rs.getObject(1, LocalDateTime.class), LocalDateTime.of(1969, 1, 1, 0, 0, 0, 123456789));
            }

            //            try (ResultSet rs = stmt.executeQuery("SELECT TIMESTAMP WITH TIME ZONE '1969-01-01
            //            00:00:00.123456Z'")) {
            try (ResultSet rs = stmt.executeQuery("SELECT '1969-01-01 00:00:00.123456Z'::TIMESTAMP WITH TIME ZONE")) {
                rs.next();
                assertEquals(rs.getObject(1, LocalDateTime.class), LocalDateTime.of(1969, 1, 1, 2, 0, 0, 123456000));
            }

        } finally {
            TimeZone.setDefault(defaultTimeZone);
        }
    }

    public static void test_timestamp_read_ts_from_date() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT '2020-01-02'::DATE")) {
            assertTrue(rs.next());
            assertEquals(rs.getTimestamp(1).toLocalDateTime().toLocalDate(), LocalDate.of(2020, 1, 2));
            assertFalse(rs.next());
        }
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT NULL::DATE")) {
            assertTrue(rs.next());
            assertNull(rs.getTimestamp(1));
            assertTrue(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    // Safe epoch-nanoseconds -> UTC LocalDateTime conversion; Long.MAX_VALUE / -Long.MAX_VALUE are the TIMESTAMP_NS
    // infinity sentinels in the native representation, so only finite values are bound.
    private static LocalDateTime utcFromEpochNanos(long epochNanos) {
        return LocalDateTime.ofEpochSecond(Math.floorDiv(epochNanos, 1_000_000_000L),
                                           (int) Math.floorMod(epochNanos, 1_000_000_000L), ZoneOffset.UTC);
    }

    public static void test_timestamp_ns_bind_keeps_nanoseconds() throws Exception {
        LocalDateTime expected = LocalDateTime.of(2026, 2, 20, 12, 0, 0, 123456789);
        long expectedNanos = 1771588800123456789L;
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind (id INT, ts TIMESTAMP_NS)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, Timestamp.valueOf(expected));
                ps.execute();
                ps.setInt(1, 2);
                ps.setObject(2, Timestamp.valueOf(expected));
                ps.execute();
                ps.setInt(1, 3);
                ps.setObject(2, expected);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT epoch_ns(ts), ts FROM ns_bind ORDER BY id")) {
                for (int i = 0; i < 3; i++) {
                    assertTrue(rs.next());
                    assertEquals(expectedNanos, rs.getLong(1));
                    assertEquals(expected, rs.getObject(2, LocalDateTime.class));
                }
                assertEquals(expected, rs.getTimestamp(2).toLocalDateTime());
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamp_ns_bind_pre_epoch_negative_fractions() throws Exception {
        // -12345679ns since the epoch (-0.012345679s), and the -1ns case: fractions must floor exactly.
        LocalDateTime preEpoch = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 987654321);
        LocalDateTime minusOneNano = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999999);
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_pre (id INT, ts TIMESTAMP_NS)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_pre VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, Timestamp.valueOf(preEpoch));
                ps.execute();
                ps.setInt(1, 2);
                ps.setObject(2, minusOneNano);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT epoch_ns(ts), ts FROM ns_bind_pre ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(-12345679L, rs.getLong(1));
                assertEquals(preEpoch, rs.getObject(2, LocalDateTime.class));
                assertTrue(rs.next());
                assertEquals(-1L, rs.getLong(1));
                assertEquals(minusOneNano, rs.getObject(2, LocalDateTime.class));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamp_ns_bind_with_calendar_wall_clock() throws Exception {
        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_cal (id INT, ts TIMESTAMP_NS)");
            Timestamp ts = Timestamp.valueOf(LocalDateTime.of(2024, 3, 5, 6, 7, 8, 123456789));
            Calendar utcCal = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.US);
            Calendar laCal = new GregorianCalendar(TimeZone.getTimeZone("America/Los_Angeles"), Locale.US);
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_cal VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, ts, utcCal);
                ps.execute();
                ps.setInt(1, 2);
                ps.setTimestamp(2, ts, laCal);
                ps.execute();
                ps.setInt(1, 3);
                ps.setTimestamp(2, ts, null);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT ts FROM ns_bind_cal ORDER BY id")) {
                // the calendar overload keeps the wall clock of the calendar's zone, nanoseconds included
                assertTrue(rs.next());
                assertEquals(LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC")),
                             rs.getObject(1, LocalDateTime.class));
                assertTrue(rs.next());
                assertEquals(LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("America/Los_Angeles")),
                             rs.getObject(1, LocalDateTime.class));
                assertTrue(rs.next());
                assertEquals(LocalDateTime.ofInstant(ts.toInstant(), ZoneId.of("UTC")),
                             rs.getObject(1, LocalDateTime.class));
                assertFalse(rs.next());
            }
        } finally {
            TimeZone.setDefault(originalTz);
        }
    }

    public static void test_timestamp_ns_bind_null() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_null (id INT, ts TIMESTAMP_NS)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_null VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, null);
                ps.execute();
                ps.setInt(1, 2);
                ps.setObject(2, (Timestamp) null);
                ps.execute();
                ps.setInt(1, 3);
                ps.setObject(2, (LocalDateTime) null);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT ts FROM ns_bind_null ORDER BY id")) {
                for (int i = 0; i < 3; i++) {
                    assertTrue(rs.next());
                    assertNull(rs.getObject(1));
                    assertTrue(rs.wasNull());
                    assertNull(rs.getObject(1, LocalDateTime.class));
                    assertTrue(rs.wasNull());
                    assertNull(rs.getTimestamp(1));
                    assertTrue(rs.wasNull());
                }
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamp_ns_bind_finite_bounds() throws Exception {
        // Only Long.MAX_VALUE (infinity) and -Long.MAX_VALUE (-infinity) are reserved by native timestamp_ns_t; every
        // other int64 value is finite, Long.MIN_VALUE included. All finite boundaries must round-trip exactly,
        // without wrapping or being truncated to microseconds.
        long[] finiteBounds = {Long.MAX_VALUE - 1, Long.MIN_VALUE, -Long.MAX_VALUE + 1};
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_bounds (id INT, ts TIMESTAMP_NS)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_bounds VALUES (?, ?)")) {
                for (int i = 0; i < finiteBounds.length; i++) {
                    ps.setInt(1, i + 1);
                    ps.setTimestamp(2, Timestamp.valueOf(utcFromEpochNanos(finiteBounds[i])));
                    ps.execute();
                }
            }
            try (ResultSet rs = stmt.executeQuery("SELECT epoch_ns(ts), ts FROM ns_bind_bounds ORDER BY id")) {
                for (long bound : finiteBounds) {
                    assertTrue(rs.next());
                    assertEquals(bound, rs.getLong(1));
                    assertEquals(utcFromEpochNanos(bound), rs.getObject(2, LocalDateTime.class));
                }
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamp_ns_bind_out_of_range_rejected() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_range (ts TIMESTAMP_NS)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_range VALUES (?)")) {
                assertThrows(() -> {
                    ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(2500, 1, 2, 3, 4, 5, 678901234)));
                    ps.execute();
                }, SQLException.class);
            }
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_range VALUES (?)")) {
                assertThrows(() -> {
                    ps.setObject(1, Timestamp.valueOf(LocalDateTime.of(1500, 1, 2, 3, 4, 5, 678901234)));
                    ps.execute();
                }, SQLException.class);
            }
            // out-of-range TIMESTAMP_NS bindings must not be written, truncated or wrapped
            try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM ns_bind_range")) {
                assertTrue(rs.next());
                assertEquals(0L, rs.getLong(1));
            }
        }
    }

    public static void test_timestamp_ns_bind_infinity_sentinels_rejected() throws Exception {
        // The TIMESTAMP_NS infinity bit patterns (Long.MAX_VALUE / -Long.MAX_VALUE) are not finite timestamps, so
        // binding them as plain Java Timestamp values must be rejected before anything is written.
        long[] sentinels = {Long.MAX_VALUE, -Long.MAX_VALUE};
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE ns_bind_sentinels (ts TIMESTAMP_NS)");
            for (long sentinel : sentinels) {
                Timestamp ts = Timestamp.valueOf(utcFromEpochNanos(sentinel));
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_sentinels VALUES (?)")) {
                    // the rejection happens on binding; execute() is intentionally never reached with a stale value
                    assertThrows(() -> ps.setTimestamp(1, ts), SQLException.class);
                    try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM ns_bind_sentinels")) {
                        assertTrue(rs.next());
                        assertEquals(0L, rs.getLong(1));
                    }
                }
            }
            // rejected bindings must not leave stale values behind for a later execute on the same statement
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO ns_bind_sentinels VALUES (?)")) {
                assertThrows(
                    () -> ps.setObject(1, Timestamp.valueOf(utcFromEpochNanos(Long.MAX_VALUE))), SQLException.class);
                ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(2026, 2, 20, 12, 0, 0, 123456789)));
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT epoch_ns(ts) FROM ns_bind_sentinels")) {
                assertTrue(rs.next());
                assertEquals(1771588800123456789L, rs.getLong(1));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamp_micro_bind_beyond_ns_range_unchanged() throws Exception {
        // Ordinary TIMESTAMP keeps its microsecond floor and its wider date range, so dates outside the
        // TIMESTAMP_NS range must still be bindable there.
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE micro_bind_wide (id INT, ts TIMESTAMP)");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO micro_bind_wide VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, Timestamp.valueOf(LocalDateTime.of(2500, 1, 2, 3, 4, 5, 678901234)));
                ps.execute();
                ps.setInt(1, 2);
                ps.setObject(2, LocalDateTime.of(1500, 1, 2, 3, 4, 5, 678901234));
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT ts FROM micro_bind_wide ORDER BY id")) {
                assertTrue(rs.next());
                assertEquals(LocalDateTime.of(2500, 1, 2, 3, 4, 5, 678901000), rs.getObject(1, LocalDateTime.class));
                assertTrue(rs.next());
                assertEquals(LocalDateTime.of(1500, 1, 2, 3, 4, 5, 678901000), rs.getObject(1, LocalDateTime.class));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_timestamptz_micro_precision_unchanged() throws Exception {
        TimeZone originalTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("SET TimeZone='UTC'");
            stmt.execute("CREATE TABLE tz_bind_micro (ts TIMESTAMPTZ)");
            OffsetDateTime odt = OffsetDateTime.of(2026, 2, 20, 12, 0, 0, 123456789, ZoneOffset.UTC);
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO tz_bind_micro VALUES (?)")) {
                ps.setObject(1, odt);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT epoch_ns(ts), ts FROM tz_bind_micro")) {
                assertTrue(rs.next());
                // TIMESTAMPTZ parameters stay microsecond truncated
                assertEquals(1771588800123456000L, rs.getLong(1));
                assertTrue(rs.getObject(2, OffsetDateTime.class).isEqual(odt.withNano(123456000)));
                assertFalse(rs.next());
            }
        } finally {
            TimeZone.setDefault(originalTz);
        }
    }

    public static void test_timestamp_read_ldt_from_date() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT '2020-01-02'::DATE")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1, LocalDateTime.class).toLocalDate(), LocalDate.of(2020, 1, 2));
            assertFalse(rs.next());
        }
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT NULL::DATE")) {
            assertTrue(rs.next());
            assertNull(rs.getObject(1, LocalDateTime.class));
            assertTrue(rs.wasNull());
            assertFalse(rs.next());
        }
    }
}
