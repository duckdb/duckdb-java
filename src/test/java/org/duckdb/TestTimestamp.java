package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;
import static org.duckdb.test.Assertions.assertFalse;

import java.sql.*;
import java.time.*;
import java.util.Calendar;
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
