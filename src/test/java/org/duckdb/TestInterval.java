package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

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
        long[] longs = {0,          1,      -1, 999999, 1000000, -1000000, 3600000000L, -36000000000L,
                        Long.MIN_VALUE, Long.MAX_VALUE};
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
             PreparedStatement ps =
                 conn.prepareStatement("SELECT to_months(?::INT) + to_days(?::INT) + to_microseconds(?::BIGINT)")) {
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
}
