package org.duckdb;

import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.*;
import java.util.LinkedHashMap;
import java.util.Map;

public class TestVariant {

    public static void test_variant_varchar() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'foo'::VARCHAR::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getMetaData().getColumnType(1), Types.OTHER);
            assertEquals(rs.getObject(1).getClass(), String.class);
            assertEquals(rs.getObject(1), "foo");
            assertFalse(rs.next());
        }
    }

    public static void test_variant_bool() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT TRUE::BOOL::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Boolean.class);
            assertEquals(rs.getObject(1), true);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_integrals() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 41::TINYINT::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 42::SMALLINT::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 43::INTEGER::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 44::BIGINT::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 45::HUGEINT::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Byte.class);
            assertEquals(rs.getObject(1), (byte) 41);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Short.class);
            assertEquals(rs.getObject(1), (short) 42);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Integer.class);
            assertEquals(rs.getObject(1), 43);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Long.class);
            assertEquals(rs.getObject(1), (long) 44);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), BigInteger.class);
            assertEquals(rs.getObject(1), BigInteger.valueOf(45));
            assertFalse(rs.next());
        }
    }

    public static void test_variant_floats() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 41.1::FLOAT::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 42.2::DOUBLE::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Float.class);
            assertEquals(rs.getObject(1), (float) 41.1);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Double.class);
            assertEquals(rs.getObject(1), 42.2);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_decimals() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 41.1::DECIMAL(8,1)::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 42.2::DECIMAL(38,1)::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), BigDecimal.class);
            assertEquals(rs.getObject(1), BigDecimal.valueOf(41.1));
            //            assertEquals(rs.getMetaData().getPrecision(1), 8);
            //            assertEquals(rs.getMetaData().getScale(1), 1);
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), BigDecimal.class);
            assertEquals(rs.getObject(1), BigDecimal.valueOf(42.2));
            //            assertEquals(rs.getMetaData().getPrecision(1), 38);
            //            assertEquals(rs.getMetaData().getScale(1), 1);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_null() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'foo'::VARCHAR::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT NULL::VARIANT AS col1"
                                              + " UNION ALL "
                                              + "SELECT 42::INTEGER::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), String.class);
            assertEquals(rs.getObject(1), "foo");
            assertTrue(rs.next());
            assertEquals(rs.getObject(1), null);
            assertTrue(rs.wasNull());
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), Integer.class);
            assertEquals(rs.getObject(1), 42);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_query_params() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?::VARCHAR::VARIANT AS col1"
                                                          + " UNION ALL "
                                                          + "SELECT ?::INTEGER::VARIANT AS col1")) {
            ps.setString(1, "foo");
            ps.setInt(2, 42);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(1).getClass(), String.class);
                assertEquals(rs.getObject(1), "foo");
                assertTrue(rs.next());
                assertEquals(rs.getObject(1).getClass(), Integer.class);
                assertEquals(rs.getObject(1), 42);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_variant_columns() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'foo'::VARCHAR::VARIANT AS col1, 42::INTEGER::VARIANT AS col2")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), String.class);
            assertEquals(rs.getObject(1), "foo");
            assertEquals(rs.getObject(2).getClass(), Integer.class);
            assertEquals(rs.getObject(2), 42);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_array() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT [41, 42, 43]::INTEGER[3]::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), DuckDBArray.class);
            Array arrayWrapper = (Array) rs.getObject(1);
            Object[] array = (Object[]) arrayWrapper.getArray();
            assertEquals(array.length, 3);
            assertEquals(array[0].getClass(), Integer.class);
            assertEquals(array[0], 41);
            assertEquals(array[1].getClass(), Integer.class);
            assertEquals(array[1], 42);
            assertEquals(array[2].getClass(), Integer.class);
            assertEquals(array[2], 43);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_list() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT [41, 42, 43]::INTEGER[]::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), DuckDBArray.class);
            Array arrayWrapper = (Array) rs.getObject(1);
            Object[] array = (Object[]) arrayWrapper.getArray();
            assertEquals(array.length, 3);
            assertEquals(array[0].getClass(), Integer.class);
            assertEquals(array[0], 41);
            assertEquals(array[1].getClass(), Integer.class);
            assertEquals(array[1], 42);
            assertEquals(array[2].getClass(), Integer.class);
            assertEquals(array[2], 43);
            assertFalse(rs.next());
        }
    }

    public static void test_variant_list_of_variants() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs =
                 stmt.executeQuery("SELECT [41::VARIANT, NULL::VARIANT, 'foo'::VARIANT]::VARIANT[]::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), DuckDBArray.class);
            Array arrayWrapper = (Array) rs.getObject(1);
            Object[] array = (Object[]) arrayWrapper.getArray();
            assertEquals(array.length, 3);
            assertEquals(array[0].getClass(), Integer.class);
            assertEquals(array[0], 41);
            assertNull(array[1]);
            assertEquals(array[2].getClass(), String.class);
            assertEquals(array[2], "foo");
            assertFalse(rs.next());
        }
    }

    // The nested values of many rows are read from the vectors that are created for the values of the variants,
    // they must not be read from the memory of these vectors that is released (and reused by the next rows).
    // Array#getArray returns the values that are read when the row is fetched, Array#getResultSet reads them later.
    public static void test_variant_nested_many_rows() throws Exception {
        int count = 5000;
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                 "SELECT [i, i + 1, i + 2]::BIGINT[]::VARIANT AS col1, "
                 + "[i, i * 2]::INTEGER[2]::VARIANT AS col2, "
                 + "{'a': i, 'b': i::DOUBLE / 2, 'c': [i::HUGEINT, NULL], 'd': {'e': i::SMALLINT}}::VARIANT AS col3, "
                 + "[{'f': i::DECIMAL(18,3), 'g': [i::UBIGINT]}]::VARIANT AS col4, "
                 + "MAP {i: DATE '1970-01-01' + i::INTEGER}::VARIANT AS col5 "
                 + "FROM range(" + count + ") t(i) ORDER BY i")) {
            // the values are read when all the rows of the chunk are fetched
            for (long i = 0; i < count; i++) {
                assertTrue(rs.next());
                Array listWrapper = (Array) rs.getObject(1);
                Object[] list = (Object[]) listWrapper.getArray();
                assertEquals(list.length, 3);
                assertEquals(list[0], i);
                assertEquals(list[1], i + 1);
                assertEquals(list[2], i + 2);
                try (ResultSet elements = listWrapper.getResultSet()) {
                    for (int j = 0; j < 3; j++) {
                        assertTrue(elements.next());
                        assertEquals(elements.getLong(2), i + j);
                    }
                    assertFalse(elements.next());
                }

                Array arrayWrapper = (Array) rs.getObject(2);
                Object[] array = (Object[]) arrayWrapper.getArray();
                assertEquals(array.length, 2);
                assertEquals(array[0], (int) i);
                assertEquals(array[1], (int) i * 2);
                try (ResultSet elements = arrayWrapper.getResultSet()) {
                    assertTrue(elements.next());
                    assertEquals(elements.getInt(2), (int) i);
                    assertTrue(elements.next());
                    assertEquals(elements.getInt(2), (int) i * 2);
                    assertFalse(elements.next());
                }

                Map<?, ?> struct = ((DuckDBStruct) rs.getObject(3)).getMap();
                assertEquals(struct.size(), 4);
                assertEquals(struct.get("a"), i);
                assertEquals(struct.get("b"), i / 2.0);
                Object[] nestedList = (Object[]) ((Array) struct.get("c")).getArray();
                assertEquals(nestedList.length, 2);
                assertEquals(nestedList[0], BigInteger.valueOf(i));
                assertNull(nestedList[1]);
                try (ResultSet elements = ((Array) struct.get("c")).getResultSet()) {
                    assertTrue(elements.next());
                    assertEquals(elements.getObject(2), BigInteger.valueOf(i));
                    assertTrue(elements.next());
                    assertNull(elements.getObject(2));
                    assertFalse(elements.next());
                }
                Map<?, ?> nestedStruct = ((DuckDBStruct) struct.get("d")).getMap();
                assertEquals(nestedStruct.get("e"), (short) i);

                Object[] structList = (Object[]) ((Array) rs.getObject(4)).getArray();
                assertEquals(structList.length, 1);
                Map<?, ?> listStruct = ((DuckDBStruct) structList[0]).getMap();
                assertEquals(listStruct.get("f"), new BigDecimal(BigInteger.valueOf(i * 1000), 3));
                Object[] innerList = (Object[]) ((Array) listStruct.get("g")).getArray();
                assertEquals(innerList.length, 1);
                assertEquals(innerList[0], BigInteger.valueOf(i));
                try (ResultSet elements = ((Array) listStruct.get("g")).getResultSet()) {
                    assertTrue(elements.next());
                    assertEquals(elements.getObject(2), BigInteger.valueOf(i));
                    assertFalse(elements.next());
                }

                Object[] entries = (Object[]) ((Array) rs.getObject(5)).getArray();
                assertEquals(entries.length, 1);
                Map<?, ?> entry = ((DuckDBStruct) entries[0]).getMap();
                assertEquals(entry.get("key"), i);
                assertEquals(entry.get("value"), java.time.LocalDate.ofEpochDay(i));
            }
            assertFalse(rs.next());
        }
    }

    public static void test_variant_map() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT MAP {'foo': 41, 'bar': 42}::VARIANT AS col1")) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(1).getClass(), DuckDBArray.class);
            Array arrayWrapper = (Array) rs.getObject(1);
            Object[] array = (Object[]) arrayWrapper.getArray();
            assertEquals(array.length, 2);
            {
                DuckDBStruct struct = (DuckDBStruct) array[0];
                Map<?, ?> map = struct.getMap();
                assertEquals(map.size(), 2);
                assertEquals(map.get("key"), "foo");
                assertEquals(map.get("value"), 41);
            }
            {
                DuckDBStruct struct = (DuckDBStruct) array[1];
                Map<?, ?> map = struct.getMap();
                assertEquals(map.size(), 2);
                assertEquals(map.get("key"), "bar");
                assertEquals(map.get("value"), 42);
            }
            assertFalse(rs.next());
        }
    }

    public static void test_variant_struct() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT {'foo': 41, 'bar': 42}::VARIANT AS col1")) {
            assertTrue(rs.next());
            DuckDBStruct struct = (DuckDBStruct) rs.getObject(1);
            Map<?, ?> map = struct.getMap();
            assertEquals(map.size(), 2);
            assertEquals(map.get("foo"), 41);
            assertEquals(map.get("bar"), 42);
            assertFalse(rs.next());
        }
    }

    // https://github.com/duckdb/duckdb/issues/23274
    public static void test_variant_struct_with_variant() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE tab1 (col1 INTEGER, col2 STRUCT(s1 INTEGER, s2 VARIANT))");
            stmt.execute("INSERT INTO tab1 VALUES(41, row(42, 43))");
            stmt.execute("INSERT INTO tab1 VALUES(44, row(45, 'foo'))");

            try (ResultSet rs = stmt.executeQuery("SELECT col2 FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                {
                    DuckDBStruct struct = (DuckDBStruct) rs.getObject(1);
                    Map<?, ?> map = struct.getMap();
                    assertEquals(map.size(), 2);
                    assertEquals(map.get("s1"), 42);
                    assertEquals(map.get("s2"), 43);
                }
                assertTrue(rs.next());
                {
                    DuckDBStruct struct = (DuckDBStruct) rs.getObject(1);
                    Map<?, ?> map = struct.getMap();
                    assertEquals(map.size(), 2);
                    assertEquals(map.get("s1"), 45);
                    assertEquals(map.get("s2"), "foo");
                }
                assertFalse(rs.next());
            }
        }
    }

    public static void test_variant_nested_struct_json() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE IF NOT EXISTS events (\n"
                         + "                        globalSequence BIGINT,\n"
                         + "                        data VARIANT\n"
                         + "                    )");

            String testData = "{\n"
                              + "\"id\": \"72869b95-ab13-4405-9371-546b6dcc443e\""
                              + "}";

            try (PreparedStatement preparedStatement =
                     conn.prepareStatement("INSERT INTO events (globalSequence, data) VALUES (?, json(?)::VARIANT)")) {
                preparedStatement.setLong(1, 100);
                preparedStatement.setString(2, testData);
                preparedStatement.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT globalSequence, data FROM events")) {
                assertTrue(rs.next());
                assertEquals(rs.getLong(1), 100L);
                assertEquals(rs.getString(2), "{id=72869b95-ab13-4405-9371-546b6dcc443e}");
                assertFalse(rs.next());
            }
        }
    }
}
