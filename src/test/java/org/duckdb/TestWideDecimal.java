package org.duckdb;

import static org.duckdb.DuckDBBindings.*;
import static org.duckdb.DuckDBBindings.CAPIType.*;
import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.duckdb.test.Thrower;

/**
 * DECIMAL values wider than 38 digits, the unscaled value of such a decimal is stored as a BIGNUM blob.
 */
public class TestWideDecimal {

    private static final int[] WIDTHS = new int[] {39, 76, 255, 300};

    private static String digits(int count) {
        StringBuilder sb = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            sb.append((char) ('1' + (i % 9)));
        }
        return sb.toString();
    }

    // a value that uses all the digits of DECIMAL(width, scale)
    private static BigDecimal fullWidthValue(int width, int scale) {
        return new BigDecimal(new BigInteger(digits(width)), scale);
    }

    // integers around the sizes of the fixed-size integer types, and wider
    private static final BigInteger[] BIGNUM_VALUES =
        new BigInteger[] {BigInteger.ZERO,
                          BigInteger.ONE,
                          BigInteger.valueOf(127),
                          BigInteger.valueOf(128),
                          BigInteger.valueOf(255),
                          BigInteger.valueOf(256),
                          BigInteger.valueOf(32767),
                          BigInteger.valueOf(32768),
                          BigInteger.valueOf(65535),
                          BigInteger.valueOf(65536),
                          BigInteger.valueOf(Long.MAX_VALUE),
                          BigInteger.ONE.shiftLeft(63),
                          BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE),
                          BigInteger.ONE.shiftLeft(64),
                          BigInteger.ONE.shiftLeft(127),
                          BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE),
                          BigInteger.ONE.shiftLeft(128),
                          BigInteger.TEN.pow(38),
                          BigInteger.TEN.pow(300),
                          new BigInteger(digits(1000))};

    public static void test_wide_decimal_bignum_codec() throws Exception {
        for (BigInteger value : BIGNUM_VALUES) {
            for (BigInteger signed : new BigInteger[] {value, value.negate()}) {
                byte[] storage = DuckDBBignum.encode(signed);
                assertEquals(DuckDBBignum.decode(storage), signed);
                // the two's-complement bytes do not have to be minimal
                byte[] minimal = signed.toByteArray();
                byte[] extended = new byte[minimal.length + 3];
                java.util.Arrays.fill(extended, 0, 3, (byte) (signed.signum() < 0 ? 0xff : 0x00));
                System.arraycopy(minimal, 0, extended, 3, minimal.length);
                assertEquals(duckdb_bignum_encode(extended), storage);
                assertEquals(new BigInteger(duckdb_bignum_decode(storage)), signed);
            }
        }

        // invalid storage bytes and values
        assertThrows(() -> { DuckDBBignum.decode(new byte[] {(byte) 0x80, 0x00, 0x00}); }, SQLException.class);
        assertThrows(() -> { DuckDBBignum.decode(new byte[0]); }, SQLException.class);
        assertThrows(() -> { DuckDBBignum.decode(null); }, SQLException.class);
        assertThrows(() -> { duckdb_bignum_encode(new byte[0]); }, SQLException.class);
        assertThrows(() -> { duckdb_bignum_encode(null); }, SQLException.class);
    }

    public static void test_wide_decimal_bignum_value() throws Exception {
        // duckdb_get_bignum on a BIGNUM parameter of a table function: the values are created by the engine
        java.lang.reflect.Field valueRefField = DuckDBValue.class.getDeclaredField("valueRef");
        valueRefField.setAccessible(true);
        java.util.List<BigInteger> values = new java.util.ArrayList<>();
        for (BigInteger value : BIGNUM_VALUES) {
            values.add(value);
            values.add(value.negate());
        }
        values.add(null);
        // there is no public way to create a BIGNUM logical type
        java.lang.reflect.Constructor<DuckDBLogicalType> typeConstructor =
            DuckDBLogicalType.class.getDeclaredConstructor(ByteBuffer.class);
        typeConstructor.setAccessible(true);
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             DuckDBLogicalType bignumType =
                 typeConstructor.newInstance(duckdb_create_logical_type(DUCKDB_TYPE_VARINT.typeId));
             DuckDBLogicalType decimalType = DuckDBLogicalType.decimal(50, 2)) {
            for (boolean bignum : new boolean[] {true, false}) {
                AtomicReference<Object[]> seen = new AtomicReference<>();
                String name = bignum ? "java_bignum_param" : "java_bignum_decimal_param";
                DuckDBFunctions.tableFunction()
                    .withName(name)
                    .withParameter(bignum ? bignumType : decimalType)
                    .withFunction(new DuckDBTableFunction<Object, AtomicBoolean, Object>() {
                        @Override
                        public Object bind(DuckDBTableFunctionBindInfo info) throws Exception {
                            info.addResultColumn("col1", int.class);
                            ByteBuffer valueRef = (ByteBuffer) valueRefField.get(info.getParameter(0));
                            seen.set(new Object[] {duckdb_get_bignum(valueRef)});
                            return null;
                        }

                        @Override
                        public AtomicBoolean init(DuckDBTableFunctionInitInfo info) throws Exception {
                            return new AtomicBoolean(false);
                        }

                        @Override
                        public long apply(DuckDBTableFunctionCallInfo info, DuckDBDataChunkWriter output)
                            throws Exception {
                            return 0;
                        }
                    })
                    .register(conn);
                for (BigInteger value : values) {
                    String literal = value == null ? "NULL" : "'" + value + "'";
                    String typeName = bignum ? "BIGNUM" : "DECIMAL(50,2)";
                    if (!bignum && value != null && value.abs().compareTo(BigInteger.TEN.pow(48)) >= 0) {
                        // does not fit DECIMAL(50,2)
                        continue;
                    }
                    try (ResultSet rs =
                             stmt.executeQuery("FROM " + name + "(CAST(" + literal + " AS " + typeName + "))")) {
                        assertFalse(rs.next());
                    }
                    // null is returned for a NULL value and for a value that is not a BIGNUM
                    assertEquals(seen.get()[0], bignum ? value : null);
                }
            }
        }
    }

    public static void test_wide_decimal_invalid_storage() throws Exception {
        // JDBC getters report an unscaled value that cannot be read as an SQLException
        java.lang.reflect.Field varlenData = DuckDBVector.class.getDeclaredField("varlen_data");
        varlenData.setAccessible(true);
        DuckDBVector vector = new DuckDBVector("DECIMALBIGNUM;50;2", 4, new boolean[] {false, false, false, true});
        varlenData.set(vector, new Object[] {new byte[0], null, BigInteger.valueOf(-12345).toByteArray(), null});
        for (int idx : new int[] {0, 1}) {
            final int row = idx;
            for (Thrower getter :
                 new Thrower[] {()
                                    -> vector.getBigDecimal(row),
                                () -> vector.getObject(row), () -> vector.getLong(row), () -> vector.getDouble(row)}) {
                try {
                    getter.run();
                    fail("invalid DECIMAL value was read");
                } catch (SQLException e) {
                    assertTrue(e.getMessage().contains("Invalid DECIMAL value"));
                    assertEquals(e.getErrorCode(), ErrorCode.VECTOR_DECIMAL_INVALID.getCode());
                    assertEquals(e.getSQLState(), SQLState.DATA_EXCEPTION.getCode());
                }
            }
        }
        assertEquals(vector.getBigDecimal(2), new BigDecimal("-123.45"));
        assertEquals(vector.getObject(2), new BigDecimal("-123.45"));
        assertNull(vector.getBigDecimal(3));

        // vectors of the user defined functions report invalid storage bytes as a FunctionException
        byte[] truncated = new byte[] {(byte) 0x80, 0x00, 0x00};
        ByteBuffer decimalType = duckdb_create_decimal_type(50, 2);
        ByteBuffer vec = duckdb_create_vector(decimalType);
        try {
            duckdb_vector_assign_string_element_len(vec, 0, truncated);
            duckdb_vector_assign_string_element_len(vec, 1, DuckDBBignum.encode(BigInteger.valueOf(-12345)));
            DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, 2);
            String msg = assertThrows(() -> { readable.getBigDecimal(0); }, DuckDBFunctions.FunctionException.class);
            assertTrue(msg.contains("Invalid DECIMAL value at row 0"));
            assertEquals(readable.getBigDecimal(1), new BigDecimal("-123.45"));
        } finally {
            duckdb_destroy_vector(vec);
            duckdb_destroy_logical_type(decimalType);
        }
    }

    public static void test_wide_decimal_bind_fetch() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            for (int width : WIDTHS) {
                for (int scale : new int[] {0, 7}) {
                    BigDecimal positive = fullWidthValue(width, scale);
                    BigDecimal negative = positive.negate();
                    BigDecimal small = new BigDecimal("-42").setScale(scale);
                    BigDecimal zero = BigDecimal.ZERO.setScale(scale);
                    String typeName = "DECIMAL(" + width + "," + scale + ")";

                    stmt.execute("CREATE OR REPLACE TABLE wide (id INTEGER, d " + typeName + ")");
                    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO wide VALUES (?, ?)")) {
                        ps.setInt(1, 1);
                        ps.setBigDecimal(2, positive);
                        ps.execute();
                        ps.setInt(1, 2);
                        ps.setObject(2, negative);
                        ps.execute();
                        ps.setInt(1, 3);
                        ps.setObject(2, small, Types.DECIMAL);
                        ps.execute();
                        ps.setInt(1, 4);
                        ps.setBigDecimal(2, zero);
                        ps.execute();
                        ps.setInt(1, 5);
                        ps.setBigDecimal(2, null);
                        ps.execute();
                    }

                    try (ResultSet rs = stmt.executeQuery("SELECT d FROM wide ORDER BY id")) {
                        ResultSetMetaData meta = rs.getMetaData();
                        assertEquals(meta.getColumnType(1), Types.DECIMAL);
                        assertEquals(meta.getColumnTypeName(1), typeName);
                        assertEquals(meta.getColumnClassName(1), BigDecimal.class.getName());
                        assertEquals(meta.getPrecision(1), width);
                        assertEquals(meta.getScale(1), scale);

                        for (BigDecimal expected : new BigDecimal[] {positive, negative, small, zero}) {
                            assertTrue(rs.next());
                            assertEquals(rs.getBigDecimal(1), expected);
                            assertEquals(rs.getObject(1), expected);
                            assertEquals(rs.getObject(1, BigDecimal.class), expected);
                            assertEquals(rs.getString(1), expected.toString());
                            assertFalse(rs.wasNull());
                        }
                        assertEquals(rs.getLong(1), 0L);
                        assertEquals(rs.getDouble(1), 0.0, 1e-9);

                        assertTrue(rs.next());
                        assertNull(rs.getBigDecimal(1));
                        assertTrue(rs.wasNull());
                        assertNull(rs.getObject(1));
                        assertNull(rs.getString(1));
                        assertFalse(rs.next());
                    }

                    // the engine sees the same exact values
                    try (ResultSet rs = stmt.executeQuery("SELECT d::VARCHAR FROM wide ORDER BY id")) {
                        assertTrue(rs.next());
                        assertEquals(rs.getString(1), positive.toPlainString());
                        assertTrue(rs.next());
                        assertEquals(rs.getString(1), negative.toPlainString());
                        assertTrue(rs.next());
                        assertEquals(rs.getString(1), small.toPlainString());
                    }

                    // predicates on the bound parameter
                    try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM wide WHERE d = ?")) {
                        ps.setBigDecimal(1, negative);
                        try (ResultSet rs = ps.executeQuery()) {
                            assertTrue(rs.next());
                            assertEquals(rs.getInt(1), 2);
                            assertFalse(rs.next());
                        }
                    }
                }
            }
        }
    }

    public static void test_wide_decimal_fetch_many_rows() throws Exception {
        // multiple vectors of wide decimals and blobs of different sizes, with NULLs and empty blobs
        int rowCount = 5000;
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                 "SELECT i, "
                 + "CASE WHEN i % 7 = 0 THEN NULL ELSE CAST(CASE WHEN i % 2 = 0 THEN '-' ELSE '' END || "
                 + "repeat('7', 1 + (i % 250)::INTEGER) || '.25' AS DECIMAL(300,2)) END AS d, "
                 + "CASE WHEN i % 11 = 0 THEN NULL ELSE CAST(repeat('ab', (i % 150)::INTEGER) AS BLOB) END AS b "
                 + "FROM range(" + rowCount + ") t(i) ORDER BY i")) {
            for (int i = 0; i < rowCount; i++) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), i);
                if (i % 7 == 0) {
                    assertNull(rs.getBigDecimal(2));
                    assertTrue(rs.wasNull());
                } else {
                    StringBuilder sb = new StringBuilder(i % 2 == 0 ? "-" : "");
                    for (int j = 0; j < 1 + (i % 250); j++) {
                        sb.append('7');
                    }
                    assertEquals(rs.getBigDecimal(2), new BigDecimal(sb.append(".25").toString()));
                }
                Blob blob = rs.getBlob(3);
                if (i % 11 == 0) {
                    assertNull(blob);
                    assertTrue(rs.wasNull());
                } else {
                    byte[] expected = new byte[2 * (i % 150)];
                    for (int j = 0; j < expected.length; j++) {
                        expected[j] = (byte) (j % 2 == 0 ? 'a' : 'b');
                    }
                    assertEquals(blob.getBytes(1, (int) blob.length()), expected);
                }
            }
            assertFalse(rs.next());
        }
    }

    public static void test_wide_decimal_bind_untyped_parameter() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL);
             PreparedStatement ps = conn.prepareStatement("SELECT ?, typeof(?)")) {
            BigDecimal value = new BigDecimal("-" + digits(47) + ".125");
            ps.setBigDecimal(1, value);
            ps.setBigDecimal(2, value);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertEquals(rs.getString(2), "DECIMAL(50,3)");
                assertFalse(rs.next());
            }
        }
    }

    // a failed execution closes the statement, so every rejected parameter is bound to a new one
    private static String assertBindRejected(Connection conn, String sql, Object param) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (param instanceof BigDecimal) {
                ps.setBigDecimal(1, (BigDecimal) param);
            } else if (param instanceof Array) {
                ps.setArray(1, (Array) param);
            } else {
                ps.setObject(1, param);
            }
            return assertThrows(ps::execute, SQLException.class);
        }
    }

    private static void assertBindAccepted(Connection conn, BigDecimal value, String typeName) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT ?, typeof(?)")) {
            ps.setBigDecimal(1, value);
            ps.setBigDecimal(2, value);
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertEquals(rs.getString(2), typeName);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_bind_max_decimal_width_38() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("SET max_decimal_width = 38");
            BigDecimal wide = new BigDecimal("-" + digits(47) + ".125");
            BigDecimal narrow = new BigDecimal("-" + digits(35) + ".125");

            // a parameter is refused like a literal of the same width, it is never bound as NULL
            String msg = assertBindRejected(conn, "SELECT ?", wide);
            assertTrue(msg.contains("Decimal parameter of 50 digits exceeds the maximum DECIMAL width of 38"));
            assertTrue(msg.contains("max_decimal_width"));
            try (Statement literal = conn.createStatement()) {
                String literalMsg =
                    assertThrows(() -> { literal.execute("SELECT " + wide.toPlainString()); }, SQLException.class);
                assertTrue(literalMsg.contains("Decimal literal of 50 digits exceeds the maximum DECIMAL width of 38"));
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT ?")) {
                ps.setObject(1, wide, Types.DECIMAL);
                assertThrows(ps::executeQuery, SQLException.class);
            }
            assertBindAccepted(conn, narrow, "DECIMAL(38,3)");

            // the scale that exceeds the precision counts as the width
            assertBindRejected(conn, "SELECT ?", new BigDecimal(BigInteger.ONE, 39));
            assertBindAccepted(conn, new BigDecimal(BigInteger.ONE, 38), "DECIMAL(38,38)");

            // nested parameters
            assertBindRejected(conn, "SELECT ?", conn.createArrayOf("DECIMAL(38,3)", new Object[] {narrow, wide}));

            stmt.execute("CREATE TABLE narrow (d DECIMAL(38,3))");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO narrow VALUES (?)")) {
                ps.setBigDecimal(1, new BigDecimal("1.5"));
                ps.execute();
            }
            assertBindRejected(conn, "INSERT INTO narrow VALUES (?)", wide);
            try (ResultSet rs = stmt.executeQuery("SELECT d FROM narrow")) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), new BigDecimal("1.500"));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_bind_max_decimal_width() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            BigDecimal value = new BigDecimal("-" + digits(47) + ".125");
            // a setting below 38 is the same as 38
            for (int maxWidth : new int[] {49, 38, 10}) {
                stmt.execute("SET max_decimal_width = " + maxWidth);
                String msg = assertBindRejected(conn, "SELECT ?", value);
                assertTrue(msg.contains("Decimal parameter of 50 digits exceeds the maximum DECIMAL width of " +
                                        Math.max(maxWidth, 38)));
            }
            for (String maxWidth : new String[] {"50", "1000000", "3000000000"}) {
                stmt.execute("SET max_decimal_width = " + maxWidth);
                assertBindAccepted(conn, value, "DECIMAL(50,3)");
            }

            // the setting is read when the parameter is bound, not when the statement is prepared
            try (PreparedStatement ps = conn.prepareStatement("SELECT ?")) {
                ps.setBigDecimal(1, value);
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal(1), value);
                }
                stmt.execute("SET max_decimal_width = 38");
                assertThrows(ps::executeQuery, SQLException.class);
            }

            // a value that is appended is cast to the type of an existing column, it is not a bound parameter
            stmt.execute("SET max_decimal_width = 50");
            stmt.execute("CREATE TABLE wide (d DECIMAL(50,3))");
            stmt.execute("SET max_decimal_width = 38");
            try (DuckDBSingleValueAppender appender =
                     conn.unwrap(DuckDBConnection.class)
                         .createSingleValueAppender(DuckDBConnection.DEFAULT_SCHEMA, "wide")) {
                appender.beginRow();
                appender.appendBigDecimal(value);
                appender.endRow();
                appender.flush();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT d FROM wide")) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_arithmetic_default_session() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            String max = "999999999999999999999999999999999999.99";
            try (ResultSet rs = stmt.executeQuery("SELECT CAST('" + max + "' AS DECIMAL(38,2)) + CAST('" + max +
                                                  "' AS DECIMAL(38,2)) AS s")) {
                ResultSetMetaData meta = rs.getMetaData();
                assertEquals(meta.getColumnType(1), Types.DECIMAL);
                assertEquals(meta.getColumnTypeName(1), "DECIMAL(39,2)");
                assertEquals(meta.getPrecision(1), 39);
                assertEquals(meta.getScale(1), 2);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), new BigDecimal("1999999999999999999999999999999999999.98"));
                assertEquals(rs.getObject(1), new BigDecimal("1999999999999999999999999999999999999.98"));
                assertFalse(rs.next());
            }

            // a literal of more than 38 digits is a decimal
            String literal = digits(45) + ".5";
            try (ResultSet rs = stmt.executeQuery("SELECT " + literal)) {
                assertEquals(rs.getMetaData().getColumnTypeName(1), "DECIMAL(46,1)");
                assertEquals(rs.getMetaData().getColumnType(1), Types.DECIMAL);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), new BigDecimal(literal));
            }
        }
    }

    public static void test_wide_decimal_numeric_getters() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CAST('-1234.5' AS DECIMAL(50,1)), CAST(NULL AS DECIMAL(50,1))")) {
            assertTrue(rs.next());
            assertEquals(rs.getDouble(1), -1234.5, 1e-9);
            assertEquals(rs.getFloat(1), -1234.5f);
            assertEquals(rs.getLong(1), -1234L);
            assertEquals(rs.getInt(1), -1234);
            assertEquals(rs.getShort(1), (short) -1234);
            assertEquals(rs.getString(1), "-1234.5");
            assertEquals(rs.getLong(2), 0L);
            assertTrue(rs.wasNull());
            assertNull(rs.getBigDecimal(2));
        }
    }

    public static void test_wide_decimal_nested() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            BigDecimal value = fullWidthValue(60, 2);
            String cast = "CAST('" + value.toPlainString() + "' AS DECIMAL(60,2))";
            try (ResultSet rs =
                     stmt.executeQuery("SELECT [" + cast + ", NULL, -" + cast + "], {'a': " + cast + ", 'b': 1}")) {
                assertTrue(rs.next());
                Object[] list = (Object[]) rs.getArray(1).getArray();
                assertEquals(list.length, 3);
                assertEquals(list[0], value);
                assertNull(list[1]);
                assertEquals(list[2], value.negate());
                Object[] attrs = ((Struct) rs.getObject(2)).getAttributes();
                assertEquals(attrs[0], value);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_parameter_metadata() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE wide (d DECIMAL(300,25))");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO wide VALUES (?)")) {
                ParameterMetaData meta = ps.getParameterMetaData();
                assertEquals(meta.getParameterType(1), Types.DECIMAL);
                assertEquals(meta.getPrecision(1), 300);
                assertEquals(meta.getScale(1), 25);
                assertEquals(meta.getParameterClassName(1), BigDecimal.class.getName());
            }
        }
    }

    public static void test_wide_decimal_column_type_metadata_compat() throws Exception {
        // the public members keep the types that they had before the wide decimals were supported
        assertEquals(DuckDBColumnTypeMetaData.class.getField("type_size").getType(), short.class);
        assertEquals(DuckDBColumnTypeMetaData.class.getField("width").getType(), short.class);
        assertEquals(DuckDBColumnTypeMetaData.class.getField("scale").getType(), short.class);
        assertNotNull(DuckDBColumnTypeMetaData.class.getConstructor(short.class, short.class, short.class));

        short typeSize = 128;
        short width = 38;
        short scale = 10;
        DuckDBColumnTypeMetaData narrow = new DuckDBColumnTypeMetaData(typeSize, width, scale);
        short narrowTypeSize = narrow.type_size;
        short narrowWidth = narrow.width;
        short narrowScale = narrow.scale;
        assertEquals(narrowTypeSize, typeSize);
        assertEquals(narrowWidth, width);
        assertEquals(narrowScale, scale);
        assertEquals(narrow.getWidth(), 38);
        assertEquals(narrow.getScale(), 10);

        DuckDBColumnTypeMetaData parsed = DuckDBColumnTypeMetaData.parseColumnTypeMetadata("DECIMAL64;18;3");
        assertEquals(parsed.type_size, (short) 64);
        assertEquals(parsed.width, (short) 18);
        assertEquals(parsed.scale, (short) 3);
        assertEquals(parsed.getWidth(), 18);
        assertEquals(parsed.getScale(), 3);

        // the short fields cannot hold all the widths and scales of a wide decimal
        DuckDBColumnTypeMetaData wide = DuckDBColumnTypeMetaData.parseColumnTypeMetadata("DECIMALBIGNUM;300;25");
        assertEquals(wide.type_size, DuckDBColumnTypeMetaData.VARIABLE_TYPE_SIZE);
        assertEquals(wide.width, (short) 300);
        assertEquals(wide.scale, (short) 25);
        assertEquals(wide.getWidth(), 300);
        assertEquals(wide.getScale(), 25);
        DuckDBColumnTypeMetaData widest =
            DuckDBColumnTypeMetaData.parseColumnTypeMetadata("DECIMALBIGNUM;1000000;40000");
        assertEquals(widest.width, Short.MAX_VALUE);
        assertEquals(widest.scale, Short.MAX_VALUE);
        assertEquals(widest.getWidth(), 1000000);
        assertEquals(widest.getScale(), 40000);
        DuckDBColumnTypeMetaData created =
            new DuckDBColumnTypeMetaData(DuckDBColumnTypeMetaData.VARIABLE_TYPE_SIZE, 32768, 32767);
        assertEquals(created.width, Short.MAX_VALUE);
        assertEquals(created.scale, Short.MAX_VALUE);
        assertEquals(created.getWidth(), 32768);
        assertEquals(created.getScale(), 32767);
    }

    public static void test_wide_decimal_metadata_above_short_max() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            BigDecimal value = new BigDecimal("-1.5").setScale(40000);
            try (ResultSet rs = stmt.executeQuery("SELECT CAST('-1.5' AS DECIMAL(100000,40000))")) {
                ResultSetMetaData meta = rs.getMetaData();
                assertEquals(meta.getColumnType(1), Types.DECIMAL);
                assertEquals(meta.getColumnTypeName(1), "DECIMAL(100000,40000)");
                assertEquals(meta.getPrecision(1), 100000);
                assertEquals(meta.getScale(1), 40000);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertEquals(rs.getObject(1), value);
                assertFalse(rs.next());
            }
            stmt.execute("CREATE TABLE widest (d DECIMAL(100000,40000))");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO widest VALUES (?)")) {
                ParameterMetaData meta = ps.getParameterMetaData();
                assertEquals(meta.getParameterType(1), Types.DECIMAL);
                assertEquals(meta.getPrecision(1), 100000);
                assertEquals(meta.getScale(1), 40000);
                ps.setBigDecimal(1, value);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT d FROM widest")) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_metadata_above_int_max() throws Exception {
        // the width and the scale are 32-bit unsigned in the engine
        DuckDBColumnTypeMetaData parsed =
            DuckDBColumnTypeMetaData.parseColumnTypeMetadata("DECIMALBIGNUM;3000000000;2147483648");
        assertEquals(parsed.getWidth(), Integer.MAX_VALUE);
        assertEquals(parsed.getScale(), Integer.MAX_VALUE);
        DuckDBColumnTypeMetaData max =
            DuckDBColumnTypeMetaData.parseColumnTypeMetadata("DECIMALBIGNUM;4294967295;2147483647");
        assertEquals(max.getWidth(), Integer.MAX_VALUE);
        assertEquals(max.getScale(), Integer.MAX_VALUE);

        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("SET max_decimal_width = 3000000000");
            BigDecimal value = new BigDecimal("-" + digits(50) + ".25");
            try (ResultSet rs =
                     stmt.executeQuery("SELECT CAST('" + value.toPlainString() + "' AS DECIMAL(3000000000,2)), "
                                       + "[CAST(42 AS DECIMAL(3000000000,0))]")) {
                ResultSetMetaData meta = rs.getMetaData();
                assertEquals(meta.getColumnType(1), Types.DECIMAL);
                assertEquals(meta.getColumnTypeName(1), "DECIMAL(3000000000,2)");
                assertEquals(meta.getPrecision(1), Integer.MAX_VALUE);
                assertEquals(meta.getScale(1), 2);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertEquals(rs.getObject(1), value);
                assertEquals(rs.getString(1), value.toString());
                Object[] list = (Object[]) rs.getArray(2).getArray();
                assertEquals(list.length, 1);
                assertEquals(list[0], new BigDecimal("42"));
                assertFalse(rs.next());
            }
            stmt.execute("CREATE TABLE widest (d DECIMAL(3000000000,2))");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO widest VALUES (?)")) {
                ParameterMetaData meta = ps.getParameterMetaData();
                assertEquals(meta.getParameterType(1), Types.DECIMAL);
                assertEquals(meta.getPrecision(1), Integer.MAX_VALUE);
                assertEquals(meta.getScale(1), 2);
                ps.setBigDecimal(1, value);
                ps.execute();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT d FROM widest")) {
                assertEquals(rs.getMetaData().getPrecision(1), Integer.MAX_VALUE);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_appender() throws Exception {
        for (boolean inlined : new boolean[] {true, false}) {
            try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
                 Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE wide (id INTEGER, a DECIMAL(39,2), b DECIMAL(76,0), c DECIMAL(255,7), "
                             + "d DECIMAL(300,10))");
                BigDecimal a = fullWidthValue(39, 2);
                BigDecimal b = fullWidthValue(76, 0);
                BigDecimal c = fullWidthValue(255, 7);
                BigDecimal d = fullWidthValue(300, 10);
                // short values are stored inline in the vector
                BigDecimal smallA = new BigDecimal("-1.25");
                BigDecimal smallB = new BigDecimal("255");
                BigDecimal smallC = BigDecimal.ZERO.setScale(7);
                BigDecimal smallD = new BigDecimal("-0.0000000001");

                try (DuckDBAppender appender = conn.createAppender("wide")) {
                    appender.setWriteInlinedStrings(inlined);
                    appender.beginRow().append(1).append(a).append(b).append(c).append(d).endRow();
                    appender.beginRow()
                        .append(2)
                        .append(a.negate())
                        .append(b.negate())
                        .append(c.negate())
                        .append(d.negate())
                        .endRow();
                    appender.beginRow().append(3).append(smallA).append(smallB).append(smallC).append(smallD).endRow();
                    appender.beginRow()
                        .append(4)
                        .append((BigDecimal) null)
                        .appendNull()
                        .append((BigDecimal) null)
                        .appendNull()
                        .endRow();
                    // wrong scale and too many digits are rejected
                    appender.beginRow().append(5);
                    assertThrows(() -> { appender.append(new BigDecimal("1.5")); }, SQLException.class);
                    assertThrows(() -> { appender.append(fullWidthValue(40, 2)); }, SQLException.class);
                    appender.append(smallA).append(smallB).append(smallC).append(smallD).endRow();
                    assertEquals(appender.flush(), 5L);
                }

                try (ResultSet rs = stmt.executeQuery("SELECT a, b, c, d FROM wide ORDER BY id")) {
                    BigDecimal[][] expected = new BigDecimal[][] {{a, b, c, d},
                                                                  {a.negate(), b.negate(), c.negate(), d.negate()},
                                                                  {smallA, smallB, smallC, smallD},
                                                                  {null, null, null, null},
                                                                  {smallA, smallB, smallC, smallD}};
                    for (BigDecimal[] row : expected) {
                        assertTrue(rs.next());
                        for (int i = 0; i < row.length; i++) {
                            assertEquals(rs.getBigDecimal(i + 1), row[i]);
                        }
                    }
                    assertFalse(rs.next());
                }
                // the engine sees the same exact values
                try (ResultSet rs = stmt.executeQuery("SELECT d::VARCHAR FROM wide WHERE id <= 3 ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), d.toPlainString());
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), d.negate().toPlainString());
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), smallD.toPlainString());
                }
            }
        }
    }

    public static void test_wide_decimal_appender_nested() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE wide (id INTEGER, s STRUCT(d DECIMAL(50,3), i INTEGER))");
            BigDecimal value = fullWidthValue(50, 3).negate();
            try (DuckDBAppender appender = conn.createAppender("wide")) {
                appender.beginRow().append(1).beginStruct().append(value).append(42).endStruct().endRow();
                appender.flush();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT s.d, s.i FROM wide")) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertEquals(rs.getInt(2), 42);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_single_value_appender() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE wide (id INTEGER, a DECIMAL(39,2), b DECIMAL(300,10))");
            BigDecimal a = fullWidthValue(39, 2).negate();
            BigDecimal b = fullWidthValue(300, 10);
            try (DuckDBSingleValueAppender appender =
                     conn.createSingleValueAppender(DuckDBConnection.DEFAULT_SCHEMA, "wide")) {
                appender.beginRow();
                appender.append(1);
                appender.appendBigDecimal(a);
                appender.appendBigDecimal(b);
                appender.endRow();
                appender.flush();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT a, b FROM wide")) {
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), a);
                assertEquals(rs.getBigDecimal(2), b);
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_scalar_function() throws Exception {
        for (int width : WIDTHS) {
            int scale = 3;
            BigDecimal value = fullWidthValue(width - 1, scale);
            BigDecimal increment = new BigDecimal("0.001");
            String typeName = "DECIMAL(" + width + "," + scale + ")";
            try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
                 Statement stmt = conn.createStatement()) {
                DuckDBFunctions.scalarFunction()
                    .withName("java_wide_negate")
                    .withParameter(DuckDBLogicalType.decimal(width, scale))
                    .withReturnType(DuckDBLogicalType.decimal(width, scale))
                    .withVectorizedFunction((input, output) -> {
                        DuckDBReadableVector in = input.vector(0);
                        input.stream().forEach(row -> {
                            BigDecimal dec = in.getBigDecimal(row);
                            if (dec == null) {
                                output.setNull(row);
                            } else {
                                output.setBigDecimal(row, dec.negate().add(increment));
                            }
                        });
                    })
                    .register(conn);
                try (ResultSet rs =
                         stmt.executeQuery("SELECT java_wide_negate(v), typeof(java_wide_negate(v)) FROM (VALUES "
                                           + "(CAST('" + value.toPlainString() + "' AS " + typeName + ")), "
                                           + "(NULL), "
                                           + "(CAST('-" + value.toPlainString() + "' AS " + typeName + ")), "
                                           + "(CAST('0.001' AS " + typeName + "))) t(v)")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal(1), value.negate().add(increment));
                    assertEquals(rs.getString(2), typeName);
                    assertTrue(rs.next());
                    assertNull(rs.getBigDecimal(1));
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal(1), value.add(increment));
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal(1), BigDecimal.ZERO.setScale(scale));
                    assertFalse(rs.next());
                }

                // values that do not fit the return type are rejected
                DuckDBFunctions.scalarFunction()
                    .withName("java_wide_overflow")
                    .withParameter(int.class)
                    .withReturnType(DuckDBLogicalType.decimal(width, scale))
                    .withVectorizedFunction((input, output) -> {
                        input.stream().forEach(row -> output.setBigDecimal(row, fullWidthValue(width + 1, scale)));
                    })
                    .register(conn);
                assertThrows(() -> { stmt.executeQuery("SELECT java_wide_overflow(1)").close(); }, SQLException.class);
            }
        }
    }

    // DuckDBValue#getBigDecimal on a bind parameter of a table function
    private static void assertTableFunctionDecimalParameter(int width, int scale, BigDecimal value) throws Exception {
        String typeName = "DECIMAL(" + width + "," + scale + ")";
        AtomicReference<BigDecimal> seen = new AtomicReference<>();
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
             DuckDBLogicalType decimalType = DuckDBLogicalType.decimal(width, scale)) {
            DuckDBFunctions.tableFunction()
                .withName("java_wide_param")
                .withParameter(decimalType)
                .withFunction(new DuckDBTableFunction<BigDecimal, AtomicBoolean, Object>() {
                    @Override
                    public BigDecimal bind(DuckDBTableFunctionBindInfo info) throws Exception {
                        info.addResultColumn("col1", decimalType);
                        BigDecimal param = info.getParameter(0).getBigDecimal();
                        seen.set(param);
                        return param;
                    }

                    @Override
                    public AtomicBoolean init(DuckDBTableFunctionInitInfo info) throws Exception {
                        return new AtomicBoolean(false);
                    }

                    @Override
                    public long apply(DuckDBTableFunctionCallInfo info, DuckDBDataChunkWriter output) throws Exception {
                        AtomicBoolean done = info.getInitData();
                        if (done.getAndSet(true)) {
                            return 0;
                        }
                        BigDecimal bindData = info.getBindData();
                        output.vector(0).setBigDecimal(0, bindData);
                        output.vector(0).setNull(1);
                        return 2;
                    }
                })
                .register(conn);
            try (ResultSet rs = stmt.executeQuery("FROM java_wide_param(CAST('" + value.toPlainString() + "' AS " +
                                                  typeName + "))")) {
                assertEquals(seen.get(), value);
                assertEquals(rs.getMetaData().getColumnTypeName(1), typeName);
                assertTrue(rs.next());
                assertEquals(rs.getBigDecimal(1), value);
                assertTrue(rs.next());
                assertNull(rs.getBigDecimal(1));
                assertFalse(rs.next());
            }
        }
    }

    public static void test_wide_decimal_table_function_parameter() throws Exception {
        // 60 digits: beyond 128 bits
        assertTableFunctionDecimalParameter(60, 2, fullWidthValue(60, 2).negate());
        // 300 digits: the width is beyond 255
        assertTableFunctionDecimalParameter(300, 2, fullWidthValue(300, 2));
        // the value fits in 128 bits
        assertTableFunctionDecimalParameter(60, 2, new BigDecimal("-12345.67"));
    }

    public static void test_wide_decimal_table_function_parameter_scale() throws Exception {
        assertTableFunctionDecimalParameter(60, 0, fullWidthValue(60, 0));
        assertTableFunctionDecimalParameter(60, 60, fullWidthValue(60, 60).negate());
        assertTableFunctionDecimalParameter(300, 299, fullWidthValue(300, 299));
        assertTableFunctionDecimalParameter(300, 256, new BigDecimal("-1.5").setScale(256));
        assertTableFunctionDecimalParameter(100000, 40000, new BigDecimal("0.25").setScale(40000));
    }

    public static void test_wide_decimal_table_function_parameter_widths() throws Exception {
        // fixed-size storage
        assertTableFunctionDecimalParameter(4, 1, new BigDecimal("-123.4"));
        assertTableFunctionDecimalParameter(9, 2, new BigDecimal("1234567.89"));
        assertTableFunctionDecimalParameter(18, 3, fullWidthValue(18, 3).negate());
        assertTableFunctionDecimalParameter(38, 10, fullWidthValue(38, 10));
        assertTableFunctionDecimalParameter(38, 0, fullWidthValue(38, 0).negate());
        // BIGNUM storage: the narrowest width, values on both sides of 128 bits
        assertTableFunctionDecimalParameter(39, 0, fullWidthValue(39, 0));
        assertTableFunctionDecimalParameter(39, 0, new BigDecimal(BigInteger.ONE.shiftLeft(127).negate()));
        assertTableFunctionDecimalParameter(39, 0, new BigDecimal(BigInteger.ONE.shiftLeft(127)));
        assertTableFunctionDecimalParameter(39, 39, new BigDecimal("0.5").setScale(39));
        // BIGNUM storage: the widths on both sides of 255 digits
        assertTableFunctionDecimalParameter(255, 5, fullWidthValue(255, 5).negate());
        assertTableFunctionDecimalParameter(255, 5, BigDecimal.ONE.setScale(5));
        assertTableFunctionDecimalParameter(256, 5, fullWidthValue(256, 5));
        assertTableFunctionDecimalParameter(256, 5, BigDecimal.ZERO.setScale(5));
    }

    public static void test_wide_decimal_table_function_parameter_null() throws Exception {
        java.lang.reflect.Field valueRefField = DuckDBValue.class.getDeclaredField("valueRef");
        valueRefField.setAccessible(true);
        for (int width : new int[] {18, 38, 39, 60, 300}) {
            AtomicReference<Object[]> seen = new AtomicReference<>();
            try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement();
                 DuckDBLogicalType decimalType = DuckDBLogicalType.decimal(width, 2)) {
                DuckDBFunctions.tableFunction()
                    .withName("java_wide_null_param")
                    .withParameter(decimalType)
                    .withFunction(new DuckDBTableFunction<Object, AtomicBoolean, Object>() {
                        @Override
                        public Object bind(DuckDBTableFunctionBindInfo info) throws Exception {
                            info.addResultColumn("col1", int.class);
                            DuckDBValue param = info.getParameter(0);
                            // same as in C API v1, the binding returns zero for a NULL value
                            BigDecimal raw = duckdb_get_decimal((ByteBuffer) valueRefField.get(param));
                            seen.set(new Object[] {param.isNull(), param.getBigDecimal(), raw});
                            return null;
                        }

                        @Override
                        public AtomicBoolean init(DuckDBTableFunctionInitInfo info) throws Exception {
                            return new AtomicBoolean(false);
                        }

                        @Override
                        public long apply(DuckDBTableFunctionCallInfo info, DuckDBDataChunkWriter output)
                            throws Exception {
                            return 0;
                        }
                    })
                    .register(conn);
                try (ResultSet rs =
                         stmt.executeQuery("FROM java_wide_null_param(CAST(NULL AS DECIMAL(" + width + ",2)))")) {
                    assertFalse(rs.next());
                }
                assertEquals(seen.get()[0], true);
                assertNull(seen.get()[1]);
                assertEquals(seen.get()[2], BigDecimal.ZERO);
            }
        }
    }

    public static void test_wide_decimal_logical_type() throws Exception {
        int[][] params = new int[][] {{39, 0}, {76, 76}, {255, 10}, {256, 1}, {300, 299}, {1000000, 5}};
        for (int[] param : params) {
            try (DuckDBLogicalType decimalType = DuckDBLogicalType.decimal(param[0], param[1])) {
                ByteBuffer decimalRef = decimalType.logicalTypeRef();
                assertEquals(duckdb_get_type_id(decimalRef), DUCKDB_TYPE_DECIMAL.typeId);
                assertEquals(duckdb_decimal_width(decimalRef), param[0]);
                assertEquals(duckdb_decimal_scale(decimalRef), param[1]);
                assertEquals(duckdb_decimal_internal_type(decimalRef), DUCKDB_TYPE_VARINT.typeId);
            }
        }
        assertThrows(() -> { DuckDBLogicalType.decimal(0, 0); }, SQLException.class);
        assertThrows(() -> { DuckDBLogicalType.decimal(300, 301); }, SQLException.class);
    }

    public static void test_wide_decimal_type_info() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            for (int maxWidth : new int[] {1000000, 38, 100000}) {
                if (maxWidth != 1000000) {
                    stmt.execute("SET max_decimal_width = " + maxWidth);
                }
                assertTypeInfoDecimalPrecision(conn, maxWidth);
            }
        }
    }

    public static void test_wide_decimal_type_info_below_min_width() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            // the engine does not apply a limit below 38 digits, the setting itself is not validated
            for (int maxWidth : new int[] {37, 10, 1, 0}) {
                stmt.execute("SET max_decimal_width = " + maxWidth);
                assertTypeInfoDecimalPrecision(conn, 38);
                try (ResultSet rs = stmt.executeQuery("SELECT CAST('1.5' AS DECIMAL(38,37))")) {
                    assertEquals(rs.getMetaData().getPrecision(1), 38);
                    assertEquals(rs.getMetaData().getScale(1), 37);
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal(1), new BigDecimal("1.5").setScale(37));
                }
                try (Statement rejected = conn.createStatement()) {
                    assertThrows(
                        () -> { rejected.execute("SELECT CAST('1.5' AS DECIMAL(39,37))"); }, SQLException.class);
                }
            }
        }
    }

    public static void test_wide_decimal_type_info_above_int_max() throws Exception {
        try (Connection conn = DriverManager.getConnection(JDBC_URL); Statement stmt = conn.createStatement()) {
            stmt.execute("SET max_decimal_width = 3000000000");
            assertTypeInfoDecimalPrecision(conn, Integer.MAX_VALUE);
        }
    }

    private static void assertTypeInfoDecimalPrecision(Connection conn, int expected) throws Exception {
        int count = 0;
        try (ResultSet rs = conn.getMetaData().getTypeInfo()) {
            while (rs.next()) {
                if ("DECIMAL".equals(rs.getString("TYPE_NAME"))) {
                    assertEquals(rs.getInt("PRECISION"), expected);
                    assertEquals(rs.getInt("MAXIMUM_SCALE"), Math.min(expected, Short.MAX_VALUE));
                    count++;
                } else {
                    assertEquals(rs.getInt("PRECISION"), 0);
                    assertEquals(rs.getInt("MAXIMUM_SCALE"), 0);
                }
            }
        }
        assertEquals(count, 2);
    }
}
