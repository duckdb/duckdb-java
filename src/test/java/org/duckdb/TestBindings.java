package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.duckdb.DuckDBBindings.*;
import static org.duckdb.DuckDBBindings.CAPIType.*;
import static org.duckdb.TestDuckDBJDBC.JDBC_URL;
import static org.duckdb.test.Assertions.*;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.*;

public class TestBindings {

    static final int STRING_T_SIZE_BYTES = 16;

    public static void test_bindings_vector_size() throws Exception {
        long size = duckdb_vector_size();
        assertTrue(size > 0);
    }

    public static void test_bindings_vector_row_index_stream() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer inputVec = duckdb_create_vector(lt);
        ByteBuffer outputVec = duckdb_create_vector(lt);

        DuckDBWritableVector input = new DuckDBWritableVector(inputVec, 3);
        input.setInt(0, 1);
        input.setInt(1, 41);
        input.setInt(2, -5);

        DuckDBReadableVector readable = new DuckDBReadableVector(inputVec, null, 3);
        DuckDBWritableVector output = new DuckDBWritableVector(outputVec, 3);
        readable.stream().forEachOrdered(row -> { output.setInt(row, readable.getInt(row) + 1); });

        DuckDBReadableVector result = new DuckDBReadableVector(outputVec, null, 3);
        assertEquals(result.getInt(0), 2);
        assertEquals(result.getInt(1), 42);
        assertEquals(result.getInt(2), -4);

        duckdb_destroy_vector(outputVec);
        duckdb_destroy_vector(inputVec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_logical_type() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        assertNotNull(lt);
        assertEquals(DUCKDB_TYPE_INTEGER.typeId, duckdb_get_type_id(lt));

        ByteBuffer listType = duckdb_create_list_type(lt);
        assertTrue(duckdb_get_type_id(listType) != DUCKDB_TYPE_INVALID.typeId);
        duckdb_destroy_logical_type(listType);

        ByteBuffer arrayType = duckdb_create_array_type(lt, 42);
        assertTrue(duckdb_get_type_id(arrayType) != DUCKDB_TYPE_INVALID.typeId);
        duckdb_destroy_logical_type(arrayType);

        duckdb_destroy_logical_type(lt);

        assertEquals(duckdb_get_type_id(duckdb_create_logical_type(-1)), DUCKDB_TYPE_INVALID.typeId);
        assertEquals(duckdb_get_type_id(duckdb_create_logical_type(DUCKDB_TYPE_INVALID.typeId)),
                     DUCKDB_TYPE_INVALID.typeId);

        assertThrows(() -> { duckdb_destroy_logical_type(null); }, SQLException.class);
    }

    public static void test_bindings_parse_logical_type() throws Exception {
        try (DuckDBLogicalType integerType = DuckDBLogicalType.of(DuckDBColumnType.INTEGER)) {
            assertNotNull(integerType);
            assertEquals(DUCKDB_TYPE_INTEGER.typeId, duckdb_get_type_id(integerType.logicalTypeRef()));
        }

        try (DuckDBLogicalType decimalType = DuckDBLogicalType.decimal(18, 3)) {
            assertNotNull(decimalType);
            ByteBuffer decimalRef = decimalType.logicalTypeRef();
            assertEquals(DUCKDB_TYPE_DECIMAL.typeId, duckdb_get_type_id(decimalRef));
            assertEquals(18, duckdb_decimal_width(decimalRef));
            assertEquals(3, duckdb_decimal_scale(decimalRef));
            assertEquals(DUCKDB_TYPE_BIGINT.typeId, duckdb_decimal_internal_type(decimalRef));
        }

        assertThrows(() -> { DuckDBLogicalType.of(null); }, SQLException.class);
        assertThrows(() -> { DuckDBLogicalType.decimal(0, 0); }, SQLException.class);
        assertThrows(() -> { DuckDBLogicalType.decimal(10, 11); }, SQLException.class);
    }

    public static void test_bindings_vector_create() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);
        assertNotNull(vec);

        ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 4);
        assertNotNull(data);
        assertEquals(data.capacity(), (int) duckdb_vector_size() * 4);

        ByteBuffer vecLt = duckdb_vector_get_column_type(vec);
        assertNotNull(vecLt);
        assertEquals(duckdb_get_type_id(vecLt), DUCKDB_TYPE_INTEGER.typeId);
        duckdb_destroy_logical_type(vecLt);

        assertThrows(() -> { duckdb_create_vector(null); }, SQLException.class);
        assertThrows(() -> { duckdb_vector_get_data(null, 0); }, SQLException.class);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_vector_data_writeable() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);
        assertNotNull(vec);

        {
            ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 4);
            assertNotNull(data);
            assertEquals(data.capacity(), (int) duckdb_vector_size() * 4);
            data.putLong(42L);
        }
        {
            ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 4);
            assertNotNull(data);
            assertEquals(data.capacity(), (int) duckdb_vector_size() * 4);
            assertEquals(data.getLong(), 42L);
        }
        {
            ByteBuffer data = duckdb_vector_get_data_zeroed(vec, duckdb_vector_size() * 4);
            assertNotNull(data);
            assertEquals(data.capacity(), (int) duckdb_vector_size() * 4);
            assertEquals(data.getLong(), 0L);
        }
        {
            ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 4);
            assertNotNull(data);
            assertEquals(data.capacity(), (int) duckdb_vector_size() * 4);
            assertEquals(data.getLong(), 0L);
        }

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    private static void checkVectorInsertString(ByteBuffer vec) throws Exception {
        String str = "foo";
        int idx = 7;

        byte[] bytes = str.getBytes(UTF_8);
        duckdb_vector_assign_string_element_len(vec, idx, bytes);
        ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 16);
        assertEquals(data.remaining(), (int) duckdb_vector_size() * 16);

        int lengthPos = STRING_T_SIZE_BYTES * idx;
        int length = data.getInt(lengthPos);
        assertEquals(length, str.length());

        int dataPos = lengthPos + 4;
        byte[] buf = new byte[length];
        data.position(dataPos);
        data.get(buf);
        assertEquals(new String(buf, UTF_8), str);
    }

    public static void test_bindings_vector_strings() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        checkVectorInsertString(vec);

        String str = "bar";
        int idx = 9;
        duckdb_vector_assign_string_element_len(vec, idx, str.getBytes(UTF_8));
        ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 16);

        int lengthPos = STRING_T_SIZE_BYTES * idx;
        int length = data.getInt(lengthPos);
        assertEquals(length, str.length());

        int dataPos = lengthPos + 4;
        byte[] buf = new byte[length];
        data.position(dataPos);
        data.get(buf);
        assertEquals(new String(buf, UTF_8), str);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_vector_get_string() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        long rowCount = duckdb_vector_size();
        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
        writable.setNull(0);
        writable.setString(1, "duckdb");

        DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
        assertNull(readable.getString(0));
        assertEquals(readable.getString(1), "duckdb");
        assertThrows(() -> { readable.getString(rowCount); }, IndexOutOfBoundsException.class);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_vector_native_endian_roundtrip() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        int rowCount = (int) duckdb_vector_size();
        int expected = 0x01020304;
        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
        writable.setInt(0, expected);

        ByteBuffer rawData = duckdb_vector_get_data(vec, (long) rowCount * Integer.BYTES);
        assertEquals(rawData.order(ByteOrder.nativeOrder()).getInt(0), expected);

        DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
        assertEquals(readable.getInt(0), expected);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_writable_vector_stack_trace_origin() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        int rowCount = (int) duckdb_vector_size();
        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);

        try {
            writable.setInt(0, 42);
            fail("Expected setInt to reject VARCHAR vector");
        } catch (DuckDBFunctions.FunctionException exception) {
            assertTrue(exception.getMessage().contains("Expected vector type INTEGER, found VARCHAR"));
            assertEquals(exception.getStackTrace()[0].getMethodName(), "setInt");
        }

        try {
            writable.setString(rowCount, "boom");
            fail("Expected setString to reject out-of-bounds row");
        } catch (IndexOutOfBoundsException exception) {
            assertTrue(exception.getMessage().contains("Row index out of bounds"));
            assertEquals(exception.getStackTrace()[0].getMethodName(), "setString");
        }

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_writable_vector_string_batch() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);
        try {
            long rowCount = duckdb_vector_size();
            assertTrue(rowCount >= 70);
            DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
            String longValue = new String(new char[8192]).replace('\0', 'x');

            writable.setStrings(62, new String[] {"before", null, "Acentuação Ω", "", null});
            writable.setStrings(10, new String[] {null, null});
            writable.setStrings(20, new String[] {"short"});
            writable.setStrings(21, new String[] {longValue});
            writable.setStrings(22, new String[] {"reused"});

            DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
            assertEquals(readable.getString(62), "before");
            assertNull(readable.getString(63));
            assertEquals(readable.getString(64), "Acentuação Ω");
            assertEquals(readable.getString(65), "");
            assertNull(readable.getString(66));
            assertNull(readable.getString(10));
            assertNull(readable.getString(11));
            assertEquals(readable.getString(20), "short");
            assertEquals(readable.getString(21), longValue);
            assertEquals(readable.getString(22), "reused");
        } finally {
            duckdb_destroy_vector(vec);
            duckdb_destroy_logical_type(lt);
        }
    }

    public static void test_bindings_writable_vector_string_batch_validation() throws Exception {
        ByteBuffer varcharType = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer varcharVec = duckdb_create_vector(varcharType);
        try {
            long rowCount = duckdb_vector_size();
            DuckDBWritableVector writable = new DuckDBWritableVector(varcharVec, rowCount);
            assertThrows(() -> writable.setStrings(0, null), DuckDBFunctions.FunctionException.class);
            assertThrows(() -> writable.setStrings(-1, new String[] {"value"}), IndexOutOfBoundsException.class);
            assertThrows(() -> writable.setStrings(rowCount, new String[] {"value"}), IndexOutOfBoundsException.class);
            assertThrows(
                () -> writable.setStrings(rowCount - 1, new String[] {"one", "two"}), IndexOutOfBoundsException.class);
            assertThrows(() -> writable.setStrings(0, new String[(int) rowCount + 1]), IndexOutOfBoundsException.class);
            assertThrows(()
                             -> writable.setStringUtf8Batch(0, new byte[][] {{(byte) 0xC3}}),
                         DuckDBFunctions.FunctionException.class);
            writable.setStrings(rowCount, new String[0]);
            writable.close();
            assertThrows(() -> writable.setStrings(0, new String[] {"closed"}), IllegalStateException.class);
        } finally {
            duckdb_destroy_vector(varcharVec);
            duckdb_destroy_logical_type(varcharType);
        }

        ByteBuffer integerType = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer integerVec = duckdb_create_vector(integerType);
        try {
            DuckDBWritableVector writable = new DuckDBWritableVector(integerVec, duckdb_vector_size());
            assertThrows(
                () -> writable.setStrings(0, new String[] {"wrong type"}), DuckDBFunctions.FunctionException.class);
        } finally {
            duckdb_destroy_vector(integerVec);
            duckdb_destroy_logical_type(integerType);
        }
    }

    public static void test_bindings_vector_ubigint_native_endian_roundtrip() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        int rowCount = (int) duckdb_vector_size();
        assertTrue(rowCount >= 4);
        BigInteger[] values =
            new BigInteger[] {BigInteger.ZERO, new BigInteger("42"), new BigInteger("9223372036854775808"),
                              new BigInteger("18446744073709551615")};

        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
        for (int i = 0; i < values.length; i++) {
            writable.setUint64(i, values[i]);
        }

        ByteBuffer rawData = duckdb_vector_get_data(vec, (long) rowCount * Long.BYTES);
        ByteBuffer nativeData = rawData.order(ByteOrder.nativeOrder());
        for (int i = 0; i < values.length; i++) {
            assertEquals(nativeData.getLong(i * Long.BYTES), values[i].longValue());
        }

        DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
        for (int i = 0; i < values.length; i++) {
            assertEquals(readable.getUint64(i), values[i]);
        }

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_vector_uhugeint_native_endian_roundtrip() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_UHUGEINT.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        int rowCount = (int) duckdb_vector_size();
        assertTrue(rowCount >= 4);
        BigInteger[] values =
            new BigInteger[] {BigInteger.ZERO, new BigInteger("42"), new BigInteger("9223372036854775808"),
                              new BigInteger("340282366920938463463374607431768211455")};

        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
        for (int i = 0; i < values.length; i++) {
            writable.setUHugeInt(i, values[i]);
        }

        ByteBuffer rawData = duckdb_vector_get_data(vec, (long) rowCount * Long.BYTES * 2);
        ByteBuffer nativeData = rawData.order(ByteOrder.nativeOrder());
        for (int i = 0; i < values.length; i++) {
            int offset = i * Long.BYTES * 2;
            assertEquals(nativeData.getLong(offset), values[i].longValue());
            assertEquals(nativeData.getLong(offset + Long.BYTES), values[i].shiftRight(Long.SIZE).longValue());
        }

        DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
        for (int i = 0; i < values.length; i++) {
            assertEquals(readable.getUHugeInt(i), values[i]);
        }

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_vector_validity() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        ByteBuffer emptyValidity = duckdb_vector_get_validity(vec, duckdb_vector_size());
        assertNull(emptyValidity);

        duckdb_vector_ensure_validity_writable(vec);
        ByteBuffer validity = duckdb_vector_get_validity(vec, duckdb_vector_size());
        assertNotNull(validity);
        assertEquals(validity.capacity(), (int) duckdb_vector_size() / 8);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_list_vector() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer listType = duckdb_create_list_type(lt);
        assertTrue(duckdb_get_type_id(listType) != DUCKDB_TYPE_INVALID.typeId);
        ByteBuffer vec = duckdb_create_vector(listType);

        ByteBuffer childVec = duckdb_list_vector_get_child(vec);
        assertNotNull(childVec);
        ByteBuffer data = duckdb_vector_get_data(childVec, duckdb_vector_size() * 16);
        assertNotNull(data);
        assertEquals(data.capacity(), (int) duckdb_vector_size() * 16);
        checkVectorInsertString(childVec);

        assertEquals(duckdb_list_vector_get_size(vec), 0L);
        assertEquals(duckdb_list_vector_reserve(vec, 42), 0);
        assertEquals(duckdb_list_vector_set_size(vec, 42), 0);
        assertEquals(duckdb_list_vector_get_size(vec), 42L);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(listType);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_array_vector() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer arrayType = duckdb_create_array_type(lt, 42);
        assertTrue(duckdb_get_type_id(arrayType) != DUCKDB_TYPE_INVALID.typeId);
        assertEquals(duckdb_array_type_array_size(arrayType), 42L);
        ByteBuffer vec = duckdb_create_vector(arrayType);

        ByteBuffer childVec = duckdb_array_vector_get_child(vec);
        assertNotNull(childVec);
        ByteBuffer data = duckdb_vector_get_data(childVec, duckdb_vector_size() * 16);
        assertNotNull(data);
        assertEquals(data.capacity(), (int) duckdb_vector_size() * 16);
        checkVectorInsertString(childVec);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(arrayType);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_struct_vector() throws Exception {
        ByteBuffer intType = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer varcharType = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer structType = duckdb_create_struct_type(new ByteBuffer[] {intType, varcharType},
                                                          new byte[][] {"foo".getBytes(UTF_8), "bar".getBytes(UTF_8)});
        assertTrue(duckdb_get_type_id(structType) != DUCKDB_TYPE_INVALID.typeId);
        assertEquals(duckdb_struct_type_child_count(structType), 2L);

        assertEquals(duckdb_struct_type_child_name(structType, 0), "foo".getBytes(UTF_8));
        assertEquals(duckdb_struct_type_child_name(structType, 1), "bar".getBytes(UTF_8));
        assertThrows(() -> { duckdb_struct_type_child_name(structType, -1); }, SQLException.class);
        assertThrows(() -> { duckdb_struct_type_child_name(structType, 2); }, SQLException.class);

        ByteBuffer vec = duckdb_create_vector(structType);

        ByteBuffer childVec = duckdb_struct_vector_get_child(vec, 1);
        assertNotNull(childVec);
        ByteBuffer data = duckdb_vector_get_data(childVec, duckdb_vector_size() * 16);
        assertNotNull(data);
        assertEquals(data.capacity(), (int) duckdb_vector_size() * 16);
        checkVectorInsertString(childVec);

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(structType);
        duckdb_destroy_logical_type(varcharType);
        duckdb_destroy_logical_type(intType);
    }

    public static void test_bindings_validity() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);
        duckdb_vector_ensure_validity_writable(vec);
        ByteBuffer validity = duckdb_vector_get_validity(vec, duckdb_vector_size());

        long row = 7;
        assertTrue(duckdb_validity_row_is_valid(validity, row));
        duckdb_validity_set_row_validity(validity, row, false);
        assertFalse(duckdb_validity_row_is_valid(validity, row));
        duckdb_validity_set_row_validity(validity, row, true);
        assertTrue(duckdb_validity_row_is_valid(validity, row));

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_writable_vector_validity_word_boundaries() throws Exception {
        ByteBuffer lt = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer vec = duckdb_create_vector(lt);

        long rowCount = 70;
        DuckDBWritableVector writable = new DuckDBWritableVector(vec, rowCount);
        long[] boundaryRows = new long[] {63, 64, 65, rowCount - 1};
        long[] sentinelRows = new long[] {62, 66, 67, 68};

        for (long row : boundaryRows) {
            writable.setInt(row, (int) row);
        }
        for (long row : sentinelRows) {
            writable.setInt(row, (int) (row + 10_000));
        }

        for (long row : boundaryRows) {
            writable.setNull(row);
        }

        DuckDBReadableVector readable = new DuckDBReadableVector(vec, null, rowCount);
        for (long row : boundaryRows) {
            assertTrue(readable.isNull(row));
        }
        for (long row : sentinelRows) {
            assertFalse(readable.isNull(row));
            assertEquals(readable.getInt(row), (int) (row + 10_000));
        }

        for (long row : boundaryRows) {
            writable.setInt(row, (int) (row + 1000));
        }

        DuckDBReadableVector revalidated = new DuckDBReadableVector(vec, null, rowCount);
        for (long row : boundaryRows) {
            assertFalse(revalidated.isNull(row));
            assertEquals(revalidated.getInt(row), (int) (row + 1000));
        }
        for (long row : sentinelRows) {
            assertFalse(revalidated.isNull(row));
            assertEquals(revalidated.getInt(row), (int) (row + 10_000));
        }

        duckdb_destroy_vector(vec);
        duckdb_destroy_logical_type(lt);
    }

    public static void test_bindings_data_chunk() throws Exception {
        ByteBuffer intType = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER.typeId);
        ByteBuffer varcharType = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR.typeId);

        ByteBuffer chunk = duckdb_create_data_chunk(new ByteBuffer[] {intType, varcharType});
        assertNotNull(chunk);

        assertEquals(duckdb_data_chunk_get_column_count(chunk), 2L);

        assertEquals(duckdb_data_chunk_get_size(chunk), 0L);
        duckdb_data_chunk_set_size(chunk, 42L);
        assertEquals(duckdb_data_chunk_get_size(chunk), 42L);

        ByteBuffer vec = duckdb_data_chunk_get_vector(chunk, 1);
        assertNotNull(vec);
        ByteBuffer data = duckdb_vector_get_data(vec, duckdb_vector_size() * 16);
        assertNotNull(data);
        assertEquals(data.capacity(), (int) duckdb_vector_size() * 16);
        checkVectorInsertString(vec);

        duckdb_vector_ensure_validity_writable(vec);
        assertNotNull(duckdb_vector_get_validity(vec, duckdb_vector_size()));
        duckdb_data_chunk_reset(chunk);
        assertNull(duckdb_vector_get_validity(vec, duckdb_vector_size()));

        duckdb_destroy_data_chunk(chunk);
        duckdb_destroy_logical_type(varcharType);
        duckdb_destroy_logical_type(intType);
    }

    public static void test_v2_appender() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, col2 VARCHAR)");

            DuckDBV2Appender appender = DuckDBV2Appender.create(conn, "memory", null, "tab1");
            assertNotNull(appender);

            assertEquals(appender.columnCount(), 2L);
            ByteBuffer col1Type = appender.columnType(0);
            assertEquals(duckdb_get_type_id(col1Type), DUCKDB_TYPE_INTEGER.typeId);
            ByteBuffer col2Type = appender.columnType(1);
            assertEquals(duckdb_get_type_id(col2Type), DUCKDB_TYPE_VARCHAR.typeId);

            ByteBuffer chunk = duckdb_create_data_chunk(new ByteBuffer[] {col1Type, col2Type});

            ByteBuffer col1Vec = duckdb_data_chunk_get_vector(chunk, 0);
            duckdb_vector_ensure_validity_writable(col1Vec);
            ByteBuffer col1Data = duckdb_vector_get_data(col1Vec, duckdb_vector_size() * 4);
            col1Data.putInt(42);
            col1Data.putInt(43);
            assertEquals(appender.appendDefaultToChunk(chunk, 0, 2), 0);

            ByteBuffer col2Vec = duckdb_data_chunk_get_vector(chunk, 1);
            duckdb_vector_ensure_validity_writable(col2Vec);
            duckdb_vector_assign_string_element_len(col2Vec, 0, "foo".getBytes(UTF_8));
            duckdb_vector_assign_string_element_len(col2Vec, 1, "bar".getBytes(UTF_8));
            assertEquals(appender.appendDefaultToChunk(chunk, 1, 2), 0);

            duckdb_data_chunk_set_size(chunk, 3);
            assertEquals(appender.appendChunk(chunk, 0), 0);
            assertEquals(appender.flush(), 0);
            assertEquals(appender.error().length, 0);

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM tab1 ORDER BY col1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertEquals(rs.getString(2), "foo");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 43);
                assertEquals(rs.getString(2), "bar");
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 0);
                assertEquals(rs.getString(2), null);
                assertFalse(rs.next());
            }

            assertEquals(appender.close(), 0);
            appender.destroy();
            duckdb_destroy_data_chunk(chunk);
            duckdb_destroy_logical_type(col1Type);
            duckdb_destroy_logical_type(col2Type);
        }
    }

    public static void test_bindings_decimal_type() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute(
                "CREATE TABLE tab1(dec2 DECIMAL(3,1), dec4 DECIMAL(7,3), dec8 DECIMAL(15,5), dec16 DECIMAL(30,10))");

            DuckDBV2Appender appender = DuckDBV2Appender.create(conn, "memory", null, "tab1");
            assertNotNull(appender);

            ByteBuffer dec2Type = appender.columnType(0);
            assertEquals(duckdb_decimal_width(dec2Type), 3);
            assertEquals(duckdb_decimal_scale(dec2Type), 1);
            assertEquals(duckdb_decimal_internal_type(dec2Type), DUCKDB_TYPE_SMALLINT.typeId);

            ByteBuffer dec4Type = appender.columnType(1);
            assertEquals(duckdb_decimal_width(dec4Type), 7);
            assertEquals(duckdb_decimal_scale(dec4Type), 3);
            assertEquals(duckdb_decimal_internal_type(dec4Type), DUCKDB_TYPE_INTEGER.typeId);

            ByteBuffer dec8Type = appender.columnType(2);
            assertEquals(duckdb_decimal_width(dec8Type), 15);
            assertEquals(duckdb_decimal_scale(dec8Type), 5);
            assertEquals(duckdb_decimal_internal_type(dec8Type), DUCKDB_TYPE_BIGINT.typeId);

            ByteBuffer dec16Type = appender.columnType(3);
            assertEquals(duckdb_decimal_width(dec16Type), 30);
            assertEquals(duckdb_decimal_scale(dec16Type), 10);
            assertEquals(duckdb_decimal_internal_type(dec16Type), DUCKDB_TYPE_HUGEINT.typeId);

            duckdb_destroy_logical_type(dec16Type);
            duckdb_destroy_logical_type(dec8Type);
            duckdb_destroy_logical_type(dec4Type);
            duckdb_destroy_logical_type(dec2Type);
            assertEquals(appender.close(), 0);
            appender.destroy();
        }
    }

    public static void test_v2_appender_generated_column() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE tab1(col1 INT, gen1 INT GENERATED ALWAYS AS (col1 * 2), col2 VARCHAR)");

            // only the columns that can be appended to
            DuckDBV2Appender appender = DuckDBV2Appender.create(conn, null, null, "tab1");
            assertEquals(appender.columnCount(), 2L);
            ByteBuffer col1Type = appender.columnType(0);
            assertEquals(duckdb_get_type_id(col1Type), DUCKDB_TYPE_INTEGER.typeId);
            ByteBuffer col2Type = appender.columnType(1);
            assertEquals(duckdb_get_type_id(col2Type), DUCKDB_TYPE_VARCHAR.typeId);
            assertNull(appender.columnType(2));

            duckdb_destroy_logical_type(col1Type);
            duckdb_destroy_logical_type(col2Type);
            assertEquals(appender.close(), 0);
            appender.destroy();

            assertThrows(() -> { DuckDBV2Appender.create(conn, null, null, "tab2"); }, SQLException.class);
        }
    }

    public static void test_bindings_table_description() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA \"My Schema\"");
            stmt.execute("CREATE TABLE \"My Schema\".\"Tab1\"(col1 INT DEFAULT 42, "
                         + "gen1 INT GENERATED ALWAYS AS (col1 * 2), \"Col 2\" VARCHAR)");

            ByteBuffer qname =
                duckdb_v2_qname_create(new byte[][] {"my schema".getBytes(UTF_8), "tab1".getBytes(UTF_8)});
            assertEquals(duckdb_v2_qname_get_part_count(qname), 2L);
            assertEquals(duckdb_v2_qname_get_part(qname, 1), "tab1".getBytes(UTF_8));
            assertEquals(duckdb_v2_qname_render(qname), "\"my schema\".tab1".getBytes(UTF_8));

            ByteBuffer description = duckdb_v2_connection_describe_table(conn.connRef, qname);
            // the resolved name has the casing that the table was created with
            ByteBuffer resolved = duckdb_v2_table_description_get_qname(description);
            assertEquals(duckdb_v2_qname_get_part_count(resolved), 3L);
            assertEquals(duckdb_v2_qname_get_part(resolved, 0), "memory".getBytes(UTF_8));
            assertEquals(duckdb_v2_qname_get_part(resolved, 1), "My Schema".getBytes(UTF_8));
            assertEquals(duckdb_v2_qname_get_part(resolved, 2), "Tab1".getBytes(UTF_8));
            assertEquals(duckdb_v2_qname_render(resolved), "memory.\"My Schema\".Tab1".getBytes(UTF_8));

            assertEquals(duckdb_v2_table_description_get_column_count(description), 3L);
            ByteBuffer col1 = duckdb_v2_table_description_get_column(description, 0);
            assertEquals(duckdb_v2_column_description_get_name(col1), "col1".getBytes(UTF_8));
            assertEquals(duckdb_get_type_id(duckdb_v2_column_description_get_type(col1)), DUCKDB_TYPE_INTEGER.typeId);
            assertTrue(duckdb_v2_column_description_has_default(col1));
            assertFalse(duckdb_v2_column_description_has_generated(col1));
            ByteBuffer gen1 = duckdb_v2_table_description_get_column(description, 1);
            assertEquals(duckdb_v2_column_description_get_name(gen1), "gen1".getBytes(UTF_8));
            assertFalse(duckdb_v2_column_description_has_default(gen1));
            assertTrue(duckdb_v2_column_description_has_generated(gen1));
            ByteBuffer col2 = duckdb_v2_table_description_get_column(description, 2);
            assertEquals(duckdb_v2_column_description_get_name(col2), "Col 2".getBytes(UTF_8));
            assertEquals(duckdb_get_type_id(duckdb_v2_column_description_get_type(col2)), DUCKDB_TYPE_VARCHAR.typeId);
            assertFalse(duckdb_v2_column_description_has_default(col2));
            assertFalse(duckdb_v2_column_description_has_generated(col2));
            assertThrows(() -> { duckdb_v2_table_description_get_column(description, 3); }, SQLException.class);

            duckdb_v2_column_description_destroy(col2);
            duckdb_v2_column_description_destroy(gen1);
            duckdb_v2_column_description_destroy(col1);
            duckdb_v2_qname_destroy(resolved);
            duckdb_v2_table_description_destroy(description);
            duckdb_v2_qname_destroy(qname);

            ByteBuffer missing = duckdb_v2_qname_create(new byte[][] {"tab2".getBytes(UTF_8)});
            assertThrows(() -> { duckdb_v2_connection_describe_table(conn.connRef, missing); }, SQLException.class);
            duckdb_v2_qname_destroy(missing);
            assertThrows(() -> { duckdb_v2_qname_create(new byte[0][]); }, SQLException.class);
        }
    }

    public static void test_bindings_decimal_type_validation() throws Exception {
        assertThrows(() -> { duckdb_create_decimal_type(0, 0); }, SQLException.class);
        assertThrows(() -> { duckdb_create_decimal_type(-1, 0); }, SQLException.class);
        assertThrows(() -> { duckdb_create_decimal_type(10, -1); }, SQLException.class);
        assertThrows(() -> { duckdb_create_decimal_type(10, 11); }, SQLException.class);
    }

    public static void test_bindings_enum_type() throws Exception {
        try (DuckDBConnection conn = DriverManager.getConnection(JDBC_URL).unwrap(DuckDBConnection.class);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');");
            stmt.execute("CREATE TABLE tab1(col1 mood)");

            DuckDBV2Appender appender = DuckDBV2Appender.create(conn, "memory", null, "tab1");
            assertNotNull(appender);

            ByteBuffer enumType = appender.columnType(0);
            assertEquals(duckdb_enum_internal_type(enumType), DUCKDB_TYPE_UTINYINT.typeId);
            assertEquals(duckdb_enum_dictionary_size(enumType), 3L);
            assertEquals(duckdb_enum_dictionary_value(enumType, 0), "sad".getBytes(UTF_8));
            assertEquals(duckdb_enum_dictionary_value(enumType, 1), "ok".getBytes(UTF_8));
            assertEquals(duckdb_enum_dictionary_value(enumType, 2), "happy".getBytes(UTF_8));

            assertThrows(() -> { duckdb_enum_dictionary_value(enumType, 3); }, SQLException.class);
            assertThrows(() -> { duckdb_enum_dictionary_value(enumType, -1); }, SQLException.class);
        }
    }
}
