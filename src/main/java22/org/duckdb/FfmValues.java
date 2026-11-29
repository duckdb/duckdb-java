package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BOOLEAN;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;
import static java.lang.foreign.ValueLayout.JAVA_FLOAT;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.SQLException;

/**
 * The bindings that read the values. A value that cannot be read as the requested type is read as a value that is
 * specific to the type (the same as the C API v1 does), not as an error.
 */
final class FfmValues {
    private FfmValues() {
    }

    private static MemorySegment v(ByteBuffer value) throws SQLException {
        return Ffm.ptrNonNull(value, "value");
    }

    static boolean duckdb_is_null_value(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            Capi.duckdb_v2_value_is_null(v(value), out, Ffm.NULL);
            return out.get(JAVA_BOOLEAN, 0);
        }
    }

    static int duckdb_get_value_type(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_get_logical_type(v(value), out, err), err);
            MemorySegment type = out.get(ADDRESS, 0);
            try {
                return FfmTypes.typeId(type);
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, type);
                Capi.duckdb_v2_logical_type_destroy(holder);
            }
        }
    }

    static void duckdb_destroy_value(ByteBuffer value) throws SQLException {
        FfmV2.duckdb_v2_value_destroy(value);
    }

    static boolean duckdb_get_bool(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            return Capi.duckdb_v2_value_get_bool(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE && out.get(JAVA_BOOLEAN, 0);
        }
    }

    static byte duckdb_get_int8(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BYTE);
            return Capi.duckdb_v2_value_get_tinyint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_BYTE, 0)
                                                                                               : Byte.MIN_VALUE;
        }
    }

    static short duckdb_get_uint8(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BYTE);
            return Capi.duckdb_v2_value_get_utinyint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE
                ? (short) Byte.toUnsignedInt(out.get(JAVA_BYTE, 0))
                : 0;
        }
    }

    static short duckdb_get_int16(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_SHORT);
            return Capi.duckdb_v2_value_get_smallint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_SHORT, 0)
                                                                                                : Short.MIN_VALUE;
        }
    }

    static int duckdb_get_uint16(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_SHORT);
            return Capi.duckdb_v2_value_get_usmallint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE
                ? Short.toUnsignedInt(out.get(JAVA_SHORT, 0))
                : 0;
        }
    }

    static int duckdb_get_int32(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            return Capi.duckdb_v2_value_get_int(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_INT, 0)
                                                                                           : Integer.MIN_VALUE;
        }
    }

    static long duckdb_get_uint32(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            return Capi.duckdb_v2_value_get_uint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE
                ? Integer.toUnsignedLong(out.get(JAVA_INT, 0))
                : 0;
        }
    }

    static long duckdb_get_int64(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            return Capi.duckdb_v2_value_get_bigint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_LONG, 0)
                                                                                              : Long.MIN_VALUE;
        }
    }

    static long duckdb_get_uint64(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            return Capi.duckdb_v2_value_get_ubigint(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_LONG, 0)
                                                                                               : 0;
        }
    }

    static BigInteger duckdb_get_hugeint(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(16, 8);
            if (Capi.duckdb_v2_value_get_hugeint(v(value), out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return DuckDBHugeInt.toBigInteger(0, Long.MIN_VALUE);
            }
            return DuckDBHugeInt.toBigInteger(out.get(JAVA_LONG, 0), out.get(JAVA_LONG, 8));
        }
    }

    static BigInteger duckdb_get_uhugeint(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(16, 8);
            if (Capi.duckdb_v2_value_get_uhugeint(v(value), out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return DuckDBHugeInt.toBigInteger(0, 0);
            }
            return DuckDBHugeInt.toBigInteger(out.get(JAVA_LONG, 0), out.get(JAVA_LONG, 8));
        }
    }

    static BigInteger duckdb_get_bignum(ByteBuffer value) throws SQLException {
        return null;
    }

    static BigDecimal duckdb_get_decimal(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(16, 8);
            MemorySegment width = Ffm.outInt(a);
            MemorySegment scale = Ffm.outInt(a);
            if (Capi.duckdb_v2_value_get_decimal(v(value), out, width, scale, Ffm.NULL) != Ffm.ERROR_NONE) {
                return DuckDBHugeInt.toBigDecimal(0, 0, 0);
            }
            return DuckDBHugeInt.toBigDecimal(out.get(JAVA_LONG, 0), out.get(JAVA_LONG, 8), scale.get(JAVA_INT, 0));
        }
    }

    static float duckdb_get_float(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_FLOAT);
            return Capi.duckdb_v2_value_get_float(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_FLOAT, 0)
                                                                                             : Float.NaN;
        }
    }

    static double duckdb_get_double(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_DOUBLE);
            return Capi.duckdb_v2_value_get_double(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_DOUBLE, 0)
                                                                                              : Double.NaN;
        }
    }

    static int duckdb_get_date(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            return Capi.duckdb_v2_value_get_date(v(value), out, Ffm.NULL) == Ffm.ERROR_NONE ? out.get(JAVA_INT, 0) : 0;
        }
    }

    // not implemented in the bindings of the C API v2
    static long duckdb_get_time(ByteBuffer value) throws SQLException {
        return 0;
    }

    static long duckdb_get_time_ns(ByteBuffer value) throws SQLException {
        return 0;
    }

    static long duckdb_get_time_tz(ByteBuffer value) throws SQLException {
        return 0;
    }

    static long duckdb_get_timestamp_tz(ByteBuffer value) throws SQLException {
        return 0;
    }

    private static long timestamp(ByteBuffer value, int kind) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment val = v(value);
            int state;
            switch (kind) {
            case 0:
                state = Capi.duckdb_v2_value_get_timestamp(val, out, Ffm.NULL);
                break;
            case 1:
                state = Capi.duckdb_v2_value_get_timestamp_sec(val, out, Ffm.NULL);
                break;
            case 2:
                state = Capi.duckdb_v2_value_get_timestamp_ms(val, out, Ffm.NULL);
                break;
            default:
                state = Capi.duckdb_v2_value_get_timestamp_ns(val, out, Ffm.NULL);
                break;
            }
            return state == Ffm.ERROR_NONE ? out.get(JAVA_LONG, 0) : 0;
        }
    }

    static long duckdb_get_timestamp(ByteBuffer value) throws SQLException {
        return timestamp(value, 0);
    }

    static long duckdb_get_timestamp_s(ByteBuffer value) throws SQLException {
        return timestamp(value, 1);
    }

    static long duckdb_get_timestamp_ms(ByteBuffer value) throws SQLException {
        return timestamp(value, 2);
    }

    static long duckdb_get_timestamp_ns(ByteBuffer value) throws SQLException {
        return timestamp(value, 3);
    }

    static byte[] duckdb_get_varchar(ByteBuffer value) throws SQLException {
        MemorySegment val = v(value);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment type = Ffm.outPtr(a);
            int typeId = -1;
            if (Capi.duckdb_v2_value_get_logical_type(val, type, Ffm.NULL) == Ffm.ERROR_NONE) {
                MemorySegment id = Ffm.outInt(a);
                if (Capi.duckdb_v2_logical_type_get_id(type.get(ADDRESS, 0), id, Ffm.NULL) == Ffm.ERROR_NONE) {
                    typeId = id.get(JAVA_INT, 0);
                }
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, type.get(ADDRESS, 0));
                Capi.duckdb_v2_logical_type_destroy(holder);
            }
            MemorySegment str = val;
            MemorySegment cast = Ffm.NULL;
            MemorySegment err = Ffm.outPtr(a);
            try {
                if (typeId != 25) { // not VARCHAR, the value is cast to it
                    MemorySegment factory = Ffm.ptr(FfmTypes.defaultFactory());
                    MemorySegment varchar = Ffm.outPtr(a);
                    Ffm.check(Capi.duckdb_v2_factory_create_type_from_id(factory, 25, Ffm.NULL, Ffm.NULL, Ffm.NULL, 0,
                                                                         varchar, err),
                              err);
                    MemorySegment casted = Ffm.outPtr(a);
                    int state = Capi.duckdb_v2_value_cast(factory, val, varchar.get(ADDRESS, 0), casted, err);
                    MemorySegment typeHolder = a.allocate(ADDRESS);
                    typeHolder.set(ADDRESS, 0, varchar.get(ADDRESS, 0));
                    Capi.duckdb_v2_logical_type_destroy(typeHolder);
                    Ffm.check(state, err);
                    cast = casted.get(ADDRESS, 0);
                    str = cast;
                }
                MemorySegment text = Ffm.outPtr(a);
                MemorySegment len = Ffm.outLong(a);
                Ffm.check(Capi.duckdb_v2_value_get_varchar(str, text, len, err), err);
                byte[] bytes = Ffm.toBytes(text.get(ADDRESS, 0), len.get(JAVA_LONG, 0));
                // as a C string, the value ends with the first zero byte
                int end = 0;
                while (end < bytes.length && bytes[end] != 0) {
                    end++;
                }
                return end == bytes.length ? bytes : java.util.Arrays.copyOf(bytes, end);
            } finally {
                if (cast.address() != 0) {
                    MemorySegment holder = a.allocate(ADDRESS);
                    holder.set(ADDRESS, 0, cast);
                    Capi.duckdb_v2_value_destroy(holder);
                }
            }
        }
    }
}
