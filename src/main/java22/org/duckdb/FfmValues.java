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

    // The widest DECIMAL that is stored as a fixed-size integer, wider decimals are stored as BIGNUM blobs
    private static final long MAX_FIXED_SIZE_DECIMAL_WIDTH = 38;

    /** Negates a big-endian two's-complement integer in place: all the bits are inverted and one is added. */
    private static void negateTwosComplement(byte[] bytes) {
        boolean carry = true;
        for (int i = bytes.length - 1; i >= 0; i--) {
            int inverted = ~bytes[i] & 0xff;
            bytes[i] = (byte) (carry ? inverted + 1 : inverted);
            carry = carry && inverted == 0xff;
        }
    }

    /**
     * Decodes the storage bytes of a BIGNUM into the big-endian two's-complement bytes that a BigInteger is created
     * from. The unscaled value of a DECIMAL that is wider than 38 digits is stored in the same form. The storage
     * format belongs to the engine, it is only interpreted by duckdb_v2_bignum_decode.
     */
    private static byte[] bignumStorageToJava(MemorySegment storage, long storageLen) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment magnitudeLen = Ffm.outLong(a);
            MemorySegment negative = a.allocate(JAVA_BOOLEAN);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_bignum_decode(storage, storageLen, Ffm.NULL, 0, magnitudeLen, negative, err), err);
            long len = magnitudeLen.get(JAVA_LONG, 0);
            if (len > Integer.MAX_VALUE - 1) {
                throw new SQLException("Invalid BIGNUM storage");
            }
            // the magnitude is unsigned, the leading zero byte keeps its sign bit clear
            byte[] out = new byte[(int) len + 1];
            MemorySegment magnitude = len == 0 ? Ffm.NULL : a.allocate(len);
            Ffm.check(Capi.duckdb_v2_bignum_decode(storage, storageLen, magnitude, len, magnitudeLen, negative, err),
                      err);
            if (len > 0) {
                MemorySegment.copy(magnitude, JAVA_BYTE, 0, out, 1, (int) len);
            }
            if (negative.get(JAVA_BOOLEAN, 0)) {
                negateTwosComplement(out);
            }
            return out;
        }
    }

    /**
     * Encodes the big-endian two's-complement bytes of a BigInteger (see BigInteger#toByteArray) into the storage
     * bytes of a BIGNUM with duckdb_v2_bignum_encode.
     */
    private static byte[] bignumStorageFromJava(byte[] bytes) throws SQLException {
        byte[] magnitude = bytes.clone();
        boolean negative = magnitude.length > 0 && (magnitude[0] & 0x80) != 0;
        if (negative) {
            // the magnitude of a negative value always fits the same number of bytes
            negateTwosComplement(magnitude);
        }
        // the magnitude must not have leading zero bytes, zero is a single zero byte
        int skip = 0;
        while (skip + 1 < magnitude.length && magnitude[skip] == 0) {
            skip++;
        }
        int magnitudeLen = magnitude.length - skip;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment magnitudePtr = Ffm.NULL;
            if (magnitude.length > 0) {
                magnitudePtr = a.allocate(magnitudeLen);
                MemorySegment.copy(magnitude, skip, magnitudePtr, JAVA_BYTE, 0, magnitudeLen);
            }
            MemorySegment storageLen = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_bignum_encode(magnitudePtr, magnitudeLen, negative, Ffm.NULL, 0, storageLen, err),
                      err);
            long len = storageLen.get(JAVA_LONG, 0);
            MemorySegment storage = len == 0 ? Ffm.NULL : a.allocate(len);
            Ffm.check(Capi.duckdb_v2_bignum_encode(magnitudePtr, magnitudeLen, negative, storage, len, storageLen, err),
                      err);
            return Ffm.toBytes(storage, len);
        }
    }

    /**
     * Reads a non-NULL value that is stored as a BIGNUM blob (a BIGNUM or a DECIMAL that is wider than 38 digits) as
     * the big-endian two's-complement bytes of a BigInteger.
     */
    private static byte[] bignumBytes(MemorySegment value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment blob = Ffm.outPtr(a);
            MemorySegment blobLen = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_get_blob(value, blob, blobLen, err), err);
            return bignumStorageToJava(blob.get(ADDRESS, 0), blobLen.get(JAVA_LONG, 0));
        }
    }

    private static boolean isNull(MemorySegment value) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            return Capi.duckdb_v2_value_is_null(value, out, Ffm.NULL) != Ffm.ERROR_NONE || out.get(JAVA_BOOLEAN, 0);
        }
    }

    static BigInteger duckdb_get_bignum(ByteBuffer value) throws SQLException {
        MemorySegment val = v(value);
        // null is returned for non-BIGNUM and NULL values
        try (Arena a = Arena.ofConfined()) {
            MemorySegment type = Ffm.outPtr(a);
            if (Capi.duckdb_v2_value_get_logical_type(val, type, Ffm.NULL) != Ffm.ERROR_NONE) {
                return null;
            }
            try {
                if (FfmTypes.typeId(type.get(ADDRESS, 0)) != FfmTypes.T_BIGNUM) {
                    return null;
                }
            } finally {
                Capi.duckdb_v2_logical_type_destroy(type);
            }
        }
        if (isNull(val)) {
            return null;
        }
        return DuckDBBignum.toBigInteger(bignumBytes(val));
    }

    static byte[] duckdb_bignum_decode(byte[] storage) throws SQLException {
        if (storage == null) {
            throw new SQLException("Invalid BIGNUM storage");
        }
        try (Arena a = Arena.ofConfined()) {
            return bignumStorageToJava(Ffm.bytes(a, storage), storage.length);
        }
    }

    static byte[] duckdb_bignum_encode(byte[] twosComplement) throws SQLException {
        if (twosComplement == null) {
            throw new SQLException("Invalid BIGNUM value");
        }
        return bignumStorageFromJava(twosComplement);
    }

    static BigDecimal duckdb_get_decimal(ByteBuffer value) throws SQLException {
        MemorySegment val = v(value);
        try (Arena a = Arena.ofConfined()) {
            // A decimal that is wider than 38 digits is read exactly from its BIGNUM storage. value_get_decimal is
            // not tried for it: that call fails, with an error that is created and formatted for every such value,
            // when the unscaled value does not fit in 128 bits.
            MemorySegment type = Ffm.outPtr(a);
            boolean wide = false;
            long wideScale = 0;
            if (Capi.duckdb_v2_value_get_logical_type(val, type, Ffm.NULL) == Ffm.ERROR_NONE) {
                try {
                    MemorySegment lt = type.get(ADDRESS, 0);
                    if (FfmTypes.typeId(lt) == FfmTypes.T_DECIMAL &&
                        FfmTypes.decimalParam(lt, 0) > MAX_FIXED_SIZE_DECIMAL_WIDTH) {
                        wide = true;
                        wideScale = FfmTypes.decimalParam(lt, 1);
                    }
                } finally {
                    Capi.duckdb_v2_logical_type_destroy(type);
                }
            }
            if (wide) {
                if (!isNull(val)) {
                    return DuckDBBignum.toBigDecimal(bignumBytes(val), (int) wideScale);
                }
                return DuckDBHugeInt.toBigDecimal(0, 0, 0);
            }
            // same as in C API v1, zero is returned for non-decimal and NULL values
            MemorySegment out = a.allocate(16, 8);
            MemorySegment width = Ffm.outInt(a);
            MemorySegment scale = Ffm.outInt(a);
            if (Capi.duckdb_v2_value_get_decimal(val, out, width, scale, Ffm.NULL) != Ffm.ERROR_NONE) {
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
