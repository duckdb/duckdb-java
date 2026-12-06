package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.sql.SQLException;

/** The bindings of the logical types. The type IDs that are passed to Java are the ones of the C API v1. */
final class FfmTypes {
    private FfmTypes() {
    }

    // type IDs of the C API v1
    static final int T_INVALID = 0;
    static final int T_BOOLEAN = 1;
    static final int T_TINYINT = 2;
    static final int T_SMALLINT = 3;
    static final int T_INTEGER = 4;
    static final int T_BIGINT = 5;
    static final int T_UTINYINT = 6;
    static final int T_USMALLINT = 7;
    static final int T_UINTEGER = 8;
    static final int T_UBIGINT = 9;
    static final int T_FLOAT = 10;
    static final int T_DOUBLE = 11;
    static final int T_TIMESTAMP = 12;
    static final int T_DATE = 13;
    static final int T_TIME = 14;
    static final int T_INTERVAL = 15;
    static final int T_HUGEINT = 16;
    static final int T_VARCHAR = 17;
    static final int T_BLOB = 18;
    static final int T_DECIMAL = 19;
    static final int T_TIMESTAMP_S = 20;
    static final int T_TIMESTAMP_MS = 21;
    static final int T_TIMESTAMP_NS = 22;
    static final int T_ENUM = 23;
    static final int T_LIST = 24;
    static final int T_STRUCT = 25;
    static final int T_MAP = 26;
    static final int T_UUID = 27;
    static final int T_UNION = 28;
    static final int T_BIT = 29;
    static final int T_TIME_TZ = 30;
    static final int T_TIMESTAMP_TZ = 31;
    static final int T_UHUGEINT = 32;
    static final int T_ARRAY = 33;
    static final int T_ANY = 34;
    static final int T_BIGNUM = 35;
    static final int T_SQLNULL = 36;
    static final int T_TIME_NS = 39;
    static final int T_GEOMETRY = 40;
    static final int T_VARIANT = 41;
    static final int T_TIMESTAMP_TZ_NS = 42;
    static final int T_GEOGRAPHY = 43;

    // type IDs of the C API v2
    private static final int V_SQLNULL = 1;
    private static final int V_ANY = 3;
    private static final int V_BOOLEAN = 10;
    private static final int V_TINYINT = 11;
    private static final int V_SMALLINT = 12;
    private static final int V_INTEGER = 13;
    private static final int V_BIGINT = 14;
    private static final int V_DATE = 15;
    private static final int V_TIME = 16;
    private static final int V_TIMESTAMP_SEC = 17;
    private static final int V_TIMESTAMP_MS = 18;
    private static final int V_TIMESTAMP = 19;
    private static final int V_TIMESTAMP_NS = 20;
    private static final int V_DECIMAL = 21;
    private static final int V_FLOAT = 22;
    private static final int V_DOUBLE = 23;
    private static final int V_VARCHAR = 25;
    private static final int V_BLOB = 26;
    private static final int V_INTERVAL = 27;
    private static final int V_UTINYINT = 28;
    private static final int V_USMALLINT = 29;
    private static final int V_UINTEGER = 30;
    private static final int V_UBIGINT = 31;
    private static final int V_TIMESTAMP_TZ = 32;
    private static final int V_TIMESTAMP_TZ_NS = 33;
    private static final int V_TIME_TZ = 34;
    private static final int V_TIME_NS = 35;
    private static final int V_BIT = 36;
    private static final int V_BIGNUM = 39;
    private static final int V_UHUGEINT = 49;
    private static final int V_HUGEINT = 50;
    private static final int V_UUID = 54;
    private static final int V_GEOMETRY = 60;
    private static final int V_GEOGRAPHY = 61;
    private static final int V_STRUCT = 100;
    private static final int V_LIST = 101;
    private static final int V_MAP = 102;
    private static final int V_ENUM = 104;
    private static final int V_UNION = 107;
    private static final int V_ARRAY = 108;
    private static final int V_VARIANT = 109;
    private static final int V_TUPLE = 110;

    /** The placeholder of the INVALID type, that cannot be created with the C API v2. It is never passed to it. */
    static final ByteBuffer INVALID = Ffm.handle(Arena.global().allocate(8).address());

    private static ByteBuffer defaultFactory;

    /**
     * The factory of an instance that has no databases, it is used to create types, values and data chunks that are
     * not related to a connection. It knows only the built-in types and casts.
     */
    static synchronized ByteBuffer defaultFactory() throws SQLException {
        if (defaultFactory == null) {
            ByteBuffer environment = FfmV2.duckdb_v2_environment_create();
            ByteBuffer instance =
                FfmV2.duckdb_v2_instance_create_with_options(environment, new byte[0][], new byte[0][]);
            try (Arena a = Arena.ofConfined()) {
                MemorySegment out = Ffm.outPtr(a);
                MemorySegment err = Ffm.outPtr(a);
                Ffm.check(Capi.duckdb_v2_instance_get_factory(Ffm.ptr(instance), out, err), err);
                defaultFactory = Ffm.handle(out.get(ADDRESS, 0));
            }
        }
        return defaultFactory;
    }

    /** The pointer of the type, the placeholder of the INVALID type is rejected. */
    static MemorySegment typePtr(ByteBuffer type) throws SQLException {
        MemorySegment res = Ffm.ptrNonNull(type, "logical type");
        if (res.address() == MemorySegment.ofBuffer(INVALID).address()) {
            throw new SQLException("The INVALID logical type cannot be used");
        }
        return res;
    }

    static boolean isInvalid(ByteBuffer type) {
        return MemorySegment.ofBuffer(type).address() == MemorySegment.ofBuffer(INVALID).address();
    }

    /** The ID (of the C API v1) of the type, the placeholder of the INVALID type is INVALID. */
    static int typeId(MemorySegment type) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            if (Capi.duckdb_v2_logical_type_get_id(type, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return T_INVALID;
            }
            return toCapi(out.get(JAVA_INT, 0));
        }
    }

    static int toCapi(int id) {
        switch (id) {
        case V_SQLNULL:
            return T_SQLNULL;
        case V_ANY:
            return T_ANY;
        case V_BOOLEAN:
            return T_BOOLEAN;
        case V_TINYINT:
            return T_TINYINT;
        case V_SMALLINT:
            return T_SMALLINT;
        case V_INTEGER:
            return T_INTEGER;
        case V_BIGINT:
            return T_BIGINT;
        case V_DATE:
            return T_DATE;
        case V_TIME:
            return T_TIME;
        case V_TIMESTAMP_SEC:
            return T_TIMESTAMP_S;
        case V_TIMESTAMP_MS:
            return T_TIMESTAMP_MS;
        case V_TIMESTAMP:
            return T_TIMESTAMP;
        case V_TIMESTAMP_NS:
            return T_TIMESTAMP_NS;
        case V_DECIMAL:
            return T_DECIMAL;
        case V_FLOAT:
            return T_FLOAT;
        case V_DOUBLE:
            return T_DOUBLE;
        case V_VARCHAR:
            return T_VARCHAR;
        case V_BLOB:
            return T_BLOB;
        case V_INTERVAL:
            return T_INTERVAL;
        case V_UTINYINT:
            return T_UTINYINT;
        case V_USMALLINT:
            return T_USMALLINT;
        case V_UINTEGER:
            return T_UINTEGER;
        case V_UBIGINT:
            return T_UBIGINT;
        case V_TIMESTAMP_TZ:
            return T_TIMESTAMP_TZ;
        case V_TIMESTAMP_TZ_NS:
            return T_TIMESTAMP_TZ_NS;
        case V_TIME_TZ:
            return T_TIME_TZ;
        case V_TIME_NS:
            return T_TIME_NS;
        case V_BIT:
            return T_BIT;
        case V_BIGNUM:
            return T_BIGNUM;
        case V_UHUGEINT:
            return T_UHUGEINT;
        case V_HUGEINT:
            return T_HUGEINT;
        case V_UUID:
            return T_UUID;
        case V_GEOMETRY:
            return T_GEOMETRY;
        case V_GEOGRAPHY:
            return T_GEOGRAPHY;
        case V_STRUCT:
        case V_TUPLE:
            return T_STRUCT;
        case V_LIST:
            return T_LIST;
        case V_MAP:
            return T_MAP;
        case V_ENUM:
            return T_ENUM;
        case V_UNION:
            return T_UNION;
        case V_ARRAY:
            return T_ARRAY;
        case V_VARIANT:
            return T_VARIANT;
        default:
            return T_INVALID;
        }
    }

    /** The ID of the C API v2 of the type ID of the C API v1, -1 if the type cannot be created. */
    static int fromCapi(int id) {
        switch (id) {
        case T_BOOLEAN:
            return V_BOOLEAN;
        case T_TINYINT:
            return V_TINYINT;
        case T_SMALLINT:
            return V_SMALLINT;
        case T_INTEGER:
            return V_INTEGER;
        case T_BIGINT:
            return V_BIGINT;
        case T_UTINYINT:
            return V_UTINYINT;
        case T_USMALLINT:
            return V_USMALLINT;
        case T_UINTEGER:
            return V_UINTEGER;
        case T_UBIGINT:
            return V_UBIGINT;
        case T_HUGEINT:
            return V_HUGEINT;
        case T_UHUGEINT:
            return V_UHUGEINT;
        case T_FLOAT:
            return V_FLOAT;
        case T_DOUBLE:
            return V_DOUBLE;
        case T_TIMESTAMP:
            return V_TIMESTAMP;
        case T_TIMESTAMP_TZ:
            return V_TIMESTAMP_TZ;
        case T_TIMESTAMP_TZ_NS:
            return V_TIMESTAMP_TZ_NS;
        case T_TIMESTAMP_S:
            return V_TIMESTAMP_SEC;
        case T_TIMESTAMP_MS:
            return V_TIMESTAMP_MS;
        case T_TIMESTAMP_NS:
            return V_TIMESTAMP_NS;
        case T_DATE:
            return V_DATE;
        case T_TIME:
            return V_TIME;
        case T_TIME_TZ:
            return V_TIME_TZ;
        case T_TIME_NS:
            return V_TIME_NS;
        case T_VARCHAR:
            return V_VARCHAR;
        case T_BLOB:
            return V_BLOB;
        case T_BIT:
            return V_BIT;
        case T_BIGNUM:
            return V_BIGNUM;
        case T_INTERVAL:
            return V_INTERVAL;
        case T_DECIMAL:
            return V_DECIMAL;
        case T_ENUM:
            return V_ENUM;
        case T_LIST:
            return V_LIST;
        case T_STRUCT:
            return V_STRUCT;
        case T_MAP:
            return V_MAP;
        case T_UNION:
            return V_UNION;
        case T_UUID:
            return V_UUID;
        case T_ARRAY:
            return V_ARRAY;
        case T_ANY:
            return V_ANY;
        case T_SQLNULL:
            return V_SQLNULL;
        case T_GEOMETRY:
            return V_GEOMETRY;
        case T_GEOGRAPHY:
            return V_GEOGRAPHY;
        case T_VARIANT:
            return V_VARIANT;
        default:
            return -1;
        }
    }

    private static void destroyValue(MemorySegment value) {
        if (value.address() == 0) {
            return;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, value);
            Capi.duckdb_v2_value_destroy(holder);
        }
    }

    /** The parameter of the type, the caller destroys the value. Returns NULL if there is no such parameter. */
    private static MemorySegment typeParam(MemorySegment type, long index) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment value = Ffm.outPtr(a);
            if (Capi.duckdb_v2_logical_type_get_param(type, index, name, nameLen, value, Ffm.NULL) != Ffm.ERROR_NONE) {
                return Ffm.NULL;
            }
            return value.get(ADDRESS, 0);
        }
    }

    private static byte[] typeParamName(MemorySegment type, long index) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment value = Ffm.outPtr(a);
            if (Capi.duckdb_v2_logical_type_get_param(type, index, name, nameLen, value, Ffm.NULL) != Ffm.ERROR_NONE) {
                return null;
            }
            destroyValue(value.get(ADDRESS, 0));
            return Ffm.toBytes(name.get(ADDRESS, 0), nameLen.get(JAVA_LONG, 0));
        }
    }

    private static long typeParamCount(MemorySegment type) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            if (Capi.duckdb_v2_logical_type_get_param_count(type, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return 0;
            }
            return out.get(JAVA_LONG, 0);
        }
    }

    /** The width (index 0) or the scale (index 1) of a DECIMAL type, 0 if the parameter cannot be read. */
    static long decimalParam(MemorySegment type, long index) {
        MemorySegment value = typeParam(type, index);
        if (value.address() == 0) {
            return 0;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            if (Capi.duckdb_v2_value_get_uint(value, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return 0;
            }
            return Integer.toUnsignedLong(out.get(JAVA_INT, 0));
        } finally {
            destroyValue(value);
        }
    }

    private static MemorySegment typeValue(MemorySegment factory, MemorySegment type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_type(factory, type, out, err), err);
            return out.get(ADDRESS, 0);
        }
    }

    /** Creates the type with the parameters, the values are destroyed. Returns null on failure. */
    private static ByteBuffer createType(MemorySegment factory, int v2Id, byte[][] names, MemorySegment[] values) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            int count = values.length;
            MemorySegment namePtrs = a.allocate(Math.max(1, count) * 8L, 8);
            MemorySegment nameLens = a.allocate(Math.max(1, count) * 8L, 8);
            MemorySegment valuePtrs = a.allocate(Math.max(1, count) * 8L, 8);
            for (int i = 0; i < count; i++) {
                byte[] name = names != null && i < names.length ? names[i] : null;
                namePtrs.setAtIndex(ADDRESS, i, Ffm.bytes(a, name));
                nameLens.setAtIndex(JAVA_LONG, i, Ffm.len(name));
                valuePtrs.setAtIndex(ADDRESS, i, values[i]);
            }
            int state = Capi.duckdb_v2_factory_create_type_from_id(
                factory, v2Id, count == 0 ? Ffm.NULL : namePtrs, count == 0 ? Ffm.NULL : nameLens,
                count == 0 ? Ffm.NULL : valuePtrs, count, out, Ffm.NULL);
            if (state != Ffm.ERROR_NONE) {
                return null;
            }
            return Ffm.handle(out.get(ADDRESS, 0));
        } finally {
            for (MemorySegment value : values) {
                destroyValue(value);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The bindings
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_create_logical_type(int type) throws SQLException {
        int id = fromCapi(type);
        if (id < 0) {
            return INVALID;
        }
        switch (id) {
        case V_DECIMAL:
        case V_ENUM:
        case V_LIST:
        case V_STRUCT:
        case V_MAP:
        case V_ARRAY:
        case V_UNION:
            return INVALID;
        default:
            break;
        }
        MemorySegment factory = Ffm.ptr(defaultFactory());
        String name = null;
        if (id == V_VARIANT) {
            name = "VARIANT";
        } else if (id == V_GEOMETRY) {
            name = "GEOMETRY";
        } else if (id == V_GEOGRAPHY) {
            name = "GEOGRAPHY";
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            int state;
            if (name != null) {
                byte[] text = name.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                state = Capi.duckdb_v2_factory_create_type_from_text(factory, Ffm.bytes(a, text), text.length, out,
                                                                     Ffm.NULL);
            } else {
                state = Capi.duckdb_v2_factory_create_type_from_id(factory, id, Ffm.NULL, Ffm.NULL, Ffm.NULL, 0, out,
                                                                   Ffm.NULL);
            }
            if (state != Ffm.ERROR_NONE) {
                return INVALID;
            }
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_create_decimal_type(int width, int scale) throws SQLException {
        if (width < 1) {
            throw new SQLException("Invalid decimal width: expected at least 1");
        }
        if (scale < 0 || scale > width) {
            throw new SQLException("Invalid decimal scale: expected 0..width");
        }
        MemorySegment factory = Ffm.ptr(defaultFactory());
        MemorySegment[] values = new MemorySegment[2];
        try (Arena a = Arena.ofConfined()) {
            for (int i = 0; i < 2; i++) {
                MemorySegment out = Ffm.outPtr(a);
                Capi.duckdb_v2_value_create_uint(factory, i == 0 ? width : scale, out, Ffm.NULL);
                values[i] = out.get(ADDRESS, 0);
            }
        }
        return createType(factory, V_DECIMAL, null, values);
    }

    static int duckdb_get_type_id(ByteBuffer type) throws SQLException {
        MemorySegment ptr = Ffm.ptrNonNull(type, "logical type");
        if (isInvalid(type)) {
            return T_INVALID;
        }
        return typeId(ptr);
    }

    static int duckdb_decimal_width(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_DECIMAL) {
            return 0;
        }
        return decimalParamToInt(decimalParam(ptr, 0));
    }

    /** The width and the scale of a DECIMAL are 32-bit unsigned, the values that do not fit an int are clamped. */
    private static int decimalParamToInt(long param) {
        return param > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) param;
    }

    static int duckdb_decimal_scale(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_DECIMAL) {
            return 0;
        }
        return decimalParamToInt(decimalParam(ptr, 1));
    }

    static int duckdb_decimal_internal_type(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_DECIMAL) {
            return T_INVALID;
        }
        long width = decimalParam(ptr, 0);
        if (width == 0) {
            return T_INVALID;
        } else if (width <= 4) {
            return T_SMALLINT;
        } else if (width <= 9) {
            return T_INTEGER;
        } else if (width <= 18) {
            return T_BIGINT;
        } else if (width <= 38) {
            return T_HUGEINT;
        }
        return T_BIGNUM;
    }

    static ByteBuffer duckdb_create_list_type(ByteBuffer type) throws SQLException {
        Ffm.ptrNonNull(type, "logical type");
        if (isInvalid(type)) {
            return null;
        }
        MemorySegment factory = Ffm.ptr(defaultFactory());
        return createType(factory, V_LIST, null, new MemorySegment[] {typeValue(factory, typePtr(type))});
    }

    static ByteBuffer duckdb_create_array_type(ByteBuffer type, long arraySize) throws SQLException {
        Ffm.ptrNonNull(type, "logical type");
        if (arraySize < 0) {
            throw new SQLException("Invalid array size");
        }
        if (isInvalid(type)) {
            return null;
        }
        MemorySegment factory = Ffm.ptr(defaultFactory());
        MemorySegment typeValue = typeValue(factory, typePtr(type));
        MemorySegment size;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            Capi.duckdb_v2_value_create_ubigint(factory, arraySize, out, Ffm.NULL);
            size = out.get(ADDRESS, 0);
        }
        return createType(factory, V_ARRAY, null, new MemorySegment[] {typeValue, size});
    }

    static ByteBuffer duckdb_create_struct_type(ByteBuffer[] memberTypes, byte[][] memberNames) throws SQLException {
        if (memberTypes == null) {
            throw new SQLException("Invalid member types array");
        }
        if (memberNames == null) {
            throw new SQLException("Invalid member names array");
        }
        if (memberTypes.length != memberNames.length) {
            throw new SQLException("Invalid member names array size");
        }
        for (ByteBuffer type : memberTypes) {
            if (type == null) {
                throw new SQLException("Invalid null type specified");
            }
        }
        for (byte[] name : memberNames) {
            if (name == null) {
                throw new SQLException("Invalid null name specified");
            }
        }
        MemorySegment factory = Ffm.ptr(defaultFactory());
        boolean unnamed = true;
        MemorySegment[] values = new MemorySegment[memberTypes.length];
        for (int i = 0; i < memberTypes.length; i++) {
            if (isInvalid(memberTypes[i])) {
                for (int j = 0; j < i; j++) {
                    destroyValue(values[j]);
                }
                return null;
            }
            if (memberNames[i].length > 0) {
                unnamed = false;
            }
            values[i] = typeValue(factory, typePtr(memberTypes[i]));
        }
        int id = unnamed && memberTypes.length > 0 ? V_TUPLE : V_STRUCT;
        return createType(factory, id, memberNames, values);
    }

    private static long structChildCount(MemorySegment type) {
        switch (typeId(type)) {
        case T_STRUCT:
            return typeParamCount(type);
        case T_UNION:
            return typeParamCount(type) + 1;
        default:
            return 0;
        }
    }

    static long duckdb_struct_type_child_count(ByteBuffer type) throws SQLException {
        return structChildCount(typePtr(type));
    }

    static byte[] duckdb_struct_type_child_name(ByteBuffer type, long index) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (index < 0 || index >= structChildCount(ptr)) {
            throw new SQLException("Invalid struct field index specified");
        }
        if (typeId(ptr) == T_UNION) {
            // the hidden "tag" field of a UNION has an empty name
            return index == 0 ? new byte[0] : typeParamName(ptr, index - 1);
        }
        return typeParamName(ptr, index);
    }

    static long duckdb_array_type_array_size(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_ARRAY) {
            return 0;
        }
        MemorySegment value = typeParam(ptr, 1);
        if (value.address() == 0) {
            return 0;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            if (Capi.duckdb_v2_value_get_ubigint(value, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return 0;
            }
            return out.get(JAVA_LONG, 0);
        } finally {
            destroyValue(value);
        }
    }

    static void duckdb_destroy_logical_type(ByteBuffer type) throws SQLException {
        Ffm.ptrNonNull(type, "logical type");
        if (isInvalid(type)) {
            return;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, Ffm.ptr(type));
            Capi.duckdb_v2_logical_type_destroy(holder);
        }
    }

    static int duckdb_enum_internal_type(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_ENUM) {
            return T_INVALID;
        }
        long size = typeParamCount(ptr);
        if (size <= 255) {
            return T_UTINYINT;
        } else if (size <= 65535) {
            return T_USMALLINT;
        }
        return T_UINTEGER;
    }

    static long duckdb_enum_dictionary_size(ByteBuffer type) throws SQLException {
        MemorySegment ptr = typePtr(type);
        return typeId(ptr) == T_ENUM ? typeParamCount(ptr) : 0;
    }

    static byte[] duckdb_enum_dictionary_value(ByteBuffer type, long index) throws SQLException {
        MemorySegment ptr = typePtr(type);
        if (typeId(ptr) != T_ENUM) {
            return null;
        }
        if (index < 0 || index >= typeParamCount(ptr)) {
            throw new SQLException("Invalid enum field index specified");
        }
        MemorySegment value = typeParam(ptr, index);
        if (value.address() == 0) {
            return null;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment str = Ffm.outPtr(a);
            MemorySegment len = Ffm.outLong(a);
            if (Capi.duckdb_v2_value_get_varchar(value, str, len, Ffm.NULL) != Ffm.ERROR_NONE) {
                return null;
            }
            return Ffm.toBytes(str.get(ADDRESS, 0), len.get(JAVA_LONG, 0));
        } finally {
            destroyValue(value);
        }
    }
}
