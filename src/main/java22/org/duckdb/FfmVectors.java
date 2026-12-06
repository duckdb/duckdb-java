package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.concurrent.ConcurrentHashMap;

/** The bindings of the vectors, the validity masks, the data chunks and the results that are read by chunks. */
final class FfmVectors {
    private FfmVectors() {
    }

    // DUCKDB_V2_VECTOR_TYPE
    private static final int VECTOR_FLAT = 1;
    private static final int VECTOR_CONSTANT = 2;
    private static final int TYPE_ID_VARCHAR = 25;
    private static final int BYTES_INLINE_LENGTH = 12;

    private static long vectorSize = -1;

    /** The capacity of the data chunks (the standard vector size). */
    static synchronized long duckdb_vector_size() throws SQLException {
        if (vectorSize < 0) {
            ByteBuffer type = FfmTypes.duckdb_create_logical_type(FfmTypes.T_BOOLEAN);
            ByteBuffer chunk = duckdb_create_data_chunk(new ByteBuffer[] {type});
            try (Arena a = Arena.ofConfined()) {
                MemorySegment out = Ffm.outLong(a);
                MemorySegment err = Ffm.outPtr(a);
                Ffm.check(Capi.duckdb_v2_data_chunk_get_capacity(Ffm.ptr(chunk), out, err), err);
                vectorSize = out.get(JAVA_LONG, 0);
            } finally {
                duckdb_destroy_data_chunk(chunk);
                FfmTypes.duckdb_destroy_logical_type(type);
            }
        }
        return vectorSize;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Vectors
    // ---------------------------------------------------------------------------------------------------------

    // The chunks of the standalone vectors, by the addresses of the vectors
    private static final ConcurrentHashMap<Long, ByteBuffer> STANDALONE = new ConcurrentHashMap<>();

    static ByteBuffer duckdb_create_vector(ByteBuffer type) throws SQLException {
        Ffm.ptrNonNull(type, "logical type");
        if (FfmTypes.isInvalid(type)) {
            return null;
        }
        ByteBuffer chunk = duckdb_create_data_chunk(new ByteBuffer[] {type});
        if (chunk == null) {
            return null;
        }
        ByteBuffer vector = duckdb_data_chunk_get_vector(chunk, 0);
        STANDALONE.put(MemorySegment.ofBuffer(vector).address(), chunk);
        return vector;
    }

    static void duckdb_destroy_vector(ByteBuffer vector) throws SQLException {
        ByteBuffer chunk = STANDALONE.remove(Ffm.ptrNonNull(vector, "vector").address());
        if (chunk != null) {
            duckdb_destroy_data_chunk(chunk);
        }
    }

    static ByteBuffer duckdb_vector_get_column_type(ByteBuffer vector) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_logical_type(Ffm.ptrNonNull(vector, "vector"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    private static MemorySegment vectorData(MemorySegment vector) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            if (Capi.duckdb_v2_vector_get_data_mutable(vector, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return Ffm.NULL;
            }
            return out.get(ADDRESS, 0);
        }
    }

    static ByteBuffer duckdb_vector_get_data(ByteBuffer vector, long sizeBytes) throws SQLException {
        MemorySegment data = vectorData(Ffm.ptrNonNull(vector, "vector"));
        return data.address() == 0 ? null : Ffm.data(data, sizeBytes);
    }

    static ByteBuffer duckdb_vector_get_data_zeroed(ByteBuffer vector, long sizeBytes) throws SQLException {
        MemorySegment data = vectorData(Ffm.ptrNonNull(vector, "vector"));
        if (data.address() == 0) {
            return null;
        }
        MemorySegment.ofAddress(data.address()).reinterpret(sizeBytes).fill((byte) 0);
        return Ffm.data(data, sizeBytes);
    }

    // The validity mask of a flat or a constant vector, NULL if all the rows are valid or if it is another vector
    private static MemorySegment vectorValidity(MemorySegment vector) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment type = Ffm.outInt(a);
            if (Capi.duckdb_v2_vector_get_vector_type(vector, type, Ffm.NULL) != Ffm.ERROR_NONE) {
                return Ffm.NULL;
            }
            int vectorType = type.get(JAVA_INT, 0);
            if (vectorType != VECTOR_FLAT && vectorType != VECTOR_CONSTANT) {
                return Ffm.NULL;
            }
            // the view: the data, the validity, the selection and the count
            MemorySegment view = a.allocate(32, 8);
            if (Capi.duckdb_v2_vector_get_view(vector, view, Ffm.NULL) != Ffm.ERROR_NONE) {
                return Ffm.NULL;
            }
            return view.get(ADDRESS, 8);
        }
    }

    static ByteBuffer duckdb_vector_get_validity(ByteBuffer vector, long vectorSizeElems) throws SQLException {
        MemorySegment mask = vectorValidity(Ffm.ptrNonNull(vector, "vector"));
        if (mask.address() == 0) {
            return null;
        }
        long rounded = vectorSizeElems;
        if (rounded % 64 != 0) {
            rounded += 64 - (rounded % 64);
        }
        return Ffm.data(mask, rounded * 8 / 64);
    }

    private static MemorySegment writableValidity(MemorySegment vector) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_flat_get_validity_mutable(vector, out, err), err);
            return out.get(ADDRESS, 0);
        }
    }

    static void duckdb_vector_ensure_validity_writable(ByteBuffer vector) throws SQLException {
        writableValidity(Ffm.ptrNonNull(vector, "vector"));
    }

    private static void setRowInvalid(MemorySegment vector, long row) throws SQLException {
        MemorySegment validity =
            MemorySegment.ofAddress(writableValidity(vector).address()).reinterpret((row / 64 + 1) * 8);
        long word = validity.getAtIndex(JAVA_LONG, row / 64);
        validity.setAtIndex(JAVA_LONG, row / 64, word & ~(1L << (row % 64)));
    }

    private static void setRowValid(MemorySegment validity, long row) {
        long word = validity.getAtIndex(JAVA_LONG, row / 64);
        validity.setAtIndex(JAVA_LONG, row / 64, word | (1L << (row % 64)));
    }

    // Writes the entry of the string: the bytes are stored in the arena of the vector if they do not fit the entry
    private static void assignString(MemorySegment vector, MemorySegment data, MemorySegment arena, long row,
                                     byte[] bytes, int offset, int length) throws SQLException {
        MemorySegment entry = MemorySegment.ofAddress(data.address() + row * 16).reinterpret(16);
        entry.fill((byte) 0);
        entry.set(JAVA_INT, 0, length);
        if (length <= BYTES_INLINE_LENGTH) {
            MemorySegment.copy(bytes, offset, entry, JAVA_BYTE, 4, length);
            return;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_arena_allocate(arena, length, out, err), err);
            MemorySegment dst = MemorySegment.ofAddress(out.get(ADDRESS, 0).address()).reinterpret(length);
            MemorySegment.copy(bytes, offset, dst, JAVA_BYTE, 0, length);
            MemorySegment.copy(bytes, offset, entry, JAVA_BYTE, 4, 4);
            entry.set(ADDRESS, 8, dst);
        }
    }

    private static MemorySegment vectorArena(MemorySegment vector) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_arena(vector, out, err), err);
            return out.get(ADDRESS, 0);
        }
    }

    private static boolean validUtf8(byte[] bytes, int offset, int length) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment text = a.allocate(Math.max(1, length));
            MemorySegment.copy(bytes, offset, text, JAVA_BYTE, 0, length);
            return Capi.duckdb_v2_validate_utf8(text, length, Ffm.NULL) == Ffm.ERROR_NONE;
        }
    }

    static void duckdb_vector_assign_string_element_len(ByteBuffer vector, long index, byte[] str) throws SQLException {
        MemorySegment vec = Ffm.ptrNonNull(vector, "vector");
        if (index < 0) {
            throw new SQLException("Invalid index");
        }
        if (str == null) {
            throw new SQLException("Invalid string");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment type = Ffm.outPtr(a);
            int typeId = -1;
            if (Capi.duckdb_v2_vector_get_logical_type(vec, type, Ffm.NULL) == Ffm.ERROR_NONE) {
                MemorySegment id = Ffm.outInt(a);
                if (Capi.duckdb_v2_logical_type_get_id(type.get(ADDRESS, 0), id, Ffm.NULL) == Ffm.ERROR_NONE) {
                    typeId = id.get(JAVA_INT, 0);
                }
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, type.get(ADDRESS, 0));
                Capi.duckdb_v2_logical_type_destroy(holder);
            }
            if (typeId == TYPE_ID_VARCHAR && !validUtf8(str, 0, str.length)) {
                setRowInvalid(vec, index);
                return;
            }
        }
        assignString(vec, vectorData(vec), vectorArena(vec), index, str, 0, str.length);
    }

    static void duckdb_vector_assign_string_elements(ByteBuffer vector, long index, byte[] data, long[] lengths,
                                                     int dataLength) throws SQLException {
        MemorySegment vec = Ffm.ptrNonNull(vector, "vector");
        if (data == null || lengths == null || dataLength < 0 || dataLength > data.length) {
            throw new SQLException("Invalid string batch length");
        }
        long payload = 0;
        for (long len : lengths) {
            if (len < 0) {
                continue;
            }
            if (len > dataLength - payload) {
                throw new SQLException("Invalid string batch lengths");
            }
            payload += len;
        }
        if (payload != dataLength) {
            throw new SQLException("String batch length does not match payload");
        }
        if (!validUtf8(data, 0, dataLength)) {
            throw new SQLException("Invalid UTF-8 string batch");
        }
        MemorySegment validity = writableValidity(vec);
        if (validity.address() == 0) {
            throw new SQLException("Invalid validity mask");
        }
        MemorySegment mask =
            MemorySegment.ofAddress(validity.address()).reinterpret((index + lengths.length) / 64 * 8 + 8);
        MemorySegment dataPtr = vectorData(vec);
        MemorySegment arena = vectorArena(vec);
        int offset = 0;
        for (int i = 0; i < lengths.length; i++) {
            long row = index + i;
            long len = lengths[i];
            if (len < 0) {
                long word = mask.getAtIndex(JAVA_LONG, row / 64);
                mask.setAtIndex(JAVA_LONG, row / 64, word & ~(1L << (row % 64)));
                continue;
            }
            assignString(vec, dataPtr, arena, row, data, offset, (int) len);
            setRowValid(mask, row);
            offset += (int) len;
        }
    }

    /** The bytes of the string (BLOB) of the row of the vector data. */
    static byte[] duckdb_vector_get_string(ByteBuffer vectorData, long row) throws SQLException {
        MemorySegment base = MemorySegment.ofBuffer(Ffm.ptrNonNullBuffer(vectorData, "vector data"));
        long entry = row * 16;
        int len = base.get(JAVA_INT, entry);
        if (len <= BYTES_INLINE_LENGTH) {
            byte[] res = new byte[len];
            MemorySegment.copy(base, JAVA_BYTE, entry + 4, res, 0, len);
            return res;
        }
        MemorySegment bytes = MemorySegment.ofAddress(base.get(JAVA_LONG, entry + 8)).reinterpret(len);
        return bytes.toArray(JAVA_BYTE);
    }

    private static MemorySegment child(MemorySegment vector, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_child(vector, index, out, err), err);
            return out.get(ADDRESS, 0);
        }
    }

    static ByteBuffer duckdb_list_vector_get_child(ByteBuffer vector) throws SQLException {
        return Ffm.handle(child(Ffm.ptrNonNull(vector, "vector"), 0));
    }

    static long duckdb_list_vector_get_size(ByteBuffer vector) throws SQLException {
        MemorySegment child = child(Ffm.ptrNonNull(vector, "vector"), 0);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_size(child, out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static int duckdb_list_vector_set_size(ByteBuffer vector, long size) throws SQLException {
        MemorySegment vec = Ffm.ptrNonNull(vector, "vector");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment c = child(vec, 0);
            return Capi.duckdb_v2_vector_set_size(c, size, Ffm.NULL) == Ffm.ERROR_NONE ? 0 : 1;
        } catch (SQLException e) {
            return 1;
        }
    }

    static int duckdb_list_vector_reserve(ByteBuffer vector, long capacity) throws SQLException {
        MemorySegment vec = Ffm.ptrNonNull(vector, "vector");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment c = child(vec, 0);
            MemorySegment out = Ffm.outLong(a);
            if (Capi.duckdb_v2_vector_get_size(c, out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return 1;
            }
            long size = out.get(JAVA_LONG, 0);
            if (capacity > size) {
                if (Capi.duckdb_v2_vector_set_size(c, capacity, Ffm.NULL) != Ffm.ERROR_NONE ||
                    Capi.duckdb_v2_vector_set_size(c, size, Ffm.NULL) != Ffm.ERROR_NONE) {
                    return 1;
                }
            }
            return 0;
        } catch (SQLException e) {
            return 1;
        }
    }

    static ByteBuffer duckdb_struct_vector_get_child(ByteBuffer vector, long index) throws SQLException {
        return Ffm.handle(child(Ffm.ptrNonNull(vector, "vector"), index));
    }

    static ByteBuffer duckdb_array_vector_get_child(ByteBuffer vector) throws SQLException {
        return Ffm.handle(child(Ffm.ptrNonNull(vector, "vector"), 0));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Validity masks
    // ---------------------------------------------------------------------------------------------------------

    static boolean duckdb_validity_row_is_valid(ByteBuffer validity, long row) throws SQLException {
        MemorySegment mask = MemorySegment.ofBuffer(Ffm.ptrNonNullBuffer(validity, "validity"));
        return (mask.getAtIndex(JAVA_LONG, row / 64) & (1L << (row % 64))) != 0;
    }

    static void duckdb_validity_set_row_validity(ByteBuffer validity, long row, boolean valid) throws SQLException {
        MemorySegment mask = MemorySegment.ofBuffer(Ffm.ptrNonNullBuffer(validity, "validity"));
        long word = mask.getAtIndex(JAVA_LONG, row / 64);
        long bit = 1L << (row % 64);
        mask.setAtIndex(JAVA_LONG, row / 64, valid ? (word | bit) : (word & ~bit));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Data chunks
    // ---------------------------------------------------------------------------------------------------------

    /** The row count of the input chunk of a scalar function without arguments, see FfmFunctions. */
    static final ThreadLocal<long[]> SCALAR_INPUT_ROW_COUNT = new ThreadLocal<>();

    static ByteBuffer duckdb_create_data_chunk(ByteBuffer[] types) throws SQLException {
        if (types == null) {
            throw new SQLException("Invalid logical type array");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment typePtrs = a.allocate(Math.max(1, types.length) * 8L, 8);
            for (int i = 0; i < types.length; i++) {
                if (types[i] == null) {
                    throw new SQLException("Invalid logical type buffer");
                }
                if (FfmTypes.isInvalid(types[i])) {
                    return null;
                }
                typePtrs.setAtIndex(ADDRESS, i, Ffm.ptr(types[i]));
            }
            MemorySegment out = Ffm.outPtr(a);
            if (Capi.duckdb_v2_data_chunk_create(Ffm.ptr(FfmTypes.defaultFactory()), typePtrs, types.length, out,
                                                 Ffm.NULL) != Ffm.ERROR_NONE) {
                return null;
            }
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_destroy_data_chunk(ByteBuffer chunk) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, Ffm.ptrNonNull(chunk, "chunk"));
            Capi.duckdb_v2_data_chunk_destroy(holder);
        }
    }

    static void duckdb_data_chunk_reset(ByteBuffer chunk) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_chunk_clear(Ffm.ptrNonNull(chunk, "chunk"), err), err);
        }
    }

    static long duckdb_data_chunk_get_column_count(ByteBuffer chunk) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_chunk_get_vector_count(Ffm.ptrNonNull(chunk, "chunk"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_data_chunk_get_vector(ByteBuffer chunk, long colIdx) throws SQLException {
        MemorySegment dc = Ffm.ptrNonNull(chunk, "chunk");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment count = Ffm.outLong(a);
            if (Capi.duckdb_v2_data_chunk_get_vector_count(dc, count, Ffm.NULL) != Ffm.ERROR_NONE || colIdx < 0 ||
                colIdx >= count.get(JAVA_LONG, 0)) {
                return null;
            }
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_chunk_get_vector(dc, colIdx, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static long duckdb_data_chunk_get_size(ByteBuffer chunk) throws SQLException {
        MemorySegment dc = Ffm.ptrNonNull(chunk, "chunk");
        long[] scalar = SCALAR_INPUT_ROW_COUNT.get();
        if (scalar != null && scalar[0] == dc.address()) {
            return scalar[1];
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_chunk_get_size(dc, out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static void duckdb_data_chunk_set_size(ByteBuffer chunk, long size) throws SQLException {
        MemorySegment dc = Ffm.ptrNonNull(chunk, "chunk");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment count = Ffm.outLong(a);
            if (Capi.duckdb_v2_data_chunk_get_vector_count(dc, count, Ffm.NULL) != Ffm.ERROR_NONE) {
                return;
            }
            MemorySegment vec = Ffm.outPtr(a);
            for (long i = 0; i < count.get(JAVA_LONG, 0); i++) {
                if (Capi.duckdb_v2_data_chunk_get_vector(dc, i, vec, Ffm.NULL) != Ffm.ERROR_NONE) {
                    return;
                }
                Capi.duckdb_v2_vector_set_size(vec.get(ADDRESS, 0), size, Ffm.NULL);
            }
        }
        long[] scalar = SCALAR_INPUT_ROW_COUNT.get();
        if (scalar != null && scalar[0] == dc.address()) {
            scalar[1] = size;
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The results that are read by chunks
    // ---------------------------------------------------------------------------------------------------------

    /** A result that is read by chunks, with the error of the last fetch (as of the C API v1 result). */
    private static final class ChunkedResult {
        final ByteBuffer result;
        final String[] names;
        final int[] types;
        String error;

        ChunkedResult(ByteBuffer result, String[] names, int[] types) {
            this.result = result;
            this.names = names;
            this.types = types;
        }
    }

    // The results by the addresses of their tokens
    private static final ConcurrentHashMap<Long, ChunkedResult> RESULTS = new ConcurrentHashMap<>();

    /** Takes the ownership of the result, returns the reference of it. */
    static ByteBuffer createChunkedResult(ByteBuffer result) throws SQLException {
        ByteBuffer schema = null;
        try {
            schema = FfmV2.duckdb_v2_result_get_schema(result);
            byte[][] nameBytes = FfmV2.duckdb_v2_schema_get_field_names(schema);
            String[] names = new String[nameBytes.length];
            for (int i = 0; i < names.length; i++) {
                names[i] = new String(nameBytes[i], StandardCharsets.UTF_8);
            }
            int[] types = FfmV2.duckdb_v2_schema_get_field_type_ids(schema);
            ByteBuffer token = Ffm.handle(Arena.global().allocate(8).address());
            RESULTS.put(MemorySegment.ofBuffer(token).address(), new ChunkedResult(result, names, types));
            return token;
        } catch (SQLException | RuntimeException e) {
            FfmV2.duckdb_v2_result_destroy(result);
            throw e;
        } finally {
            if (schema != null) {
                FfmV2.duckdb_v2_schema_destroy(schema);
            }
        }
    }

    private static ChunkedResult result(ByteBuffer ref) throws SQLException {
        ChunkedResult res = RESULTS.get(Ffm.ptrNonNull(ref, "result").address());
        if (res == null) {
            throw new SQLException("Invalid result");
        }
        return res;
    }

    static void duckdb_destroy_result(ByteBuffer result) throws SQLException {
        ChunkedResult res = RESULTS.remove(Ffm.ptrNonNull(result, "result").address());
        if (res != null) {
            FfmV2.duckdb_v2_result_destroy(res.result);
        }
    }

    static ByteBuffer duckdb_fetch_chunk(ByteBuffer result) throws SQLException {
        ChunkedResult res = result(result);
        try {
            return FfmV2.duckdb_v2_result_fetch_chunk(res.result);
        } catch (SQLException e) {
            // the error is set on the result so duckdb_result_error can retrieve it
            res.error = e.getMessage();
            return null;
        }
    }

    static byte[] duckdb_column_name(ByteBuffer result, long col) throws SQLException {
        ChunkedResult res = result(result);
        if (col < 0 || col >= res.names.length) {
            return null;
        }
        return res.names[(int) col].getBytes(StandardCharsets.UTF_8);
    }

    static int duckdb_column_type(ByteBuffer result, long col) throws SQLException {
        ChunkedResult res = result(result);
        if (col < 0 || col >= res.types.length) {
            return FfmTypes.T_INVALID;
        }
        return res.types[(int) col];
    }

    static long duckdb_column_count(ByteBuffer result) throws SQLException {
        return result(result).names.length;
    }

    static byte[] duckdb_result_error(ByteBuffer result) throws SQLException {
        ChunkedResult res = result(result);
        return res.error == null ? null : res.error.getBytes(StandardCharsets.UTF_8);
    }
}
