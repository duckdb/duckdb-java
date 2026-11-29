package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;

/**
 * The support of the bindings that call the C API of the native library directly with the Foreign Function and Memory
 * API, without JNI. The handles of the C API are passed around as direct byte buffers that hold the pointer
 * (the same as the JNI bindings do), the buffers have no content.
 */
final class Ffm {
    private Ffm() {
    }

    static final Linker LINKER = Linker.nativeLinker();
    static final MemorySegment NULL = MemorySegment.NULL;
    static final int ERROR_NONE = 0;
    // DUCKDB_V2_ERROR_RUNTIME_INTERRUPT
    private static final int ERROR_INTERRUPT = 8003;

    private static volatile SymbolLookup lookup;

    /** Sets the library whose symbols are called, see {@link DuckDBLibrary}. */
    static void setLookup(SymbolLookup lookup) {
        Ffm.lookup = lookup;
    }

    /** The downcall of the function of the library. */
    static MethodHandle downcall(String name, FunctionDescriptor descriptor) {
        SymbolLookup l = lookup;
        if (l == null) {
            throw new IllegalStateException("The native library is not loaded");
        }
        MemorySegment symbol =
            l.find(name).orElseThrow(() -> new UnsatisfiedLinkError("The native library has no function " + name));
        return LINKER.downcallHandle(symbol, descriptor);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Handles
    // ---------------------------------------------------------------------------------------------------------

    /** The pointer of a handle buffer, NULL for null. */
    static MemorySegment ptr(ByteBuffer handle) {
        if (handle == null) {
            return NULL;
        }
        return MemorySegment.ofBuffer(handle);
    }

    /** The pointer of a handle buffer that must not be null. */
    static MemorySegment ptrNonNull(ByteBuffer handle, String what) throws SQLException {
        if (handle == null) {
            throw new SQLException("Invalid " + what + " buffer");
        }
        MemorySegment res = MemorySegment.ofBuffer(handle);
        if (res.address() == 0) {
            throw new SQLException("Invalid " + what);
        }
        return res;
    }

    /** The handle buffer of the pointer, null for NULL. */
    static ByteBuffer handle(MemorySegment pointer) {
        if (pointer.address() == 0) {
            return null;
        }
        return MemorySegment.ofAddress(pointer.address()).reinterpret(0).asByteBuffer();
    }

    /** The handle buffer of the address, null for 0. */
    static ByteBuffer handle(long address) {
        if (address == 0) {
            return null;
        }
        return MemorySegment.ofAddress(address).reinterpret(0).asByteBuffer();
    }

    /** The buffer of the native memory of the specified size, in the native byte order. */
    static ByteBuffer data(MemorySegment pointer, long size) {
        if (pointer.address() == 0) {
            return null;
        }
        return MemorySegment.ofAddress(pointer.address())
            .reinterpret(size)
            .asByteBuffer()
            .order(ByteOrder.nativeOrder());
    }

    // ---------------------------------------------------------------------------------------------------------
    // Memory
    // ---------------------------------------------------------------------------------------------------------

    /** The out parameter that holds a pointer, it is set to NULL. */
    static MemorySegment outPtr(Arena arena) {
        return arena.allocate(ADDRESS);
    }

    static MemorySegment outLong(Arena arena) {
        return arena.allocate(JAVA_LONG);
    }

    static MemorySegment outInt(Arena arena) {
        return arena.allocate(JAVA_INT);
    }

    /** Copies the bytes to the native memory, a zero length array is passed as NULL. */
    static MemorySegment bytes(Arena arena, byte[] value) {
        if (value == null || value.length == 0) {
            return NULL;
        }
        MemorySegment res = arena.allocate(value.length);
        MemorySegment.copy(value, 0, res, JAVA_BYTE, 0, value.length);
        return res;
    }

    static long len(byte[] value) {
        return value == null ? 0 : value.length;
    }

    /** The bytes of the native memory. */
    static byte[] toBytes(MemorySegment pointer, long length) {
        if (length == 0 || pointer.address() == 0) {
            return new byte[0];
        }
        return MemorySegment.ofAddress(pointer.address()).reinterpret(length).toArray(JAVA_BYTE);
    }

    static String toString(MemorySegment pointer, long length) {
        return new String(toBytes(pointer, length), StandardCharsets.UTF_8);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Errors
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Throws the exception if the C API call has failed. The error info is read from the slot and is destroyed. The
     * call is expected to be made with the pointer of the slot, that is an out parameter.
     */
    static void check(int state, MemorySegment errSlot) throws SQLException {
        if (state == ERROR_NONE) {
            return;
        }
        throw error(state, errSlot);
    }

    static SQLException error(int state, MemorySegment errSlot) {
        MemorySegment info = errSlot.get(ADDRESS, 0);
        if (info.address() == 0) {
            return new SQLException("Unknown error, code: " + state);
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment code = outInt(arena);
            int errorCode = state;
            if (Capi.duckdb_v2_error_info_get_code(info, code) == ERROR_NONE) {
                errorCode = code.get(JAVA_INT, 0);
            }
            MemorySegment text = outPtr(arena);
            MemorySegment textLen = outLong(arena);
            String message = "Unknown error, code: " + errorCode;
            if (Capi.duckdb_v2_error_info_get_text(info, text, textLen) == ERROR_NONE) {
                message = toString(text.get(ADDRESS, 0), textLen.get(JAVA_LONG, 0));
            }
            return errorCode == ERROR_INTERRUPT ? new SQLTimeoutException(message) : new SQLException(message);
        } finally {
            try (Arena arena = Arena.ofConfined()) {
                MemorySegment holder = arena.allocate(ADDRESS);
                holder.set(ADDRESS, 0, info);
                Capi.duckdb_v2_error_info_destroy(holder);
            }
        }
    }

    /** The code and the message without the type of an error of the C API, the error info is destroyed. */
    static final class RawError {
        final int code;
        final String message;

        RawError(int code, String message) {
            this.code = code;
            this.message = message;
        }
    }

    static RawError rawError(int state, MemorySegment errSlot) {
        MemorySegment info = errSlot.get(ADDRESS, 0);
        if (info.address() == 0) {
            return new RawError(state, "Unknown error, code: " + state);
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment code = outInt(arena);
            int errorCode = state;
            if (Capi.duckdb_v2_error_info_get_code(info, code) == ERROR_NONE) {
                errorCode = code.get(JAVA_INT, 0);
            }
            MemorySegment text = outPtr(arena);
            MemorySegment textLen = outLong(arena);
            String message = "Unknown error, code: " + errorCode;
            if (Capi.duckdb_v2_error_info_get_raw_text(info, text, textLen) == ERROR_NONE) {
                message = toString(text.get(ADDRESS, 0), textLen.get(JAVA_LONG, 0));
            }
            return new RawError(errorCode, message);
        } finally {
            try (Arena arena = Arena.ofConfined()) {
                MemorySegment holder = arena.allocate(ADDRESS);
                holder.set(ADDRESS, 0, info);
                Capi.duckdb_v2_error_info_destroy(holder);
            }
        }
    }

    /** The buffer itself, it must be not null. */
    static ByteBuffer ptrNonNullBuffer(ByteBuffer buffer, String what) throws SQLException {
        if (buffer == null) {
            throw new SQLException("Invalid " + what + " buffer");
        }
        return buffer;
    }

    /** Throws the exception as it is, whether it is checked or not. */
    @SuppressWarnings("unchecked")
    static <T extends Throwable> RuntimeException sneaky(Throwable t) throws T {
        throw(T) t;
    }
}
