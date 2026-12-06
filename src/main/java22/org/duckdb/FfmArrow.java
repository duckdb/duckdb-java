package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The Arrow streams. An Arrow stream is a C structure with callbacks (the Arrow C stream interface), the streams that
 * are exported to the consumers and the callbacks of the table functions that scan a registered stream and the rows of
 * an exported result are the upcalls of the functions of this class.
 *
 * The rows of a result that is exported are not collected: the chunks of the result are passed to the scan as they
 * are, and a result that is streamed is read when the Arrow stream is read.
 */
final class FfmArrow {
    private FfmArrow() {
    }

    private static final int EIO = 5;
    private static final int EINVAL = 22;
    private static final int ERROR_INPUT_INVALID = 2001;
    private static final int KIND_POSITIONAL_ONLY = 0;
    private static final int TYPE_ID_BIGINT = 14;
    private static final long ARROW_SCAN_BATCH_SIZE = 2048;

    // struct ArrowArrayStream { get_schema, get_next, get_last_error, release, private_data }
    private static final long STREAM_SIZE = 40;
    private static final long STREAM_GET_SCHEMA = 0;
    private static final long STREAM_GET_NEXT = 8;
    private static final long STREAM_GET_LAST_ERROR = 16;
    private static final long STREAM_RELEASE = 24;
    private static final long STREAM_PRIVATE_DATA = 32;
    // struct ArrowSchema, the release callback is at the offset 56, struct ArrowArray, it is at the offset 64
    private static final long SCHEMA_SIZE = 72;
    private static final long SCHEMA_RELEASE = 56;
    private static final long ARRAY_SIZE = 80;
    private static final long ARRAY_RELEASE = 64;

    // The calls of the function pointers of the streams
    private static final MethodHandle CALL_GET_SCHEMA =
        Ffm.LINKER.downcallHandle(FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
    private static final MethodHandle CALL_GET_NEXT =
        Ffm.LINKER.downcallHandle(FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
    private static final MethodHandle CALL_GET_LAST_ERROR =
        Ffm.LINKER.downcallHandle(FunctionDescriptor.of(ADDRESS, ADDRESS));
    private static final MethodHandle CALL_RELEASE = Ffm.LINKER.downcallHandle(FunctionDescriptor.ofVoid(ADDRESS));

    private static MemorySegment fn(MemorySegment struct, long offset) {
        return struct.get(ADDRESS, offset);
    }

    private static int callGetSchema(MemorySegment stream, MemorySegment out) {
        try {
            return (int) CALL_GET_SCHEMA.invokeExact(fn(stream, STREAM_GET_SCHEMA), stream, out);
        } catch (Throwable t) {
            throw Ffm.sneaky(t);
        }
    }

    private static int callGetNext(MemorySegment stream, MemorySegment out) {
        try {
            return (int) CALL_GET_NEXT.invokeExact(fn(stream, STREAM_GET_NEXT), stream, out);
        } catch (Throwable t) {
            throw Ffm.sneaky(t);
        }
    }

    private static String callGetLastError(MemorySegment stream) {
        try {
            MemorySegment error =
                (MemorySegment) CALL_GET_LAST_ERROR.invokeExact(fn(stream, STREAM_GET_LAST_ERROR), stream);
            if (error.address() == 0) {
                return null;
            }
            return MemorySegment.ofAddress(error.address()).reinterpret(Long.MAX_VALUE).getString(0);
        } catch (Throwable t) {
            throw Ffm.sneaky(t);
        }
    }

    private static void callRelease(MemorySegment struct, long releaseOffset) {
        MemorySegment release = fn(struct, releaseOffset);
        if (release.address() == 0) {
            return;
        }
        try {
            CALL_RELEASE.invokeExact(release, struct);
        } catch (Throwable t) {
            throw Ffm.sneaky(t);
        }
    }

    private static boolean released(MemorySegment struct, long releaseOffset) {
        return fn(struct, releaseOffset).address() == 0;
    }

    private static MemorySegment stub(String name, FunctionDescriptor descriptor, MethodType type) {
        try {
            MethodHandle target = MethodHandles.lookup().findStatic(FfmArrow.class, name, type);
            return Ffm.LINKER.upcallStub(target, descriptor, Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static void destroy(MemorySegment handle, java.util.function.Consumer<MemorySegment> destroy) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, handle);
            destroy.accept(holder);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The rows of the exported results
    // ---------------------------------------------------------------------------------------------------------

    /**
     * The rows of a query result that are not read yet: the chunks that are fetched already, and the result that the
     * next chunks are fetched from (when the result is streamed). The rows are read once, by the scan of the Arrow
     * export. The source is shared by its registration, by the stream that is exported and by the scans, it is
     * destroyed when the last of them releases it.
     */
    private static final class ResultSource {
        final List<byte[]> names = new ArrayList<>();
        // the copies of the types of the columns
        final List<MemorySegment> types = new ArrayList<>();
        final ArrayDeque<MemorySegment> chunks = new ArrayDeque<>();
        MemorySegment result = Ffm.NULL;
        boolean closed;
        private int references = 1;

        /** Releases the rows that are not read. */
        synchronized void close() {
            closed = true;
            for (MemorySegment chunk : chunks) {
                destroy(chunk, Capi::duckdb_v2_data_chunk_destroy);
            }
            chunks.clear();
            if (result.address() != 0) {
                destroy(result, Capi::duckdb_v2_result_destroy);
                result = Ffm.NULL;
            }
        }

        synchronized void retain() {
            references++;
        }

        synchronized void release() {
            if (--references > 0) {
                return;
            }
            close();
            for (MemorySegment type : types) {
                destroy(type, Capi::duckdb_v2_logical_type_destroy);
            }
            types.clear();
        }
    }

    private static final ConcurrentHashMap<Long, ResultSource> RESULT_SOURCES = new ConcurrentHashMap<>();

    /**
     * Registers the rows of a result as a source for the Arrow export, returns the id of the source. The source takes
     * the ownership of the chunks and of the result (that can be null) when the call succeeds, the schema is borrowed.
     */
    static long duckdb_v2_arrow_register_result(ByteBuffer schema, ByteBuffer[] chunks, ByteBuffer result)
        throws SQLException {
        MemorySegment schemaPtr = Ffm.ptrNonNull(schema, "schema");
        ResultSource source = new ResultSource();
        boolean ok = false;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment count = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_schema_get_count(schemaPtr, count, err), err);
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment type = Ffm.outPtr(a);
            MemorySegment copy = Ffm.outPtr(a);
            for (long i = 0; i < count.get(JAVA_LONG, 0); i++) {
                Ffm.check(Capi.duckdb_v2_schema_get_field(schemaPtr, i, name, nameLen, type, err), err);
                Ffm.check(Capi.duckdb_v2_logical_type_copy(type.get(ADDRESS, 0), copy, err), err);
                source.names.add(Ffm.toBytes(name.get(ADDRESS, 0), nameLen.get(JAVA_LONG, 0)));
                source.types.add(copy.get(ADDRESS, 0));
            }
            List<MemorySegment> chunkPtrs = new ArrayList<>();
            if (chunks != null) {
                for (ByteBuffer chunk : chunks) {
                    chunkPtrs.add(Ffm.ptrNonNull(chunk, "data chunk"));
                }
            }
            // nothing can fail from here on, the ownership of the rows is taken
            source.chunks.addAll(chunkPtrs);
            if (result != null) {
                source.result = MemorySegment.ofBuffer(result);
            }
            ok = true;
        } finally {
            if (!ok) {
                source.release();
            }
        }
        long id = NEXT_ID.getAndIncrement();
        RESULT_SOURCES.put(id, source);
        return id;
    }

    /** Releases the registered rows of a result, if they are not owned by an exported stream. */
    static void duckdb_v2_arrow_release_result(long id) throws SQLException {
        ResultSource source = RESULT_SOURCES.remove(id);
        if (source != null) {
            source.close();
            source.release();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The exported streams
    // ---------------------------------------------------------------------------------------------------------

    private static final class Exported {
        final Arena arena = Arena.ofShared();
        // the stream that is handed out
        final MemorySegment stream = arena.allocate(STREAM_SIZE, 8);
        // the stream of the Arrow result
        final MemorySegment inner = arena.allocate(STREAM_SIZE, 8);
        ByteBuffer statement;
        // the rows of the result that the statement scans
        ResultSource source;
        ByteBuffer connection;
        ByteBuffer helper;
        MemorySegment connectionKey;
        MemorySegment lastError = Ffm.NULL;
        boolean closed;
        long id;

        synchronized void close() {
            closed = true;
            if (!released(inner, STREAM_RELEASE)) {
                callRelease(inner, STREAM_RELEASE);
                inner.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
            }
            try {
                if (statement != null) {
                    FfmV2.duckdb_v2_sql_statement_destroy(statement);
                    statement = null;
                }
                if (source != null) {
                    // the result that is streamed belongs to the connection that is being closed
                    source.close();
                    source.release();
                    source = null;
                }
                if (helper != null) {
                    FfmV2.duckdb_v2_connection_destroy(helper);
                    helper = null;
                }
            } catch (SQLException e) {
                // nothing else can be done
            }
        }

        synchronized void setLastError(String message) {
            byte[] bytes = (message + "\0").getBytes(StandardCharsets.UTF_8);
            lastError = arena.allocate(bytes.length);
            MemorySegment.copy(bytes, 0, lastError, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, bytes.length);
        }
    }

    private static final ConcurrentHashMap<Long, Exported> EXPORTED = new ConcurrentHashMap<>();
    private static final AtomicLong NEXT_ID = new AtomicLong(1);
    private static final Object REGISTRY_LOCK = new Object();
    // the exported streams by the address of the connection that they are closed with
    private static final ConcurrentHashMap<Long, List<Exported>> BY_CONNECTION = new ConcurrentHashMap<>();

    private static final MemorySegment EXPORT_GET_SCHEMA =
        stub("exportGetSchema", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS),
             MethodType.methodType(int.class, MemorySegment.class, MemorySegment.class));
    private static final MemorySegment EXPORT_GET_NEXT =
        stub("exportGetNext", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS),
             MethodType.methodType(int.class, MemorySegment.class, MemorySegment.class));
    private static final MemorySegment EXPORT_GET_LAST_ERROR =
        stub("exportGetLastError", FunctionDescriptor.of(ADDRESS, ADDRESS),
             MethodType.methodType(MemorySegment.class, MemorySegment.class));
    private static final MemorySegment EXPORT_RELEASE = stub("exportRelease", FunctionDescriptor.ofVoid(ADDRESS),
                                                             MethodType.methodType(void.class, MemorySegment.class));

    private static Exported exported(MemorySegment stream) {
        MemorySegment s = stream.reinterpret(STREAM_SIZE);
        return EXPORTED.get(s.get(JAVA_LONG, STREAM_PRIVATE_DATA));
    }

    private static int forward(Exported self, boolean schema, MemorySegment out) {
        synchronized (self) {
            if (self.closed || released(self.inner, STREAM_RELEASE)) {
                self.setLastError("Connection Error: Connection was closed");
                return EIO;
            }
            int res = schema ? callGetSchema(self.inner, out) : callGetNext(self.inner, out);
            if (res != 0) {
                String error = callGetLastError(self.inner);
                self.setLastError(error != null ? error : "unable to read the result");
            }
            return res;
        }
    }

    @SuppressWarnings("unused")
    private static int exportGetSchema(MemorySegment stream, MemorySegment out) {
        try {
            MemorySegment s = stream.reinterpret(STREAM_SIZE);
            if (released(s, STREAM_RELEASE)) {
                return EINVAL;
            }
            Exported self = exported(stream);
            out.reinterpret(SCHEMA_SIZE).set(ADDRESS, SCHEMA_RELEASE, Ffm.NULL);
            return forward(self, true, out);
        } catch (Throwable t) {
            return EIO;
        }
    }

    @SuppressWarnings("unused")
    private static int exportGetNext(MemorySegment stream, MemorySegment out) {
        try {
            MemorySegment s = stream.reinterpret(STREAM_SIZE);
            if (released(s, STREAM_RELEASE)) {
                return EINVAL;
            }
            Exported self = exported(stream);
            out.reinterpret(ARRAY_SIZE).set(ADDRESS, ARRAY_RELEASE, Ffm.NULL);
            return forward(self, false, out);
        } catch (Throwable t) {
            return EIO;
        }
    }

    @SuppressWarnings("unused")
    private static MemorySegment exportGetLastError(MemorySegment stream) {
        try {
            MemorySegment s = stream.reinterpret(STREAM_SIZE);
            if (released(s, STREAM_RELEASE)) {
                return Ffm.NULL;
            }
            Exported self = exported(stream);
            synchronized (self) {
                return self.lastError;
            }
        } catch (Throwable t) {
            return Ffm.NULL;
        }
    }

    @SuppressWarnings("unused")
    private static void exportRelease(MemorySegment stream) {
        try {
            MemorySegment s = stream.reinterpret(STREAM_SIZE);
            if (released(s, STREAM_RELEASE)) {
                return;
            }
            Exported self = exported(stream);
            s.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
            EXPORTED.remove(self.id);
            synchronized (REGISTRY_LOCK) {
                List<Exported> streams = BY_CONNECTION.get(self.connectionKey.address());
                if (streams != null) {
                    streams.remove(self);
                    if (streams.isEmpty()) {
                        BY_CONNECTION.remove(self.connectionKey.address());
                    }
                }
            }
            self.close();
            // the memory of the stream is released with its arena
            self.arena.close();
        } catch (Throwable t) {
            // the callback must not throw
        }
    }

    /**
     * Executes the statement (that scans the registered rows of a result) on the helper connection with the Arrow
     * result format and returns the address of the stream of the result. The stream takes the ownership of the helper
     * connection, of the statement and of the registered rows when the call succeeds, conn is the connection that the
     * stream is closed with.
     */
    static long duckdb_v2_arrow_export_stream(ByteBuffer conn, ByteBuffer helper, ByteBuffer statement, long sourceId,
                                              long batchSize) throws SQLException {
        MemorySegment connPtr = Ffm.ptrNonNull(conn, "connection");
        ResultSource source = RESULT_SOURCES.get(sourceId);
        if (source == null) {
            throw new SQLException("Invalid Arrow export arguments");
        }
        Exported exported = new Exported();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment result = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_statement_execute_arrow(Ffm.ptrNonNull(helper, "connection"),
                                                             Ffm.ptrNonNull(statement, "statement"), Ffm.NULL, Ffm.NULL,
                                                             Ffm.NULL, 0, batchSize, result, err),
                      err);
            int state = Capi.duckdb_v2_arrow_result_to_arrow_c_stream(result, exported.inner, err);
            if (state != Ffm.ERROR_NONE) {
                MemorySegment handle = result.get(ADDRESS, 0);
                if (handle.address() != 0) {
                    Capi.duckdb_v2_arrow_result_destroy(result);
                }
                exported.arena.close();
                throw Ffm.error(state, err);
            }
        } catch (SQLException | RuntimeException e) {
            exported.arena.close();
            throw e;
        }
        // the rows are owned by the stream from here on
        RESULT_SOURCES.remove(sourceId);
        exported.statement = statement;
        exported.source = source;
        exported.helper = helper;
        exported.connection = conn;
        exported.connectionKey = connPtr;
        exported.id = NEXT_ID.getAndIncrement();
        exported.stream.set(ADDRESS, STREAM_GET_SCHEMA, EXPORT_GET_SCHEMA);
        exported.stream.set(ADDRESS, STREAM_GET_NEXT, EXPORT_GET_NEXT);
        exported.stream.set(ADDRESS, STREAM_GET_LAST_ERROR, EXPORT_GET_LAST_ERROR);
        exported.stream.set(ADDRESS, STREAM_RELEASE, EXPORT_RELEASE);
        exported.stream.set(JAVA_LONG, STREAM_PRIVATE_DATA, exported.id);
        EXPORTED.put(exported.id, exported);
        synchronized (REGISTRY_LOCK) {
            BY_CONNECTION.computeIfAbsent(connPtr.address(), k -> new ArrayList<>()).add(exported);
        }
        return exported.stream.address();
    }

    // ---------------------------------------------------------------------------------------------------------
    // The registered streams
    // ---------------------------------------------------------------------------------------------------------

    /** A stream of Java that is registered with a connection, it is scanned by the table function. */
    private static final class Registered {
        final Arena arena = Arena.ofShared();
        final MemorySegment stream = arena.allocate(STREAM_SIZE, 8);
        long id;
        long connection;
        boolean closed;

        synchronized void release() {
            if (!closed) {
                closed = true;
                if (!released(stream, STREAM_RELEASE)) {
                    callRelease(stream, STREAM_RELEASE);
                    stream.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
                }
                arena.close();
            }
        }

        // Moves the stream into the destination struct, returns false if it is released already
        synchronized boolean take(MemorySegment destination) {
            if (closed || released(stream, STREAM_RELEASE)) {
                return false;
            }
            MemorySegment.copy(stream, 0, destination, 0, STREAM_SIZE);
            stream.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
            return true;
        }
    }

    private static final ConcurrentHashMap<Long, Registered> REGISTERED = new ConcurrentHashMap<>();

    /** The bind data of the scan: the registered stream. */
    private static final class ScanBind {
        final Registered state;

        ScanBind(Registered state) {
            this.state = state;
        }
    }

    /** The global state of the scan, the stream is released when it is destroyed. */
    private static final class ScanGlobal implements AutoCloseable {
        final Arena arena = Arena.ofShared();
        final MemorySegment taken = arena.allocate(STREAM_SIZE, 8);
        MemorySegment importer = Ffm.NULL;
        boolean finished;

        @Override
        public void close() {
            if (!released(taken, STREAM_RELEASE)) {
                callRelease(taken, STREAM_RELEASE);
                taken.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
            }
            if (importer.address() != 0) {
                try (Arena a = Arena.ofConfined()) {
                    MemorySegment holder = a.allocate(ADDRESS);
                    holder.set(ADDRESS, 0, importer);
                    Capi.duckdb_v2_arrow_importer_destroy(holder);
                }
                importer = Ffm.NULL;
            }
            arena.close();
        }
    }

    private static final MemorySegment SCAN_BIND_STUB =
        stub("scanBind", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class,
                                   MemorySegment.class));
    private static final MemorySegment SCAN_INIT_STUB =
        stub("scanInitGlobal", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));
    private static final MemorySegment SCAN_EXEC_STUB =
        stub("scanExec", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static String streamError(MemorySegment stream, String fallback) {
        String error = callGetLastError(stream);
        return error != null ? error : fallback;
    }

    // Resolves the schema into an importer, the schema is released
    private static MemorySegment createImporter(MemorySegment context, MemorySegment schema, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment importer = Ffm.outPtr(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_arrow_importer_create(context, schema, ARROW_SCAN_BATCH_SIZE, importer, callErr);
            callRelease(schema, SCHEMA_RELEASE);
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return Ffm.NULL;
            }
            return importer.get(ADDRESS, 0);
        }
    }

    @SuppressWarnings("unused")
    private static void scanBind(MemorySegment info, MemorySegment result, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment value = Ffm.outPtr(a);
            MemorySegment id = Ffm.outLong(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_function_bind_get_arg_value(info, 0, value, callErr);
            if (state == Ffm.ERROR_NONE) {
                state = Capi.duckdb_v2_value_get_bigint(value.get(ADDRESS, 0), id, callErr);
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, value.get(ADDRESS, 0));
                Capi.duckdb_v2_value_destroy(holder);
            }
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return;
            }
            Registered registered = REGISTERED.get(id.get(JAVA_LONG, 0));
            if (registered == null) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "This stream has been released");
                return;
            }
            MemorySegment schema = a.allocate(SCHEMA_SIZE, 8);
            synchronized (registered) {
                if (registered.closed || released(registered.stream, STREAM_RELEASE)) {
                    FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "This stream has been released");
                    return;
                }
                if (callGetSchema(registered.stream, schema) != 0) {
                    FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID,
                                                  streamError(registered.stream, "unable to read the schema"));
                    return;
                }
            }
            MemorySegment importer = createImporter(context, schema, err);
            if (importer.address() == 0) {
                return;
            }
            MemorySegment resolved = Ffm.outPtr(a);
            try {
                state = Capi.duckdb_v2_arrow_importer_get_schema(importer, resolved, callErr);
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, importer);
                Capi.duckdb_v2_arrow_importer_destroy(holder);
            }
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return;
            }
            MemorySegment resolvedSchema = resolved.get(ADDRESS, 0);
            try {
                MemorySegment count = Ffm.outLong(a);
                Capi.duckdb_v2_schema_get_count(resolvedSchema, count, Ffm.NULL);
                if (count.get(JAVA_LONG, 0) == 0) {
                    FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID,
                                                  "Provided table/dataframe must have at least one column");
                    return;
                }
                for (long i = 0; i < count.get(JAVA_LONG, 0); i++) {
                    MemorySegment name = Ffm.outPtr(a);
                    MemorySegment nameLen = Ffm.outLong(a);
                    MemorySegment type = Ffm.outPtr(a);
                    state = Capi.duckdb_v2_schema_get_field(resolvedSchema, i, name, nameLen, type, callErr);
                    if (state == Ffm.ERROR_NONE) {
                        state = Capi.duckdb_v2_table_function_bind_add_result_column(
                            result, name.get(ADDRESS, 0), nameLen.get(JAVA_LONG, 0), type.get(ADDRESS, 0), callErr);
                    }
                    if (state != Ffm.ERROR_NONE) {
                        Ffm.RawError error = Ffm.rawError(state, callErr);
                        FfmFunctions.setCallbackError(err, error.code, error.message);
                        return;
                    }
                }
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, resolvedSchema);
                Capi.duckdb_v2_schema_destroy(holder);
            }
            state = Capi.duckdb_v2_function_bind_set_bind_data(info, FfmFunctions.opaque(a, new ScanBind(registered)),
                                                               callErr);
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
            }
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        }
    }

    @SuppressWarnings("unused")
    private static void scanInitGlobal(MemorySegment info, MemorySegment context, MemorySegment err) {
        ScanGlobal global = new ScanGlobal();
        boolean ok = false;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment bind = Ffm.outPtr(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_init_global_get_bind_data(info, bind, callErr);
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return;
            }
            Object bindData = FfmFunctions.objectOf(bind.get(ADDRESS, 0));
            if (!(bindData instanceof ScanBind)) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "Invalid bind data");
                return;
            }
            // only the stream of the first scan can be read
            if (!((ScanBind) bindData).state.take(global.taken)) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "This stream has been released");
                return;
            }
            MemorySegment schema = a.allocate(SCHEMA_SIZE, 8);
            if (callGetSchema(global.taken, schema) != 0) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID,
                                              streamError(global.taken, "unable to read the schema"));
                return;
            }
            global.importer = createImporter(context, schema, err);
            if (global.importer.address() == 0) {
                return;
            }
            Capi.duckdb_v2_data_source_init_global_set_max_threads(info, 1, Ffm.NULL);
            state =
                Capi.duckdb_v2_data_source_init_global_set_global_state(info, FfmFunctions.opaque(a, global), callErr);
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return;
            }
            ok = true;
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        } finally {
            if (!ok) {
                global.close();
            }
        }
    }

    @SuppressWarnings("unused")
    private static void scanExec(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment globalPtr = Ffm.outPtr(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_exec_get_global_state(info, globalPtr, callErr);
            if (state != Ffm.ERROR_NONE) {
                Ffm.RawError error = Ffm.rawError(state, callErr);
                FfmFunctions.setCallbackError(err, error.code, error.message);
                return;
            }
            Object globalObject = FfmFunctions.objectOf(globalPtr.get(ADDRESS, 0));
            if (!(globalObject instanceof ScanGlobal)) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "Invalid global state");
                return;
            }
            ScanGlobal global = (ScanGlobal) globalObject;
            MemorySegment chunk = Ffm.outPtr(a);
            MemorySegment array = a.allocate(ARRAY_SIZE, 8);
            while (true) {
                state = Capi.duckdb_v2_arrow_importer_next_chunk(global.importer, chunk, callErr);
                if (state != Ffm.ERROR_NONE) {
                    Ffm.RawError error = Ffm.rawError(state, callErr);
                    FfmFunctions.setCallbackError(err, error.code, error.message);
                    return;
                }
                if (chunk.get(ADDRESS, 0).address() != 0) {
                    break;
                }
                if (global.finished) {
                    // an empty output chunk is the end of the scan
                    return;
                }
                array.fill((byte) 0);
                if (callGetNext(global.taken, array) != 0) {
                    FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID,
                                                  streamError(global.taken, "unable to read the stream"));
                    return;
                }
                boolean end = released(array, ARRAY_RELEASE);
                if (end) {
                    global.finished = true;
                }
                state =
                    Capi.duckdb_v2_arrow_importer_append(global.importer, end ? Ffm.NULL : array, true, end, callErr);
                if (state != Ffm.ERROR_NONE) {
                    if (!end && !released(array, ARRAY_RELEASE)) {
                        callRelease(array, ARRAY_RELEASE);
                    }
                    Ffm.RawError error = Ffm.rawError(state, callErr);
                    FfmFunctions.setCallbackError(err, error.code, error.message);
                    return;
                }
            }
            MemorySegment imported = chunk.get(ADDRESS, 0);
            try {
                MemorySegment output = Ffm.outPtr(a);
                state = Capi.duckdb_v2_data_source_exec_get_output_chunk(info, output, callErr);
                if (state != Ffm.ERROR_NONE) {
                    Ffm.RawError error = Ffm.rawError(state, callErr);
                    FfmFunctions.setCallbackError(err, error.code, error.message);
                    return;
                }
                MemorySegment columns = Ffm.outLong(a);
                MemorySegment rows = Ffm.outLong(a);
                Capi.duckdb_v2_data_chunk_get_vector_count(imported, columns, Ffm.NULL);
                Capi.duckdb_v2_data_chunk_get_size(imported, rows, Ffm.NULL);
                MemorySegment target = Ffm.outPtr(a);
                MemorySegment source = Ffm.outPtr(a);
                for (long i = 0; i < columns.get(JAVA_LONG, 0); i++) {
                    state = Capi.duckdb_v2_data_chunk_get_vector(output.get(ADDRESS, 0), i, target, callErr);
                    if (state == Ffm.ERROR_NONE) {
                        state = Capi.duckdb_v2_data_chunk_get_vector(imported, i, source, callErr);
                    }
                    if (state == Ffm.ERROR_NONE) {
                        state =
                            Capi.duckdb_v2_vector_reference(target.get(ADDRESS, 0), source.get(ADDRESS, 0), callErr);
                    }
                    if (state == Ffm.ERROR_NONE) {
                        state = Capi.duckdb_v2_vector_set_size(target.get(ADDRESS, 0), rows.get(JAVA_LONG, 0), callErr);
                    }
                    if (state != Ffm.ERROR_NONE) {
                        Ffm.RawError error = Ffm.rawError(state, callErr);
                        FfmFunctions.setCallbackError(err, error.code, error.message);
                        return;
                    }
                }
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, imported);
                Capi.duckdb_v2_data_chunk_destroy(holder);
            }
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Result scan: the rows of a query result are scanned by the table function that the statement of the Arrow
    // export selects from
    // ---------------------------------------------------------------------------------------------------------

    /** The bind data of the result scan, it shares the rows of the result. */
    private static final class ResultScanBind implements AutoCloseable {
        final ResultSource source;

        ResultScanBind(ResultSource source) {
            this.source = source;
        }

        @Override
        public void close() {
            source.release();
        }
    }

    private static final MemorySegment RESULT_SCAN_BIND_STUB =
        stub("resultScanBind", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class,
                                   MemorySegment.class));
    private static final MemorySegment RESULT_SCAN_INIT_STUB =
        stub("resultScanInitGlobal", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));
    private static final MemorySegment RESULT_SCAN_EXEC_STUB =
        stub("resultScanExec", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static void setCallbackError(MemorySegment err, int state, MemorySegment callErr) {
        Ffm.RawError error = Ffm.rawError(state, callErr);
        FfmFunctions.setCallbackError(err, error.code, error.message);
    }

    @SuppressWarnings("unused")
    private static void resultScanBind(MemorySegment info, MemorySegment result, MemorySegment context,
                                       MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment value = Ffm.outPtr(a);
            MemorySegment id = Ffm.outLong(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_function_bind_get_arg_value(info, 0, value, callErr);
            if (state == Ffm.ERROR_NONE) {
                state = Capi.duckdb_v2_value_get_bigint(value.get(ADDRESS, 0), id, callErr);
                Capi.duckdb_v2_value_destroy(value);
            }
            if (state != Ffm.ERROR_NONE) {
                setCallbackError(err, state, callErr);
                return;
            }
            ResultSource source = RESULT_SOURCES.get(id.get(JAVA_LONG, 0));
            if (source == null) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "This result has been released");
                return;
            }
            for (int i = 0; i < source.names.size(); i++) {
                byte[] name = source.names.get(i);
                state = Capi.duckdb_v2_table_function_bind_add_result_column(result, Ffm.bytes(a, name), name.length,
                                                                             source.types.get(i), callErr);
                if (state != Ffm.ERROR_NONE) {
                    setCallbackError(err, state, callErr);
                    return;
                }
            }
            source.retain();
            ResultScanBind bind = new ResultScanBind(source);
            state = Capi.duckdb_v2_function_bind_set_bind_data(info, FfmFunctions.opaque(a, bind), callErr);
            if (state != Ffm.ERROR_NONE) {
                bind.close();
                setCallbackError(err, state, callErr);
            }
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        }
    }

    @SuppressWarnings("unused")
    private static void resultScanInitGlobal(MemorySegment info, MemorySegment context, MemorySegment err) {
        try {
            // the chunks are read in the order of the result
            Capi.duckdb_v2_data_source_init_global_set_max_threads(info, 1, Ffm.NULL);
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        }
    }

    @SuppressWarnings("unused")
    private static void resultScanExec(MemorySegment info, MemorySegment context, MemorySegment err) {
        MemorySegment chunk = Ffm.NULL;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment bindPtr = Ffm.outPtr(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_exec_get_bind_data(info, bindPtr, callErr);
            if (state != Ffm.ERROR_NONE) {
                setCallbackError(err, state, callErr);
                return;
            }
            Object bindData = FfmFunctions.objectOf(bindPtr.get(ADDRESS, 0));
            if (!(bindData instanceof ResultScanBind)) {
                FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "Invalid bind data");
                return;
            }
            ResultSource source = ((ResultScanBind) bindData).source;
            MemorySegment rows = Ffm.outLong(a);
            long rowCount = 0;
            synchronized (source) {
                // the chunks without rows are skipped: an empty output chunk is the end of the scan
                while (rowCount == 0) {
                    if (chunk.address() != 0) {
                        destroy(chunk, Capi::duckdb_v2_data_chunk_destroy);
                        chunk = Ffm.NULL;
                    }
                    if (source.closed) {
                        FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, "This result has been released");
                        return;
                    }
                    if (!source.chunks.isEmpty()) {
                        chunk = source.chunks.pollFirst();
                    } else if (source.result.address() != 0) {
                        // the result is streamed, the query of the result is run here
                        MemorySegment fetched = Ffm.outPtr(a);
                        state = Capi.duckdb_v2_result_fetch_chunk(source.result, fetched, callErr);
                        if (state != Ffm.ERROR_NONE) {
                            setCallbackError(err, state, callErr);
                            return;
                        }
                        chunk = fetched.get(ADDRESS, 0);
                    }
                    if (chunk.address() == 0) {
                        return;
                    }
                    state = Capi.duckdb_v2_data_chunk_get_size(chunk, rows, callErr);
                    if (state != Ffm.ERROR_NONE) {
                        setCallbackError(err, state, callErr);
                        return;
                    }
                    rowCount = rows.get(JAVA_LONG, 0);
                }
            }
            // the vectors of the output share the data of the chunk, that is not copied
            MemorySegment output = Ffm.outPtr(a);
            state = Capi.duckdb_v2_data_source_exec_get_output_chunk(info, output, callErr);
            if (state != Ffm.ERROR_NONE) {
                setCallbackError(err, state, callErr);
                return;
            }
            MemorySegment columns = Ffm.outLong(a);
            Capi.duckdb_v2_data_chunk_get_vector_count(chunk, columns, Ffm.NULL);
            MemorySegment target = Ffm.outPtr(a);
            MemorySegment vector = Ffm.outPtr(a);
            for (long i = 0; i < columns.get(JAVA_LONG, 0); i++) {
                state = Capi.duckdb_v2_data_chunk_get_vector(output.get(ADDRESS, 0), i, target, callErr);
                if (state == Ffm.ERROR_NONE) {
                    state = Capi.duckdb_v2_data_chunk_get_vector(chunk, i, vector, callErr);
                }
                if (state == Ffm.ERROR_NONE) {
                    state = Capi.duckdb_v2_vector_reference(target.get(ADDRESS, 0), vector.get(ADDRESS, 0), callErr);
                }
                if (state == Ffm.ERROR_NONE) {
                    state = Capi.duckdb_v2_vector_set_size(target.get(ADDRESS, 0), rowCount, callErr);
                }
                if (state != Ffm.ERROR_NONE) {
                    setCallbackError(err, state, callErr);
                    return;
                }
            }
        } catch (Throwable t) {
            FfmFunctions.setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        } finally {
            if (chunk.address() != 0) {
                destroy(chunk, Capi::duckdb_v2_data_chunk_destroy);
            }
        }
    }

    // Registers a table function with one BIGINT parameter, the scan callbacks are set on a data source: the table
    // function keeps a copy of it
    private static void registerScanFunction(MemorySegment connPtr, String functionName, MemorySegment bindStub,
                                             MemorySegment initStub, MemorySegment execStub) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_get_factory(connPtr, out, err), err);
            MemorySegment factory = out.get(ADDRESS, 0);
            MemorySegment functionHolder = Ffm.outPtr(a);
            MemorySegment dataSourceHolder = Ffm.outPtr(a);
            MemorySegment bigint = Ffm.outPtr(a);
            try {
                Ffm.check(Capi.duckdb_v2_table_function_create(factory, functionHolder, err), err);
                MemorySegment function = functionHolder.get(ADDRESS, 0);
                byte[] name = functionName.getBytes(StandardCharsets.UTF_8);
                Ffm.check(Capi.duckdb_v2_table_function_set_name(function, Ffm.bytes(a, name), name.length, err), err);
                Ffm.check(Capi.duckdb_v2_factory_create_type_from_id(factory, TYPE_ID_BIGINT, Ffm.NULL, Ffm.NULL,
                                                                     Ffm.NULL, 0, bigint, err),
                          err);
                Ffm.check(Capi.duckdb_v2_table_function_get_signature(function, out, err), err);
                byte[] param = "id".getBytes(StandardCharsets.UTF_8);
                Ffm.check(Capi.duckdb_v2_function_signature_add_parameter(out.get(ADDRESS, 0), Ffm.bytes(a, param),
                                                                          param.length, bigint.get(ADDRESS, 0),
                                                                          Ffm.NULL, KIND_POSITIONAL_ONLY, err),
                          err);
                Ffm.check(Capi.duckdb_v2_table_function_set_bind_callback(function, bindStub, err), err);
                Ffm.check(Capi.duckdb_v2_data_source_create(factory, dataSourceHolder, err), err);
                MemorySegment dataSource = dataSourceHolder.get(ADDRESS, 0);
                Ffm.check(Capi.duckdb_v2_data_source_set_init_global_callback(dataSource, initStub, err), err);
                Ffm.check(Capi.duckdb_v2_data_source_set_exec_callback(dataSource, execStub, err), err);
                Ffm.check(Capi.duckdb_v2_table_function_set_data_source(function, dataSource, err), err);
                Ffm.check(Capi.duckdb_v2_connection_register_table_function(connPtr, function, err), err);
            } finally {
                if (bigint.get(ADDRESS, 0).address() != 0) {
                    Capi.duckdb_v2_logical_type_destroy(bigint);
                }
                if (dataSourceHolder.get(ADDRESS, 0).address() != 0) {
                    Capi.duckdb_v2_data_source_destroy(dataSourceHolder);
                }
                if (functionHolder.get(ADDRESS, 0).address() != 0) {
                    Capi.duckdb_v2_table_function_destroy(functionHolder);
                }
            }
        }
    }

    /** Registers the table functions that scan the registered streams and the rows of the exported results. */
    static void duckdb_v2_arrow_register_scan_function(ByteBuffer conn) throws SQLException {
        MemorySegment connPtr = Ffm.ptrNonNull(conn, "connection");
        registerScanFunction(connPtr, "__jdbc_arrow_stream_scan", SCAN_BIND_STUB, SCAN_INIT_STUB, SCAN_EXEC_STUB);
        registerScanFunction(connPtr, "__jdbc_arrow_result_scan", RESULT_SCAN_BIND_STUB, RESULT_SCAN_INIT_STUB,
                             RESULT_SCAN_EXEC_STUB);
    }

    /** Moves the stream out of the struct of Java and registers it with the connection, returns its id. */
    static long duckdb_v2_arrow_register_stream(ByteBuffer conn, long streamAddress) throws SQLException {
        MemorySegment connPtr = Ffm.ptrNonNull(conn, "connection");
        if (streamAddress == 0) {
            throw new SQLException("Invalid Input Error: This stream has been released");
        }
        MemorySegment source = MemorySegment.ofAddress(streamAddress).reinterpret(STREAM_SIZE);
        if (released(source, STREAM_RELEASE)) {
            throw new SQLException("Invalid Input Error: This stream has been released");
        }
        Registered registered = new Registered();
        MemorySegment.copy(source, 0, registered.stream, 0, STREAM_SIZE);
        source.set(ADDRESS, STREAM_RELEASE, Ffm.NULL);
        registered.connection = connPtr.address();
        registered.id = NEXT_ID.getAndIncrement();
        REGISTERED.put(registered.id, registered);
        return registered.id;
    }

    static void duckdb_v2_arrow_release_stream(long id) throws SQLException {
        Registered registered = REGISTERED.remove(id);
        if (registered != null) {
            registered.release();
        }
    }

    /** Closes the exported and the registered streams of the connection that are not released yet. */
    static void duckdb_v2_arrow_close_streams(ByteBuffer conn) throws SQLException {
        if (conn == null) {
            return;
        }
        long key = MemorySegment.ofBuffer(conn).address();
        List<Registered> registeredStreams = new ArrayList<>();
        for (Registered registered : REGISTERED.values()) {
            if (registered.connection == key && REGISTERED.remove(registered.id, registered)) {
                registeredStreams.add(registered);
            }
        }
        for (Registered registered : registeredStreams) {
            registered.release();
        }
        List<Exported> streams;
        synchronized (REGISTRY_LOCK) {
            streams = BY_CONNECTION.remove(key);
        }
        if (streams != null) {
            // the last stream that was created is the first one that is closed
            for (int i = streams.size() - 1; i >= 0; i--) {
                streams.get(i).close();
            }
        }
    }
}
