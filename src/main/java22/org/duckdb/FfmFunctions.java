package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BOOLEAN;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The bindings of the scalar functions and of the table functions. The callbacks of the C API are the upcalls of the
 * functions of this class, the Java objects of the functions are passed to the C API as the ids of a registry.
 */
final class FfmFunctions {
    private FfmFunctions() {
    }

    private static final int ERROR_INPUT_INVALID = 2001;
    private static final int ERROR_QUERY_BINDER = 5003;
    private static final int KIND_POSITIONAL_ONLY = 0;
    private static final int KIND_POSITIONAL_VARIADIC = 2;
    private static final int KIND_NAMED_VARIADIC = 4;
    private static final int PROPERTY_STABILITY = 65536;
    private static final int PROPERTY_STABILITY_VOLATILE = 65537;
    private static final int PROPERTY_NULL_HANDLING = 65792;
    private static final int PROPERTY_NULL_HANDLING_SPECIAL = 65793;
    private static final int TYPE_ID_ANY = 3;
    private static final int TYPE_ID_VARCHAR = 25;

    // ---------------------------------------------------------------------------------------------------------
    // Registries
    // ---------------------------------------------------------------------------------------------------------

    // The objects that are passed to the C API as the user data: the pointer of the user data is the id
    private static final ConcurrentHashMap<Long, Object> OBJECTS = new ConcurrentHashMap<>();
    private static final AtomicLong NEXT_ID = new AtomicLong(1);

    // The objects that are passed to Java as the buffers (specs and infos of the callbacks): the key is the address
    private static final ConcurrentHashMap<Long, Object> TOKENS = new ConcurrentHashMap<>();

    private static long register(Object object) {
        long id = NEXT_ID.getAndIncrement();
        OBJECTS.put(id, object);
        return id;
    }

    private static Object object(MemorySegment userData) {
        return OBJECTS.get(userData.address());
    }

    /** The object that is registered with the user data. */
    static Object objectOf(MemorySegment userData) {
        return object(userData);
    }

    /** A buffer for the object, that is valid until the arena is closed. */
    private static ByteBuffer token(Arena arena, Object object) {
        MemorySegment segment = arena.allocate(8, 8);
        TOKENS.put(segment.address(), object);
        return segment.asByteBuffer();
    }

    private static void untoken(ByteBuffer buffer) {
        TOKENS.remove(MemorySegment.ofBuffer(buffer).address());
    }

    private static <T> T get(ByteBuffer buffer, Class<T> type, String what) throws SQLException {
        if (buffer == null) {
            throw new SQLException("Invalid " + what + " buffer");
        }
        Object res = TOKENS.get(MemorySegment.ofBuffer(buffer).address());
        if (!type.isInstance(res)) {
            throw new SQLException("Invalid " + what);
        }
        return type.cast(res);
    }

    // The state objects: the Java object of the bind data, of the init data and of the local init data is closed when
    // the state is destroyed (the same as in the C API v1)
    private static final class State {
        final Object object;

        State(Object object) {
            this.object = object;
        }
    }

    private static final class ScalarState { ByteBuffer input; }

    private static final MemorySegment DESTROY_STUB = stub("destroyObject", FunctionDescriptor.ofVoid(ADDRESS),
                                                           MethodType.methodType(void.class, MemorySegment.class));

    @SuppressWarnings("unused")
    private static void destroyObject(MemorySegment data) {
        Object object = OBJECTS.remove(data.address());
        try {
            if (object instanceof State) {
                DuckDBTableFunctionWrapper.closeTableFunctionState(((State) object).object);
            } else if (object instanceof ScalarState) {
                ByteBuffer input = ((ScalarState) object).input;
                if (input != null) {
                    FfmVectors.duckdb_destroy_data_chunk(input);
                }
            } else if (object instanceof AutoCloseable) {
                ((AutoCloseable) object).close();
            }
        } catch (Throwable t) {
            // the callback must not throw
        }
    }

    private static MemorySegment stub(String name, FunctionDescriptor descriptor, MethodType type) {
        try {
            MethodHandle target = MethodHandles.lookup().findStatic(FfmFunctions.class, name, type);
            return Ffm.LINKER.upcallStub(target, descriptor, Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** The opaque user data (the pointer, the destroy callback and the equals callback) of the registered object. */
    static MemorySegment opaque(Arena arena, Object object) {
        MemorySegment res = arena.allocate(24, 8);
        res.set(ADDRESS, 0, MemorySegment.ofAddress(register(object)));
        res.set(ADDRESS, 8, DESTROY_STUB);
        res.set(ADDRESS, 16, Ffm.NULL);
        return res;
    }

    /** Fills the opaque user data that is passed by the pointer with the registered object. */
    static void fillOpaque(MemorySegment opaque, Object object) {
        MemorySegment res = opaque.reinterpret(24);
        res.set(ADDRESS, 0, MemorySegment.ofAddress(register(object)));
        res.set(ADDRESS, 8, DESTROY_STUB);
        res.set(ADDRESS, 16, Ffm.NULL);
    }

    /** Sets the error of the C API callback, err is the pointer of the error info handle. */
    static void setCallbackError(MemorySegment err, int code, String message) {
        if (err.address() == 0) {
            return;
        }
        MemorySegment info = err.reinterpret(8).get(ADDRESS, 0);
        if (info.address() == 0) {
            return;
        }
        byte[] bytes = (message == null ? "" : message).getBytes(StandardCharsets.UTF_8);
        try (Arena a = Arena.ofConfined()) {
            Capi.duckdb_v2_error_info_set_code(info, code);
            Capi.duckdb_v2_error_info_set_text(info, Ffm.bytes(a, bytes), bytes.length);
        }
    }

    private static void setError(MemorySegment err, Ffm.RawError error) {
        setCallbackError(err, error.code, error.message);
    }

    // A spec of the Java side that holds copies of the logical types
    private static final class Types {
        private final List<ByteBuffer> types = new ArrayList<>();

        ByteBuffer copy(ByteBuffer type) throws SQLException {
            Ffm.ptrNonNull(type, "logical type");
            ByteBuffer res = FfmTypes.isInvalid(type) ? type : FfmV2.duckdb_v2_logical_type_copy(type);
            types.add(res);
            return res;
        }

        void destroy() {
            for (ByteBuffer type : types) {
                try {
                    FfmTypes.duckdb_destroy_logical_type(type);
                } catch (SQLException e) {
                    // nothing else can be done
                }
            }
            types.clear();
        }
    }

    private static boolean isValid(ByteBuffer type) {
        return type != null && !FfmTypes.isInvalid(type);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Scalar functions
    // ---------------------------------------------------------------------------------------------------------

    private static final class ScalarSpec {
        final Types types = new Types();
        String name = "";
        final List<ByteBuffer> parameters = new ArrayList<>();
        ByteBuffer returnType;
        ByteBuffer varargs;
        boolean isVolatile;
        boolean specialHandling;
        boolean hasFunction;
        Object callback;
    }

    private static final class ScalarInfo {
        boolean hasError;
        String error;
    }

    private static final MemorySegment SCALAR_INIT_STUB =
        stub("scalarInit", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static final MemorySegment SCALAR_EXEC_STUB =
        stub("scalarExec", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    @SuppressWarnings("unused")
    private static void scalarInit(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment initErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_scalar_function_init_set_init_data(info, opaque(a, new ScalarState()), initErr);
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, initErr));
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_INPUT_INVALID, String.valueOf(t.getMessage()));
        }
    }

    // The arguments are referenced by the vectors of the input chunk, that is created on the first call
    private static void prepareInput(MemorySegment info, MemorySegment context, ScalarState state) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment fixed = a.allocate(32, 8);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_scalar_function_exec_get_arg_count(info, fixed, fixed.asSlice(8),
                                                                        fixed.asSlice(16), fixed.asSlice(24), err),
                      err);
            int count = (int) (fixed.get(JAVA_LONG, 0) + fixed.get(JAVA_LONG, 8) + fixed.get(JAVA_LONG, 16) +
                               fixed.get(JAVA_LONG, 24));
            MemorySegment[] args = new MemorySegment[count];
            MemorySegment out = Ffm.outPtr(a);
            for (int i = 0; i < count; i++) {
                Ffm.check(Capi.duckdb_v2_scalar_function_exec_get_arg(info, i, out, err), err);
                args[i] = out.get(ADDRESS, 0);
            }
            if (state.input == null) {
                MemorySegment types = a.allocate(Math.max(1, count) * 8L, 8);
                MemorySegment[] owned = new MemorySegment[count];
                try {
                    for (int i = 0; i < count; i++) {
                        Ffm.check(Capi.duckdb_v2_vector_get_logical_type(args[i], out, err), err);
                        owned[i] = out.get(ADDRESS, 0);
                        types.setAtIndex(ADDRESS, i, owned[i]);
                    }
                    MemorySegment factory = Ffm.outPtr(a);
                    Ffm.check(Capi.duckdb_v2_context_get_factory(context, factory, err), err);
                    Ffm.check(Capi.duckdb_v2_data_chunk_create(factory.get(ADDRESS, 0), types, count, out, err), err);
                    state.input = Ffm.handle(out.get(ADDRESS, 0));
                } finally {
                    for (MemorySegment type : owned) {
                        if (type != null) {
                            MemorySegment holder = a.allocate(ADDRESS);
                            holder.set(ADDRESS, 0, type);
                            Capi.duckdb_v2_logical_type_destroy(holder);
                        }
                    }
                }
            }
            MemorySegment input = Ffm.ptr(state.input);
            for (int i = 0; i < count; i++) {
                Ffm.check(Capi.duckdb_v2_vector_flatten(args[i], err), err);
                Ffm.check(Capi.duckdb_v2_data_chunk_get_vector(input, i, out, err), err);
                Ffm.check(Capi.duckdb_v2_vector_reference(out.get(ADDRESS, 0), args[i], err), err);
            }
        }
    }

    @SuppressWarnings("unused")
    private static void scalarExec(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment ptrs = a.allocate(16, 8);
            MemorySegment rows = Ffm.outLong(a);
            MemorySegment execErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_scalar_function_exec_get_user_data(info, ptrs, execErr);
            if (state == Ffm.ERROR_NONE) {
                state = Capi.duckdb_v2_scalar_function_exec_get_init_data(info, ptrs.asSlice(8), execErr);
            }
            if (state == Ffm.ERROR_NONE) {
                state = Capi.duckdb_v2_scalar_function_exec_get_row_count(info, rows, execErr);
            }
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, execErr));
                return;
            }
            Object callback = object(ptrs.get(ADDRESS, 0));
            if (!(callback instanceof DuckDBScalarFunctionWrapper)) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Scalar function callback not found");
                return;
            }
            Object stateObject = object(ptrs.get(ADDRESS, 8));
            if (!(stateObject instanceof ScalarState)) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Scalar function state not found");
                return;
            }
            ScalarState scalarState = (ScalarState) stateObject;
            prepareInput(info, context, scalarState);

            MemorySegment output = Ffm.outPtr(a);
            if (Capi.duckdb_v2_scalar_function_exec_get_result(info, output, execErr) != Ffm.ERROR_NONE) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Unable to get function result vector");
                return;
            }
            ScalarInfo scalarInfo = new ScalarInfo();
            ByteBuffer infoBuf = token(a, scalarInfo);
            long[] rowCount = new long[] {Ffm.ptr(scalarState.input).address(), rows.get(JAVA_LONG, 0)};
            FfmVectors.SCALAR_INPUT_ROW_COUNT.set(rowCount);
            try {
                ((DuckDBScalarFunctionWrapper) callback)
                    .execute(infoBuf, scalarState.input, Ffm.handle(output.get(ADDRESS, 0)));
            } finally {
                FfmVectors.SCALAR_INPUT_ROW_COUNT.remove();
                untoken(infoBuf);
            }
            if (scalarInfo.hasError) {
                setCallbackError(err, ERROR_INPUT_INVALID, scalarInfo.error);
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_INPUT_INVALID, "Java callback system error");
        }
    }

    static ByteBuffer duckdb_create_scalar_function() throws SQLException {
        MemorySegment segment = Arena.ofAuto().allocate(8, 8);
        TOKENS.put(segment.address(), new ScalarSpec());
        return segment.asByteBuffer();
    }

    static void duckdb_destroy_scalar_function(ByteBuffer scalarFunction) throws SQLException {
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        TOKENS.remove(MemorySegment.ofBuffer(scalarFunction).address());
        spec.types.destroy();
    }

    static void duckdb_scalar_function_set_name(ByteBuffer scalarFunction, byte[] name) throws SQLException {
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        if (name == null) {
            throw new SQLException("Invalid scalar function name");
        }
        spec.name = new String(name, StandardCharsets.UTF_8);
    }

    static void duckdb_scalar_function_add_parameter(ByteBuffer scalarFunction, ByteBuffer logicalType)
        throws SQLException {
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        spec.parameters.add(spec.types.copy(logicalType));
    }

    static void duckdb_scalar_function_set_return_type(ByteBuffer scalarFunction, ByteBuffer logicalType)
        throws SQLException {
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        spec.returnType = spec.types.copy(logicalType);
    }

    static void duckdb_scalar_function_set_varargs(ByteBuffer scalarFunction, ByteBuffer logicalType)
        throws SQLException {
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        spec.varargs = spec.types.copy(logicalType);
    }

    static void duckdb_scalar_function_set_volatile(ByteBuffer scalarFunction) throws SQLException {
        get(scalarFunction, ScalarSpec.class, "scalar function").isVolatile = true;
    }

    static void duckdb_scalar_function_set_special_handling(ByteBuffer scalarFunction) throws SQLException {
        get(scalarFunction, ScalarSpec.class, "scalar function").specialHandling = true;
    }

    static void duckdb_scalar_function_set_extra_info(ByteBuffer scalarFunction, Object callback) throws SQLException {
        if (callback == null) {
            throw new SQLException("Specified callback must be not null");
        }
        get(scalarFunction, ScalarSpec.class, "scalar function").callback = callback;
    }

    static void duckdb_scalar_function_set_function(ByteBuffer scalarFunction) throws SQLException {
        get(scalarFunction, ScalarSpec.class, "scalar function").hasFunction = true;
    }

    static void duckdb_scalar_function_set_error(ByteBuffer functionInfo, byte[] error) throws SQLException {
        ScalarInfo info = get(functionInfo, ScalarInfo.class, "scalar function info");
        if (error == null) {
            throw new SQLException("Invalid scalar function error");
        }
        info.hasError = true;
        info.error = new String(error, StandardCharsets.UTF_8);
    }

    private static boolean ok(int state) {
        return state == Ffm.ERROR_NONE;
    }

    static int duckdb_register_scalar_function(ByteBuffer connection, ByteBuffer scalarFunction) throws SQLException {
        MemorySegment conn = Ffm.ptrNonNull(connection, "connection");
        ScalarSpec spec = get(scalarFunction, ScalarSpec.class, "scalar function");
        if (spec.name.isEmpty() || !spec.hasFunction || !isValid(spec.returnType)) {
            return 1;
        }
        int returnTypeId = FfmTypes.typeId(Ffm.ptr(spec.returnType));
        if (returnTypeId == FfmTypes.T_INVALID || returnTypeId == FfmTypes.T_ANY) {
            return 1;
        }
        for (ByteBuffer parameter : spec.parameters) {
            if (!isValid(parameter)) {
                return 1;
            }
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            if (!ok(Capi.duckdb_v2_connection_get_factory(conn, out, Ffm.NULL))) {
                return 1;
            }
            MemorySegment factory = out.get(ADDRESS, 0);
            if (!ok(Capi.duckdb_v2_scalar_function_create(factory, out, Ffm.NULL))) {
                return 1;
            }
            MemorySegment function = out.get(ADDRESS, 0);
            try {
                byte[] name = spec.name.getBytes(StandardCharsets.UTF_8);
                if (!ok(Capi.duckdb_v2_scalar_function_set_name(function, Ffm.bytes(a, name), name.length, Ffm.NULL)) ||
                    !ok(Capi.duckdb_v2_scalar_function_get_signature(function, out, Ffm.NULL))) {
                    return 1;
                }
                MemorySegment signature = out.get(ADDRESS, 0);
                for (int i = 0; i < spec.parameters.size(); i++) {
                    byte[] paramName = ("col" + i).getBytes(StandardCharsets.UTF_8);
                    if (!ok(Capi.duckdb_v2_function_signature_add_parameter(
                            signature, Ffm.bytes(a, paramName), paramName.length, Ffm.ptr(spec.parameters.get(i)),
                            Ffm.NULL, KIND_POSITIONAL_ONLY, Ffm.NULL))) {
                        return 1;
                    }
                }
                if (isValid(spec.varargs)) {
                    if (!ok(Capi.duckdb_v2_function_signature_add_parameter(signature, Ffm.bytes(a, "args".getBytes()),
                                                                            4, Ffm.ptr(spec.varargs), Ffm.NULL,
                                                                            KIND_POSITIONAL_VARIADIC, Ffm.NULL)) ||
                        !ok(Capi.duckdb_v2_function_signature_add_parameter(
                            signature, Ffm.bytes(a, "kwargs".getBytes()), 6, Ffm.ptr(spec.varargs), Ffm.NULL,
                            KIND_NAMED_VARIADIC, Ffm.NULL))) {
                        return 1;
                    }
                }
                if (!ok(Capi.duckdb_v2_function_signature_set_return_type(signature, Ffm.ptr(spec.returnType),
                                                                          Ffm.NULL))) {
                    return 1;
                }
                if (spec.isVolatile && !ok(Capi.duckdb_v2_scalar_function_set_property(
                                           function, PROPERTY_STABILITY, PROPERTY_STABILITY_VOLATILE, Ffm.NULL))) {
                    return 1;
                }
                if (spec.specialHandling &&
                    !ok(Capi.duckdb_v2_scalar_function_set_property(function, PROPERTY_NULL_HANDLING,
                                                                    PROPERTY_NULL_HANDLING_SPECIAL, Ffm.NULL))) {
                    return 1;
                }
                if (!ok(Capi.duckdb_v2_scalar_function_set_init_callback(function, SCALAR_INIT_STUB, Ffm.NULL)) ||
                    !ok(Capi.duckdb_v2_scalar_function_set_exec_callback(function, SCALAR_EXEC_STUB, Ffm.NULL))) {
                    return 1;
                }
                long id = register(spec.callback);
                MemorySegment opaque = a.allocate(24, 8);
                opaque.set(ADDRESS, 0, MemorySegment.ofAddress(id));
                opaque.set(ADDRESS, 8, DESTROY_STUB);
                opaque.set(ADDRESS, 16, Ffm.NULL);
                if (!ok(Capi.duckdb_v2_scalar_function_set_user_data(function, opaque, Ffm.NULL))) {
                    OBJECTS.remove(id);
                    return 1;
                }
                if (!ok(Capi.duckdb_v2_connection_register_scalar_function(conn, function, Ffm.NULL))) {
                    return 1;
                }
                return 0;
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, function);
                Capi.duckdb_v2_scalar_function_destroy(holder);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Table functions
    // ---------------------------------------------------------------------------------------------------------

    private static final class TableSpec {
        final Types types = new Types();
        String name = "";
        final List<ByteBuffer> parameters = new ArrayList<>();
        final List<String> namedNames = new ArrayList<>();
        final List<ByteBuffer> namedTypes = new ArrayList<>();
        Object callback;
        boolean hasBind;
        boolean hasInit;
        boolean hasLocalInit;
        boolean hasFunction;
        boolean projectionPushdown;
    }

    // The user data of the registered table function
    private static final class TableUser {
        String name;
        DuckDBTableFunctionWrapper callback;
        final List<String> namedNames = new ArrayList<>();
        final List<ByteBuffer> namedTypes = new ArrayList<>();
        boolean hasLocalInit;
    }

    private static final class BindInfo {
        MemorySegment info;
        MemorySegment result;
        MemorySegment context;
        TableUser user;
        long positionalCount;
        final List<String> namedNames = new ArrayList<>();
        final List<ByteBuffer> namedValues = new ArrayList<>();
        Object bindData;
        boolean hasError;
        String error;
    }

    private static final class InitInfo {
        MemorySegment global = Ffm.NULL;
        MemorySegment local = Ffm.NULL;
        Object initData;
        boolean hasError;
        String error;
    }

    private static final class FunctionInfo {
        MemorySegment info;
        boolean hasLocalInit;
        boolean hasError;
        String error;
    }

    private static boolean namesEqual(String a, String b) {
        return a.length() == b.length() && a.toLowerCase(Locale.ROOT).equals(b.toLowerCase(Locale.ROOT));
    }

    private static String quoteIdentifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    private static String valueToSqlString(ByteBuffer value) throws SQLException {
        if (FfmValues.duckdb_is_null_value(value)) {
            return "NULL";
        }
        String text = new String(FfmV2.duckdb_v2_value_to_string(value), StandardCharsets.UTF_8);
        ByteBuffer type = FfmV2.duckdb_v2_value_get_logical_type(value);
        int typeId = typeIdV2(type);
        FfmTypes.duckdb_destroy_logical_type(type);
        if (typeId != TYPE_ID_VARCHAR) {
            return text;
        }
        return "'" + text.replace("'", "''") + "'";
    }

    private static int typeIdV2(ByteBuffer type) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            if (Capi.duckdb_v2_logical_type_get_id(Ffm.ptr(type), out, Ffm.NULL) != Ffm.ERROR_NONE) {
                return 0;
            }
            return out.get(java.lang.foreign.ValueLayout.JAVA_INT, 0);
        }
    }

    private static String typeToString(ByteBuffer type) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment len = Ffm.outLong(a);
            MemorySegment t = Ffm.ptr(type);
            if (Capi.duckdb_v2_logical_type_to_text(t, Ffm.NULL, 0, len, Ffm.NULL) != Ffm.ERROR_NONE) {
                return "";
            }
            MemorySegment text = a.allocate(len.get(JAVA_LONG, 0) + 1);
            if (Capi.duckdb_v2_logical_type_to_text(t, text, len.get(JAVA_LONG, 0) + 1, len, Ffm.NULL) !=
                Ffm.ERROR_NONE) {
                return "";
            }
            return Ffm.toString(text, len.get(JAVA_LONG, 0));
        }
    }

    private static boolean typesEqual(ByteBuffer left, ByteBuffer right) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            return Capi.duckdb_v2_logical_type_is_equal(Ffm.ptr(left), Ffm.ptr(right), out, Ffm.NULL) ==
                Ffm.ERROR_NONE &&
                out.get(JAVA_BOOLEAN, 0);
        }
    }

    // The named parameters that are passed to the function are checked and cast to the declared types
    private static boolean resolveNamedParameters(BindInfo bind, MemorySegment err) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment counts = a.allocate(32, 8);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_function_bind_get_arg_count(bind.info, counts, counts.asSlice(8),
                                                                   counts.asSlice(16), counts.asSlice(24), callErr);
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, callErr));
                return false;
            }
            bind.positionalCount = counts.get(JAVA_LONG, 0) + counts.get(JAVA_LONG, 8);
            long total = bind.positionalCount + counts.get(JAVA_LONG, 16) + counts.get(JAVA_LONG, 24);
            for (long i = bind.positionalCount; i < total; i++) {
                MemorySegment name = Ffm.outPtr(a);
                MemorySegment nameLen = Ffm.outLong(a);
                state = Capi.duckdb_v2_function_bind_get_arg_name(bind.info, i, name, nameLen, callErr);
                if (state != Ffm.ERROR_NONE) {
                    setError(err, Ffm.rawError(state, callErr));
                    return false;
                }
                String passedName = Ffm.toString(name.get(ADDRESS, 0), nameLen.get(JAVA_LONG, 0));
                int declared = -1;
                for (int j = 0; j < bind.user.namedNames.size(); j++) {
                    if (namesEqual(bind.user.namedNames.get(j), passedName)) {
                        declared = j;
                        break;
                    }
                }
                if (declared < 0) {
                    setCallbackError(err, ERROR_QUERY_BINDER,
                                     "Invalid named parameter " + quoteIdentifier(passedName) + " for function " +
                                         bind.user.name);
                    return false;
                }
                String declaredName = bind.user.namedNames.get(declared);
                for (String passed : bind.namedNames) {
                    if (namesEqual(passed, declaredName)) {
                        setCallbackError(err, ERROR_QUERY_BINDER,
                                         "Named parameter " + quoteIdentifier(declaredName) +
                                             " was passed more than once in function call to " + bind.user.name);
                        return false;
                    }
                }
                MemorySegment valueOut = Ffm.outPtr(a);
                state = Capi.duckdb_v2_function_bind_get_arg_value(bind.info, i, valueOut, callErr);
                if (state != Ffm.ERROR_NONE) {
                    setError(err, Ffm.rawError(state, callErr));
                    return false;
                }
                ByteBuffer passedValue = Ffm.handle(valueOut.get(ADDRESS, 0));
                ByteBuffer passedType = null;
                try {
                    passedType = FfmV2.duckdb_v2_value_get_logical_type(passedValue);
                    ByteBuffer declaredType = bind.user.namedTypes.get(declared);
                    if (typesEqual(passedType, declaredType)) {
                        bind.namedNames.add(declaredName);
                        bind.namedValues.add(passedValue);
                        passedValue = null;
                        continue;
                    }
                    MemorySegment factory = Ffm.outPtr(a);
                    state = Capi.duckdb_v2_context_get_factory(bind.context, factory, callErr);
                    if (state != Ffm.ERROR_NONE) {
                        setError(err, Ffm.rawError(state, callErr));
                        return false;
                    }
                    MemorySegment casted = Ffm.outPtr(a);
                    state = Capi.duckdb_v2_value_cast(factory.get(ADDRESS, 0), Ffm.ptr(passedValue),
                                                      Ffm.ptr(declaredType), casted, callErr);
                    if (state != Ffm.ERROR_NONE) {
                        Ffm.RawError error = Ffm.rawError(state, callErr);
                        String message = error.message;
                        String prefix = "Failed to cast value: ";
                        if (message.startsWith(prefix)) {
                            message = message.substring(prefix.length());
                        }
                        setCallbackError(err, ERROR_INPUT_INVALID,
                                         "Could not cast value " + valueToSqlString(passedValue) +
                                             " to named parameter " + quoteIdentifier(declaredName) + " of type " +
                                             typeToString(declaredType) + ": " + message);
                        return false;
                    }
                    bind.namedNames.add(declaredName);
                    bind.namedValues.add(Ffm.handle(casted.get(ADDRESS, 0)));
                } finally {
                    if (passedType != null) {
                        FfmTypes.duckdb_destroy_logical_type(passedType);
                    }
                    if (passedValue != null) {
                        FfmV2.duckdb_v2_value_destroy(passedValue);
                    }
                }
            }
            return true;
        }
    }

    private static final MemorySegment TABLE_BIND_STUB =
        stub("tableBind", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class,
                                   MemorySegment.class));

    private static final MemorySegment TABLE_INIT_GLOBAL_STUB =
        stub("tableInitGlobal", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static final MemorySegment TABLE_INIT_LOCAL_STUB =
        stub("tableInitLocal", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static final MemorySegment TABLE_EXEC_STUB =
        stub("tableExec", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS),
             MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));

    private static TableUser user(MemorySegment userData) {
        Object res = object(userData);
        return res instanceof TableUser ? (TableUser) res : null;
    }

    @SuppressWarnings("unused")
    private static void tableBind(MemorySegment info, MemorySegment result, MemorySegment context, MemorySegment err) {
        BindInfo bind = new BindInfo();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment userPtr = Ffm.outPtr(a);
            if (Capi.duckdb_v2_function_bind_get_user_data(info, userPtr, Ffm.NULL) != Ffm.ERROR_NONE) {
                setCallbackError(err, ERROR_QUERY_BINDER, "Table function callback not found");
                return;
            }
            TableUser user = user(userPtr.get(ADDRESS, 0));
            if (user == null || user.callback == null) {
                setCallbackError(err, ERROR_QUERY_BINDER, "Table function callback not found");
                return;
            }
            bind.info = info;
            bind.result = result;
            bind.context = context;
            bind.user = user;
            try {
                if (!resolveNamedParameters(bind, err)) {
                    return;
                }
                ByteBuffer infoBuf = token(a, bind);
                try {
                    user.callback.executeBind(infoBuf);
                } finally {
                    untoken(infoBuf);
                }
                if (bind.hasError) {
                    setCallbackError(err, ERROR_QUERY_BINDER, bind.error);
                    return;
                }
                MemorySegment callErr = Ffm.outPtr(a);
                int state =
                    Capi.duckdb_v2_function_bind_set_bind_data(info, opaque(a, new State(bind.bindData)), callErr);
                if (state != Ffm.ERROR_NONE) {
                    setError(err, Ffm.rawError(state, callErr));
                }
            } finally {
                for (ByteBuffer value : bind.namedValues) {
                    try {
                        FfmV2.duckdb_v2_value_destroy(value);
                    } catch (SQLException e) {
                        // nothing else can be done
                    }
                }
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_QUERY_BINDER, "Java callback system error");
        }
    }

    @SuppressWarnings("unused")
    private static void tableInitGlobal(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment userPtr = Ffm.outPtr(a);
            Capi.duckdb_v2_data_source_init_global_get_user_data(info, userPtr, Ffm.NULL);
            TableUser user = user(userPtr.get(ADDRESS, 0));
            if (user == null || user.callback == null) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Table function callback not found");
                return;
            }
            InitInfo init = new InitInfo();
            init.global = info;
            ByteBuffer infoBuf = token(a, init);
            try {
                user.callback.executeGlobalInit(infoBuf);
            } finally {
                untoken(infoBuf);
            }
            if (init.hasError) {
                setCallbackError(err, ERROR_INPUT_INVALID, init.error);
                return;
            }
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_init_global_set_global_state(
                info, opaque(a, new State(init.initData)), callErr);
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, callErr));
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_INPUT_INVALID, "Java callback system error");
        }
    }

    @SuppressWarnings("unused")
    private static void tableInitLocal(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment userPtr = Ffm.outPtr(a);
            Capi.duckdb_v2_data_source_init_local_get_user_data(info, userPtr, Ffm.NULL);
            TableUser user = user(userPtr.get(ADDRESS, 0));
            if (user == null || user.callback == null) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Table function callback not found");
                return;
            }
            InitInfo init = new InitInfo();
            init.local = info;
            ByteBuffer infoBuf = token(a, init);
            try {
                user.callback.executeLocalInit(infoBuf);
            } finally {
                untoken(infoBuf);
            }
            if (init.hasError) {
                setCallbackError(err, ERROR_INPUT_INVALID, init.error);
                return;
            }
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_init_local_set_local_state(info, opaque(a, new State(init.initData)),
                                                                              callErr);
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, callErr));
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_INPUT_INVALID, "Java callback system error");
        }
    }

    @SuppressWarnings("unused")
    private static void tableExec(MemorySegment info, MemorySegment context, MemorySegment err) {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment userPtr = Ffm.outPtr(a);
            Capi.duckdb_v2_data_source_exec_get_user_data(info, userPtr, Ffm.NULL);
            TableUser user = user(userPtr.get(ADDRESS, 0));
            if (user == null || user.callback == null) {
                setCallbackError(err, ERROR_INPUT_INVALID, "Table function callback not found");
                return;
            }
            MemorySegment output = Ffm.outPtr(a);
            MemorySegment callErr = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_data_source_exec_get_output_chunk(info, output, callErr);
            if (state != Ffm.ERROR_NONE) {
                setError(err, Ffm.rawError(state, callErr));
                return;
            }
            FunctionInfo function = new FunctionInfo();
            function.info = info;
            function.hasLocalInit = user.hasLocalInit;
            ByteBuffer infoBuf = token(a, function);
            try {
                user.callback.executeFunction(infoBuf, Ffm.handle(output.get(ADDRESS, 0)));
            } finally {
                untoken(infoBuf);
            }
            if (function.hasError) {
                setCallbackError(err, ERROR_INPUT_INVALID, function.error);
            }
        } catch (Throwable t) {
            setCallbackError(err, ERROR_INPUT_INVALID, "Java callback system error");
        }
    }

    static ByteBuffer duckdb_create_table_function() throws SQLException {
        MemorySegment segment = Arena.ofAuto().allocate(8, 8);
        TOKENS.put(segment.address(), new TableSpec());
        return segment.asByteBuffer();
    }

    static void duckdb_destroy_table_function(ByteBuffer tableFunction) throws SQLException {
        TableSpec spec = get(tableFunction, TableSpec.class, "table function");
        TOKENS.remove(MemorySegment.ofBuffer(tableFunction).address());
        spec.types.destroy();
    }

    static void duckdb_table_function_set_name(ByteBuffer tableFunction, byte[] name) throws SQLException {
        TableSpec spec = get(tableFunction, TableSpec.class, "table function");
        String str = name == null ? "" : new String(name, StandardCharsets.UTF_8);
        if (str.isEmpty()) {
            throw new SQLException("Specified function name must be not empty");
        }
        spec.name = str;
    }

    static void duckdb_table_function_add_parameter(ByteBuffer tableFunction, ByteBuffer logicalType)
        throws SQLException {
        TableSpec spec = get(tableFunction, TableSpec.class, "table function");
        spec.parameters.add(spec.types.copy(logicalType));
    }

    static void duckdb_table_function_add_named_parameter(ByteBuffer tableFunction, byte[] name, ByteBuffer logicalType)
        throws SQLException {
        TableSpec spec = get(tableFunction, TableSpec.class, "table function");
        String str = name == null ? "" : new String(name, StandardCharsets.UTF_8);
        if (str.isEmpty()) {
            throw new SQLException("Specified parameter name must be not empty");
        }
        Ffm.ptrNonNull(logicalType, "logical type");
        for (String existing : spec.namedNames) {
            if (namesEqual(existing, str)) {
                return;
            }
        }
        spec.namedNames.add(str);
        spec.namedTypes.add(spec.types.copy(logicalType));
    }

    static void duckdb_table_function_set_extra_info(ByteBuffer tableFunction, Object callback) throws SQLException {
        if (callback == null) {
            throw new SQLException("Specified callback must be not null");
        }
        get(tableFunction, TableSpec.class, "table function").callback = callback;
    }

    static void duckdb_table_function_set_bind(ByteBuffer tableFunction) throws SQLException {
        get(tableFunction, TableSpec.class, "table function").hasBind = true;
    }

    static void duckdb_table_function_set_init(ByteBuffer tableFunction) throws SQLException {
        get(tableFunction, TableSpec.class, "table function").hasInit = true;
    }

    static void duckdb_table_function_set_local_init(ByteBuffer tableFunction) throws SQLException {
        get(tableFunction, TableSpec.class, "table function").hasLocalInit = true;
    }

    static void duckdb_table_function_set_function(ByteBuffer tableFunction) throws SQLException {
        get(tableFunction, TableSpec.class, "table function").hasFunction = true;
    }

    static void duckdb_table_function_supports_projection_pushdown(ByteBuffer tableFunction, boolean pushdown)
        throws SQLException {
        get(tableFunction, TableSpec.class, "table function").projectionPushdown = pushdown;
    }

    static int duckdb_register_table_function(ByteBuffer connection, ByteBuffer tableFunction) throws SQLException {
        MemorySegment conn = Ffm.ptrNonNull(connection, "connection");
        TableSpec spec = get(tableFunction, TableSpec.class, "table function");
        if (spec.name.isEmpty() || !spec.hasBind || !spec.hasInit || !spec.hasFunction ||
            !(spec.callback instanceof DuckDBTableFunctionWrapper)) {
            return 1;
        }
        for (ByteBuffer parameter : spec.parameters) {
            if (!isValid(parameter)) {
                return 1;
            }
        }
        for (ByteBuffer type : spec.namedTypes) {
            if (!isValid(type)) {
                return 1;
            }
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            if (!ok(Capi.duckdb_v2_connection_get_factory(conn, out, Ffm.NULL))) {
                return 1;
            }
            MemorySegment factory = out.get(ADDRESS, 0);
            if (!ok(Capi.duckdb_v2_table_function_create(factory, out, Ffm.NULL))) {
                return 1;
            }
            MemorySegment function = out.get(ADDRESS, 0);
            try {
                byte[] name = spec.name.getBytes(StandardCharsets.UTF_8);
                if (!ok(Capi.duckdb_v2_table_function_set_name(function, Ffm.bytes(a, name), name.length, Ffm.NULL)) ||
                    !ok(Capi.duckdb_v2_table_function_get_signature(function, out, Ffm.NULL))) {
                    return 1;
                }
                MemorySegment signature = out.get(ADDRESS, 0);
                for (int i = 0; i < spec.parameters.size(); i++) {
                    byte[] paramName = ("col" + i).getBytes(StandardCharsets.UTF_8);
                    if (!ok(Capi.duckdb_v2_function_signature_add_parameter(
                            signature, Ffm.bytes(a, paramName), paramName.length, Ffm.ptr(spec.parameters.get(i)),
                            Ffm.NULL, KIND_POSITIONAL_ONLY, Ffm.NULL))) {
                        return 1;
                    }
                }
                if (!spec.namedNames.isEmpty()) {
                    // the named parameters are checked and cast in the bind callback
                    MemorySegment any = Ffm.outPtr(a);
                    if (!ok(Capi.duckdb_v2_factory_create_type_from_id(factory, TYPE_ID_ANY, Ffm.NULL, Ffm.NULL,
                                                                       Ffm.NULL, 0, any, Ffm.NULL))) {
                        return 1;
                    }
                    int state = Capi.duckdb_v2_function_signature_add_parameter(
                        signature, Ffm.bytes(a, "options".getBytes()), 7, any.get(ADDRESS, 0), Ffm.NULL,
                        KIND_NAMED_VARIADIC, Ffm.NULL);
                    MemorySegment holder = a.allocate(ADDRESS);
                    holder.set(ADDRESS, 0, any.get(ADDRESS, 0));
                    Capi.duckdb_v2_logical_type_destroy(holder);
                    if (!ok(state)) {
                        return 1;
                    }
                }
                // the scan callbacks are set on a data source, the table function keeps a copy of it,
                // data source callbacks get the user data of the table function as the data source has none
                MemorySegment dataSource = Ffm.outPtr(a);
                if (!ok(Capi.duckdb_v2_data_source_create(factory, dataSource, Ffm.NULL))) {
                    return 1;
                }
                try {
                    MemorySegment source = dataSource.get(ADDRESS, 0);
                    if (!ok(Capi.duckdb_v2_data_source_set_init_global_callback(source, TABLE_INIT_GLOBAL_STUB,
                                                                                Ffm.NULL)) ||
                        (spec.hasLocalInit && !ok(Capi.duckdb_v2_data_source_set_init_local_callback(
                                                  source, TABLE_INIT_LOCAL_STUB, Ffm.NULL))) ||
                        !ok(Capi.duckdb_v2_data_source_set_exec_callback(source, TABLE_EXEC_STUB, Ffm.NULL)) ||
                        !ok(Capi.duckdb_v2_table_function_set_bind_callback(function, TABLE_BIND_STUB, Ffm.NULL)) ||
                        !ok(Capi.duckdb_v2_table_function_set_data_source(function, source, Ffm.NULL)) ||
                        !ok(Capi.duckdb_v2_table_function_set_projection_pushdown(function, spec.projectionPushdown,
                                                                                  Ffm.NULL))) {
                        return 1;
                    }
                } finally {
                    Capi.duckdb_v2_data_source_destroy(dataSource);
                }
                // the user data owns the callback and the copies of the types of the named parameters
                TableUser user = new TableUser();
                user.name = spec.name;
                user.callback = (DuckDBTableFunctionWrapper) spec.callback;
                user.hasLocalInit = spec.hasLocalInit;
                for (int i = 0; i < spec.namedNames.size(); i++) {
                    user.namedNames.add(spec.namedNames.get(i));
                    user.namedTypes.add(FfmV2.duckdb_v2_logical_type_copy(spec.namedTypes.get(i)));
                }
                long id = register(user);
                MemorySegment opaque = a.allocate(24, 8);
                opaque.set(ADDRESS, 0, MemorySegment.ofAddress(id));
                opaque.set(ADDRESS, 8, DESTROY_STUB);
                opaque.set(ADDRESS, 16, Ffm.NULL);
                if (!ok(Capi.duckdb_v2_table_function_set_user_data(function, opaque, Ffm.NULL))) {
                    OBJECTS.remove(id);
                    return 1;
                }
                if (!ok(Capi.duckdb_v2_connection_register_table_function(conn, function, Ffm.NULL))) {
                    return 1;
                }
                return 0;
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, function);
                Capi.duckdb_v2_table_function_destroy(holder);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // The bind info, the init info and the function info of the table functions
    // ---------------------------------------------------------------------------------------------------------

    static void duckdb_bind_add_result_column(ByteBuffer bindInfo, byte[] name, ByteBuffer logicalType)
        throws SQLException {
        BindInfo bind = get(bindInfo, BindInfo.class, "table function bind info");
        String str = name == null ? "" : new String(name, StandardCharsets.UTF_8);
        if (str.isEmpty()) {
            throw new SQLException("Specified result column name must be not empty");
        }
        MemorySegment type = FfmTypes.typePtr(logicalType);
        int typeId = FfmTypes.typeId(type);
        if (typeId == FfmTypes.T_INVALID || typeId == FfmTypes.T_ANY) {
            throw new SQLException("Invalid result column type");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_table_function_bind_add_result_column(bind.result, Ffm.bytes(a, name), name.length,
                                                                           type, err),
                      err);
        }
    }

    static long duckdb_bind_get_parameter_count(ByteBuffer bindInfo) throws SQLException {
        return get(bindInfo, BindInfo.class, "table function bind info").positionalCount;
    }

    static ByteBuffer duckdb_bind_get_parameter(ByteBuffer bindInfo, long index) throws SQLException {
        BindInfo bind = get(bindInfo, BindInfo.class, "table function bind info");
        if (index < 0 || index >= bind.positionalCount) {
            return null;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_function_bind_get_arg_value(bind.info, index, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_bind_get_named_parameter(ByteBuffer bindInfo, byte[] name) throws SQLException {
        BindInfo bind = get(bindInfo, BindInfo.class, "table function bind info");
        String str = name == null ? "" : new String(name, StandardCharsets.UTF_8);
        for (int i = 0; i < bind.namedNames.size(); i++) {
            if (!namesEqual(bind.namedNames.get(i), str)) {
                continue;
            }
            ByteBuffer value = bind.namedValues.get(i);
            ByteBuffer type = FfmV2.duckdb_v2_value_get_logical_type(value);
            try (Arena a = Arena.ofConfined()) {
                MemorySegment out = Ffm.outPtr(a);
                MemorySegment err = Ffm.outPtr(a);
                Ffm.check(Capi.duckdb_v2_value_cast(Ffm.ptr(FfmTypes.defaultFactory()), Ffm.ptr(value), Ffm.ptr(type),
                                                    out, err),
                          err);
                return Ffm.handle(out.get(ADDRESS, 0));
            } finally {
                FfmTypes.duckdb_destroy_logical_type(type);
            }
        }
        return null;
    }

    static void duckdb_bind_set_bind_data(ByteBuffer bindInfo, Object bindData) throws SQLException {
        if (bindData == null) {
            throw new SQLException("Specified bind data must be not null");
        }
        get(bindInfo, BindInfo.class, "table function bind info").bindData = bindData;
    }

    static void duckdb_bind_set_cardinality(ByteBuffer bindInfo, long cardinality, boolean isExact)
        throws SQLException {
        BindInfo bind = get(bindInfo, BindInfo.class, "table function bind info");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_table_function_bind_set_cardinality(bind.result, cardinality, isExact, err), err);
        }
    }

    static void duckdb_bind_set_error(ByteBuffer bindInfo, byte[] error) throws SQLException {
        BindInfo bind = get(bindInfo, BindInfo.class, "table function bind info");
        bind.hasError = true;
        bind.error = error == null ? "" : new String(error, StandardCharsets.UTF_8);
    }

    private static Object stateObject(MemorySegment data) {
        Object res = object(data);
        return res instanceof State ? ((State) res).object : null;
    }

    static Object duckdb_init_get_bind_data(ByteBuffer initInfo) throws SQLException {
        InitInfo init = get(initInfo, InitInfo.class, "table function init info");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            int state = init.global.address() != 0
                            ? Capi.duckdb_v2_data_source_init_global_get_bind_data(init.global, out, err)
                            : Capi.duckdb_v2_data_source_init_local_get_bind_data(init.local, out, err);
            Ffm.check(state, err);
            return stateObject(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_init_set_init_data(ByteBuffer initInfo, Object initData) throws SQLException {
        if (initData == null) {
            throw new SQLException("Specified init data must be not null");
        }
        get(initInfo, InitInfo.class, "table function init info").initData = initData;
    }

    static long duckdb_init_get_column_count(ByteBuffer initInfo) throws SQLException {
        InitInfo init = get(initInfo, InitInfo.class, "table function init info");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            int state = init.global.address() != 0
                            ? Capi.duckdb_v2_data_source_init_global_get_column_count(init.global, out, err)
                            : Capi.duckdb_v2_data_source_init_local_get_column_count(init.local, out, err);
            Ffm.check(state, err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static long duckdb_init_get_column_index(ByteBuffer initInfo, long columnIndex) throws SQLException {
        InitInfo init = get(initInfo, InitInfo.class, "table function init info");
        if (columnIndex < 0) {
            return 0;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment count = Ffm.outLong(a);
            MemorySegment idx = Ffm.outLong(a);
            if (init.global.address() != 0) {
                if (Capi.duckdb_v2_data_source_init_global_get_column_count(init.global, count, Ffm.NULL) ==
                        Ffm.ERROR_NONE &&
                    columnIndex < count.get(JAVA_LONG, 0)) {
                    Capi.duckdb_v2_data_source_init_global_get_column_index(init.global, columnIndex, idx, Ffm.NULL);
                }
            } else if (Capi.duckdb_v2_data_source_init_local_get_column_count(init.local, count, Ffm.NULL) ==
                           Ffm.ERROR_NONE &&
                       columnIndex < count.get(JAVA_LONG, 0)) {
                Capi.duckdb_v2_data_source_init_local_get_column_index(init.local, columnIndex, idx, Ffm.NULL);
            }
            return idx.get(JAVA_LONG, 0);
        }
    }

    static void duckdb_init_set_max_threads(ByteBuffer initInfo, long maxThreads) throws SQLException {
        InitInfo init = get(initInfo, InitInfo.class, "table function init info");
        if (init.global.address() == 0) {
            return;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_source_init_global_set_max_threads(init.global, maxThreads, err), err);
        }
    }

    static void duckdb_init_set_error(ByteBuffer initInfo, byte[] error) throws SQLException {
        InitInfo init = get(initInfo, InitInfo.class, "table function init info");
        init.hasError = true;
        init.error = error == null ? "" : new String(error, StandardCharsets.UTF_8);
    }

    static Object duckdb_function_get_bind_data(ByteBuffer functionInfo) throws SQLException {
        FunctionInfo function = get(functionInfo, FunctionInfo.class, "function info");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_source_exec_get_bind_data(function.info, out, err), err);
            return stateObject(out.get(ADDRESS, 0));
        }
    }

    static Object duckdb_function_get_init_data(ByteBuffer functionInfo) throws SQLException {
        FunctionInfo function = get(functionInfo, FunctionInfo.class, "function info");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_source_exec_get_global_state(function.info, out, err), err);
            return stateObject(out.get(ADDRESS, 0));
        }
    }

    static Object duckdb_function_get_local_init_data(ByteBuffer functionInfo) throws SQLException {
        FunctionInfo function = get(functionInfo, FunctionInfo.class, "function info");
        if (!function.hasLocalInit) {
            return null;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_data_source_exec_get_local_state(function.info, out, err), err);
            return stateObject(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_function_set_error(ByteBuffer functionInfo, byte[] error) throws SQLException {
        FunctionInfo function = get(functionInfo, FunctionInfo.class, "function info");
        function.hasError = true;
        function.error = error == null ? "" : new String(error, StandardCharsets.UTF_8);
    }
}
