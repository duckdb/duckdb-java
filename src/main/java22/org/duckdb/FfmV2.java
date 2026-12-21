package org.duckdb;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BOOLEAN;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;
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

/** The bindings that map one to one to the calls of the C API v2. */
final class FfmV2 {
    private FfmV2() {
    }

    private static MemorySegment p(ByteBuffer handle, String what) throws SQLException {
        return Ffm.ptrNonNull(handle, what);
    }

    /** The pointers of the handles, as an array in the native memory. */
    private static MemorySegment ptrs(Arena arena, ByteBuffer[] handles) throws SQLException {
        int count = handles == null ? 0 : handles.length;
        MemorySegment res = arena.allocate(Math.max(1, count) * 8L, 8);
        for (int i = 0; i < count; i++) {
            res.setAtIndex(ADDRESS, i, p(handles[i], "handle"));
        }
        return res;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Connections
    // ---------------------------------------------------------------------------------------------------------

    static void duckdb_v2_connection_interrupt(ByteBuffer conn) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_interrupt(p(conn, "connection"), err), err);
        }
    }

    static QueryProgress duckdb_v2_connection_progress_get(ByteBuffer conn) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            MemorySegment percentage = a.allocate(JAVA_DOUBLE);
            percentage.set(JAVA_DOUBLE, 0, -1);
            MemorySegment rows = Ffm.outLong(a);
            MemorySegment total = Ffm.outLong(a);
            Ffm.check(Capi.duckdb_v2_connection_progress_get(p(conn, "connection"), percentage, rows, total, err), err);
            return new QueryProgress(percentage.get(JAVA_DOUBLE, 0), rows.get(JAVA_LONG, 0), total.get(JAVA_LONG, 0));
        }
    }

    static ByteBuffer duckdb_v2_connection_create(ByteBuffer instance) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_create(p(instance, "instance"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_connection_destroy(ByteBuffer conn) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(conn, "connection"));
            Capi.duckdb_v2_connection_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_connection_get_factory(ByteBuffer conn) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_get_factory(p(conn, "connection"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_connection_get_config(ByteBuffer conn) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_get_config(p(conn, "connection"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Parsing and statements
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_v2_parse_sql(ByteBuffer conn, byte[] sql) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_parse_sql(p(conn, "connection"), Ffm.bytes(a, sql), Ffm.len(sql), false, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_statement_iterator_next(ByteBuffer iterator) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_statement_iterator_next(p(iterator, "statement iterator"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_statement_iterator_destroy(ByteBuffer iterator) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(iterator, "statement iterator"));
            Capi.duckdb_v2_statement_iterator_destroy(holder);
        }
    }

    static void duckdb_v2_sql_statement_destroy(ByteBuffer statement) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(statement, "statement"));
            Capi.duckdb_v2_sql_statement_destroy(holder);
        }
    }

    static int duckdb_v2_sql_statement_get_type(ByteBuffer statement) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_sql_statement_get_type(p(statement, "statement"), out, err), err);
            return out.get(JAVA_INT, 0);
        }
    }

    static long duckdb_v2_sql_statement_get_parameter_count(ByteBuffer statement) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_sql_statement_get_parameter_count(p(statement, "statement"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_v2_prepared_statement_create(ByteBuffer conn, ByteBuffer statement,
                                                          boolean requireCacheable) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_prepared_statement_create(p(conn, "connection"), p(statement, "statement"),
                                                               requireCacheable, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_prepared_statement_destroy(ByteBuffer prepared) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(prepared, "prepared statement"));
            Capi.duckdb_v2_prepared_statement_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_prepared_statement_execute(ByteBuffer prepared, ByteBuffer[] values)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            int count = values == null ? 0 : values.length;
            Ffm.check(Capi.duckdb_v2_prepared_statement_execute(p(prepared, "prepared statement"), Ffm.NULL, Ffm.NULL,
                                                                ptrs(a, values), count, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_statement_execute(ByteBuffer conn, ByteBuffer statement, ByteBuffer[] values)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            int count = values == null ? 0 : values.length;
            Ffm.check(Capi.duckdb_v2_statement_execute(p(conn, "connection"), p(statement, "statement"), Ffm.NULL,
                                                       Ffm.NULL, ptrs(a, values), count, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer[] duckdb_v2_statement_bind(ByteBuffer conn, ByteBuffer statement) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment output = Ffm.outPtr(a);
            MemorySegment parameters = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_statement_bind(p(conn, "connection"), p(statement, "statement"), output,
                                                    parameters, err),
                      err);
            return new ByteBuffer[] {Ffm.handle(output.get(ADDRESS, 0)), Ffm.handle(parameters.get(ADDRESS, 0))};
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Schemas and results
    // ---------------------------------------------------------------------------------------------------------

    static void duckdb_v2_schema_destroy(ByteBuffer schema) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(schema, "schema"));
            Capi.duckdb_v2_schema_destroy(holder);
        }
    }

    static long duckdb_v2_schema_get_count(ByteBuffer schema) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_schema_get_count(p(schema, "schema"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    private static MemorySegment[] schemaField(Arena a, ByteBuffer schema, long index) throws SQLException {
        MemorySegment name = Ffm.outPtr(a);
        MemorySegment nameLen = Ffm.outLong(a);
        MemorySegment type = Ffm.outPtr(a);
        MemorySegment err = Ffm.outPtr(a);
        Ffm.check(Capi.duckdb_v2_schema_get_field(p(schema, "schema"), index, name, nameLen, type, err), err);
        return new MemorySegment[] {name, nameLen, type};
    }

    static byte[] duckdb_v2_schema_get_field_name(ByteBuffer schema, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment[] f = schemaField(a, schema, index);
            return Ffm.toBytes(f[0].get(ADDRESS, 0), f[1].get(JAVA_LONG, 0));
        }
    }

    // the returned type is borrowed from the schema
    static ByteBuffer duckdb_v2_schema_get_field_type(ByteBuffer schema, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment[] f = schemaField(a, schema, index);
            return Ffm.handle(f[2].get(ADDRESS, 0));
        }
    }

    static byte[][] duckdb_v2_schema_get_field_names(ByteBuffer schema) throws SQLException {
        long count = duckdb_v2_schema_get_count(schema);
        byte[][] res = new byte[(int) count][];
        try (Arena a = Arena.ofConfined()) {
            for (int i = 0; i < count; i++) {
                MemorySegment[] f = schemaField(a, schema, i);
                res[i] = Ffm.toBytes(f[0].get(ADDRESS, 0), f[1].get(JAVA_LONG, 0));
            }
        }
        return res;
    }

    static int[] duckdb_v2_schema_get_field_type_ids(ByteBuffer schema) throws SQLException {
        long count = duckdb_v2_schema_get_count(schema);
        int[] res = new int[(int) count];
        try (Arena a = Arena.ofConfined()) {
            for (int i = 0; i < count; i++) {
                MemorySegment[] f = schemaField(a, schema, i);
                res[i] = FfmTypes.typeId(f[2].get(ADDRESS, 0));
            }
        }
        return res;
    }

    static void duckdb_v2_result_destroy(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(result, "result"));
            Capi.duckdb_v2_result_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_result_get_schema(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_get_schema(p(result, "result"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static int duckdb_v2_result_get_result_type(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_get_result_type(p(result, "result"), out, err), err);
            return out.get(JAVA_INT, 0);
        }
    }

    static int duckdb_v2_result_get_statement_type(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_get_statement_type(p(result, "result"), out, err), err);
            return out.get(JAVA_INT, 0);
        }
    }

    static void duckdb_v2_result_wait(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_wait(p(result, "result"), err), err);
        }
    }

    static long duckdb_v2_result_drain(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_drain(p(result, "result"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_v2_result_step(ByteBuffer result, int[] statusOut) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment chunk = Ffm.outPtr(a);
            MemorySegment status = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_step(p(result, "result"), chunk, status, err), err);
            statusOut[0] = status.get(JAVA_INT, 0);
            return Ffm.handle(chunk.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_result_fetch_chunk(ByteBuffer result) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_result_fetch_chunk(p(result, "result"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Values
    // ---------------------------------------------------------------------------------------------------------

    static void duckdb_v2_value_destroy(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(value, "value"));
            Capi.duckdb_v2_value_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_value_create_null(ByteBuffer factory, ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_null(p(factory, "factory"), FfmTypes.typePtr(type), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_bool(ByteBuffer factory, boolean value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_bool(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_tinyint(ByteBuffer factory, byte value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_tinyint(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_smallint(ByteBuffer factory, short value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_smallint(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_int(ByteBuffer factory, int value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_int(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_bigint(ByteBuffer factory, long value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_bigint(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_float(ByteBuffer factory, float value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_float(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_double(ByteBuffer factory, double value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_double(p(factory, "factory"), value, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_date(ByteBuffer factory, int days) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_date(p(factory, "factory"), days, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_time(ByteBuffer factory, long micros) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_time(p(factory, "factory"), micros, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_timestamp(ByteBuffer factory, long micros) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_timestamp(p(factory, "factory"), micros, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_timestamp_ns(ByteBuffer factory, long nanos) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_timestamp_ns(p(factory, "factory"), nanos, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_timestamp_tz(ByteBuffer factory, long micros) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_timestamp_tz(p(factory, "factory"), micros, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    private static MemorySegment hugeint(Arena a, long lower, long upper) {
        MemorySegment res = a.allocate(16, 8);
        res.set(JAVA_LONG, 0, lower);
        res.set(JAVA_LONG, 8, upper);
        return res;
    }

    static ByteBuffer duckdb_v2_value_create_hugeint(ByteBuffer factory, long lower, long upper) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_hugeint(p(factory, "factory"), hugeint(a, lower, upper), out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_uuid(ByteBuffer factory, long lower, long upper) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_uuid(p(factory, "factory"), hugeint(a, lower, upper), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_interval(ByteBuffer factory, int months, int days, long micros)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            // duckdb_v2_interval_t: int32 months, int32 days, int64 micros
            MemorySegment interval = a.allocate(16, 8);
            interval.set(JAVA_INT, 0, months);
            interval.set(JAVA_INT, 4, days);
            interval.set(JAVA_LONG, 8, micros);
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_interval(p(factory, "factory"), interval, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_decimal(ByteBuffer factory, long lower, long upper, int width, int scale)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_decimal(p(factory, "factory"), hugeint(a, lower, upper), width, scale,
                                                          out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_varchar(ByteBuffer factory, byte[] value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_varchar(p(factory, "factory"), Ffm.bytes(a, value), Ffm.len(value),
                                                          out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_blob(ByteBuffer factory, byte[] value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(
                Capi.duckdb_v2_value_create_blob(p(factory, "factory"), Ffm.bytes(a, value), Ffm.len(value), out, err),
                err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_list(ByteBuffer factory, ByteBuffer childType, ByteBuffer[] children)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_list(p(factory, "factory"), FfmTypes.typePtr(childType),
                                                       ptrs(a, children), children.length, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_struct(ByteBuffer factory, byte[][] names, ByteBuffer[] children)
        throws SQLException {
        if (names.length != children.length) {
            throw new SQLException("Struct names and values count mismatch");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            MemorySegment namePtrs = a.allocate(Math.max(1, names.length) * 8L, 8);
            MemorySegment nameLens = a.allocate(Math.max(1, names.length) * 8L, 8);
            for (int i = 0; i < names.length; i++) {
                namePtrs.setAtIndex(ADDRESS, i, Ffm.bytes(a, names[i]));
                nameLens.setAtIndex(JAVA_LONG, i, Ffm.len(names[i]));
            }
            Ffm.check(Capi.duckdb_v2_value_create_struct(p(factory, "factory"), namePtrs, nameLens, ptrs(a, children),
                                                         children.length, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_map(ByteBuffer factory, ByteBuffer keyType, ByteBuffer valueType,
                                                 ByteBuffer[] keys, ByteBuffer[] values) throws SQLException {
        if (keys.length != values.length) {
            throw new SQLException("Map keys and values count mismatch");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_map(p(factory, "factory"), FfmTypes.typePtr(keyType),
                                                      FfmTypes.typePtr(valueType), ptrs(a, keys), ptrs(a, values),
                                                      keys.length, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_create_type(ByteBuffer factory, ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_create_type(p(factory, "factory"), FfmTypes.typePtr(type), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static byte[] duckdb_v2_value_to_string(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment len = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            MemorySegment v = p(value, "value");
            Ffm.check(Capi.duckdb_v2_value_to_string(v, Ffm.NULL, 0, len, err), err);
            long length = len.get(JAVA_LONG, 0);
            MemorySegment text = a.allocate(length + 1);
            Ffm.check(Capi.duckdb_v2_value_to_string(v, text, length + 1, len, err), err);
            return Ffm.toBytes(text, len.get(JAVA_LONG, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_variant_to_value(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_variant_to_value(p(value, "value"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_get_logical_type(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_get_logical_type(p(value, "value"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_value_get_type(ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_value_get_type(p(value, "value"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Types
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_v2_factory_create_type_from_text(ByteBuffer factory, byte[] text) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_factory_create_type_from_text(p(factory, "factory"), Ffm.bytes(a, text),
                                                                   Ffm.len(text), out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static long duckdb_v2_logical_type_get_param_count(ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_logical_type_get_param_count(FfmTypes.typePtr(type), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_v2_logical_type_get_param_value(ByteBuffer type, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment value = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_logical_type_get_param(FfmTypes.typePtr(type), index, name, nameLen, value, err),
                      err);
            return Ffm.handle(value.get(ADDRESS, 0));
        }
    }

    static byte[] duckdb_v2_logical_type_get_param_name(ByteBuffer type, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment value = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_logical_type_get_param(FfmTypes.typePtr(type), index, name, nameLen, value, err),
                      err);
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, value.get(ADDRESS, 0));
            Capi.duckdb_v2_value_destroy(holder);
            long len = nameLen.get(JAVA_LONG, 0);
            if (name.get(ADDRESS, 0).address() == 0 || len == 0) {
                return null;
            }
            return Ffm.toBytes(name.get(ADDRESS, 0), len);
        }
    }

    static ByteBuffer duckdb_v2_logical_type_copy(ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_logical_type_copy(FfmTypes.typePtr(type), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Vectors
    // ---------------------------------------------------------------------------------------------------------

    static void duckdb_v2_vector_flatten(ByteBuffer vector) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_flatten(p(vector, "vector"), err), err);
        }
    }

    static ByteBuffer duckdb_v2_vector_get_value(ByteBuffer vector, long row) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_value(p(vector, "vector"), row, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_vector_set_value(ByteBuffer vector, long row, ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_set_value(p(vector, "vector"), row, p(value, "value"), err), err);
        }
    }

    static void duckdb_v2_vector_set_size(ByteBuffer vector, long size) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_set_size(p(vector, "vector"), size, err), err);
        }
    }

    static long duckdb_v2_vector_get_size(ByteBuffer vector) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_get_size(p(vector, "vector"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static void duckdb_v2_vector_cast(ByteBuffer factory, ByteBuffer source, ByteBuffer target) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment converted = a.allocate(JAVA_BOOLEAN);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_vector_cast(p(factory, "factory"), p(source, "vector"), p(target, "vector"), 0,
                                                 converted, Ffm.NULL, err),
                      err);
        }
    }

    /**
     * The strings (BLOBs) of the rows of the vector data that do not fit into the 16 bytes of the entry: the length
     * is followed by a prefix and the pointer to the bytes.
     */
    static byte[] duckdb_v2_vector_get_long_strings(ByteBuffer data, int[] rows, int count, int[] offsetsOut)
        throws SQLException {
        MemorySegment base = MemorySegment.ofBuffer(data);
        long total = 0;
        for (int i = 0; i < count; i++) {
            offsetsOut[i] = (int) total;
            total += Integer.toUnsignedLong(base.get(JAVA_INT, (long) rows[i] * 16));
            if (total > Integer.MAX_VALUE) {
                throw new SQLException("The strings of the vector are too large");
            }
        }
        offsetsOut[count] = (int) total;
        byte[] res = new byte[(int) total];
        for (int i = 0; i < count; i++) {
            long entry = (long) rows[i] * 16;
            int len = base.get(JAVA_INT, entry);
            MemorySegment bytes = MemorySegment.ofAddress(base.get(JAVA_LONG, entry + 8)).reinterpret(len);
            MemorySegment.copy(bytes, JAVA_BYTE, 0, res, offsetsOut[i], len);
        }
        return res;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Column data collections and appending
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_v2_column_data_collection_create(ByteBuffer factory, ByteBuffer[] types)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            MemorySegment typePtrs = a.allocate(Math.max(1, types.length) * 8L, 8);
            for (int i = 0; i < types.length; i++) {
                typePtrs.setAtIndex(ADDRESS, i, FfmTypes.typePtr(types[i]));
            }
            Ffm.check(
                Capi.duckdb_v2_column_data_collection_create(p(factory, "factory"), typePtrs, types.length, out, err),
                err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_column_data_collection_destroy(ByteBuffer collection) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(collection, "collection"));
            Capi.duckdb_v2_column_data_collection_destroy(holder);
        }
    }

    static void duckdb_v2_column_data_collection_clear(ByteBuffer collection) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_data_collection_clear(p(collection, "collection"), err), err);
        }
    }

    static long duckdb_v2_column_data_collection_row_count(ByteBuffer collection) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_data_collection_row_count(p(collection, "collection"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_v2_column_data_collection_append_state_create(ByteBuffer collection) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_data_collection_append_state_create(p(collection, "collection"), out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_column_data_collection_append_state_destroy(ByteBuffer state) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(state, "append state"));
            Capi.duckdb_v2_column_data_collection_append_state_destroy(holder);
        }
    }

    static void duckdb_v2_column_data_collection_append(ByteBuffer collection, ByteBuffer state, ByteBuffer chunk)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_data_collection_append(p(collection, "collection"),
                                                                   p(state, "append state"), p(chunk, "chunk"), err),
                      err);
        }
    }

    static void duckdb_v2_statement_add_collection(ByteBuffer statement, byte[] name, ByteBuffer collection,
                                                   byte[][] columnNames) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            MemorySegment namePtrs = a.allocate(Math.max(1, columnNames.length) * 8L, 8);
            MemorySegment nameLens = a.allocate(Math.max(1, columnNames.length) * 8L, 8);
            for (int i = 0; i < columnNames.length; i++) {
                namePtrs.setAtIndex(ADDRESS, i, Ffm.bytes(a, columnNames[i]));
                nameLens.setAtIndex(JAVA_LONG, i, Ffm.len(columnNames[i]));
            }
            Ffm.check(Capi.duckdb_v2_statement_add_collection(p(statement, "statement"), Ffm.bytes(a, name),
                                                              Ffm.len(name), p(collection, "collection"), namePtrs,
                                                              nameLens, columnNames.length, err),
                      err);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Environments, instances and configuration
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_v2_environment_create() throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_environment_create(out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_environment_destroy(ByteBuffer environment) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(environment, "environment"));
            Capi.duckdb_v2_environment_destroy(holder);
        }
    }

    private static MemorySegment byteArrays(Arena a, byte[][] arrays) {
        MemorySegment res = a.allocate(Math.max(1, arrays.length) * 8L, 8);
        for (int i = 0; i < arrays.length; i++) {
            res.setAtIndex(ADDRESS, i, Ffm.bytes(a, arrays[i]));
        }
        return res;
    }

    private static MemorySegment lengths(Arena a, byte[][] arrays) {
        MemorySegment res = a.allocate(Math.max(1, arrays.length) * 8L, 8);
        for (int i = 0; i < arrays.length; i++) {
            res.setAtIndex(JAVA_LONG, i, Ffm.len(arrays[i]));
        }
        return res;
    }

    static ByteBuffer duckdb_v2_instance_create_with_options(ByteBuffer environment, byte[][] names, byte[][] values)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_instance_create_with_options(p(environment, "environment"), byteArrays(a, names),
                                                                  lengths(a, names), byteArrays(a, values),
                                                                  lengths(a, values), names.length, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    /** The initializer of the instance that is being opened by the current thread. */
    private static final ThreadLocal<DuckDBInstanceInit> INSTANCE_INIT = new ThreadLocal<>();

    private static final MemorySegment INSTANCE_INIT_STUB = initStub();

    private static MemorySegment initStub() {
        try {
            MethodHandle target = MethodHandles.lookup().findStatic(
                FfmV2.class, "instanceInit",
                MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class));
            return Ffm.LINKER.upcallStub(target, FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS), Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // The callback of the C API: the instance is borrowed, err is a slot of the error info that is set on failure
    @SuppressWarnings("unused")
    private static void instanceInit(MemorySegment instance, MemorySegment userData, MemorySegment err) {
        DuckDBInstanceInit init = INSTANCE_INIT.get();
        try {
            init.init(Ffm.handle(instance));
        } catch (Throwable t) {
            // the message of the error is without the type, the type is DATABASE_CATALOG
            FfmFunctions.setCallbackError(err, 6001, String.valueOf(t.getMessage()));
        }
    }

    static ByteBuffer duckdb_v2_instance_open_shared(ByteBuffer environment, byte[] path, byte[][] names,
                                                     byte[][] values, DuckDBInstanceInit init) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            INSTANCE_INIT.set(init);
            try {
                Ffm.check(Capi.duckdb_v2_instance_open_shared(
                              p(environment, "environment"), Ffm.bytes(a, path), Ffm.len(path), byteArrays(a, names),
                              lengths(a, names), byteArrays(a, values), lengths(a, values), names.length,
                              init == null ? Ffm.NULL : INSTANCE_INIT_STUB, Ffm.NULL, out, err),
                          err);
            } finally {
                INSTANCE_INIT.remove();
            }
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_instance_attach(ByteBuffer instance, byte[] name, byte[] path, boolean makeDefault)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_instance_attach(p(instance, "instance"),
                                                     name == null ? Ffm.NULL : Ffm.bytes(a, name), Ffm.len(name),
                                                     Ffm.bytes(a, path), Ffm.len(path), Ffm.NULL, makeDefault, err),
                      err);
        }
    }

    static void duckdb_v2_instance_destroy(ByteBuffer instance) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(instance, "instance"));
            Capi.duckdb_v2_instance_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_instance_get_config(ByteBuffer instance) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_instance_get_config(p(instance, "instance"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_config_set_option_text(ByteBuffer config, byte[] name, byte[] value, int scope)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_config_set_option_text(p(config, "config"), Ffm.bytes(a, name), Ffm.len(name),
                                                            Ffm.bytes(a, value), Ffm.len(value), scope, err),
                      err);
        }
    }

    static void duckdb_v2_config_set_option_value(ByteBuffer config, byte[] name, ByteBuffer value, int scope)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_config_set_option_value(p(config, "config"), Ffm.bytes(a, name), Ffm.len(name),
                                                             p(value, "value"), scope, err),
                      err);
        }
    }

    static long duckdb_v2_config_get_option_count(ByteBuffer config) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_config_get_option_count(p(config, "config"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static ByteBuffer duckdb_v2_config_get_option_by_index(ByteBuffer config, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_config_get_option_by_index(p(config, "config"), index, out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static byte[] duckdb_v2_option_get_name(ByteBuffer option) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment len = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_option_get_name(p(option, "option"), name, len, err), err);
            return Ffm.toBytes(name.get(ADDRESS, 0), len.get(JAVA_LONG, 0));
        }
    }

    static boolean duckdb_v2_option_supports_scope(ByteBuffer option, int scope) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_option_supports_scope(p(option, "option"), scope, out, err), err);
            return out.get(JAVA_BOOLEAN, 0);
        }
    }

    static void duckdb_v2_option_destroy(ByteBuffer option) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(option, "option"));
            Capi.duckdb_v2_option_destroy(holder);
        }
    }

    static ByteBuffer duckdb_v2_config_get_option_value_scoped(ByteBuffer config, byte[] name, int[] scopeOut)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment scope = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_config_get_option_value(p(config, "config"), Ffm.bytes(a, name), Ffm.len(name),
                                                             out, scope, err),
                      err);
            if (scopeOut != null) {
                scopeOut[0] = scope.get(JAVA_INT, 0);
            }
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static ByteBuffer duckdb_v2_config_get_option_value(ByteBuffer config, byte[] name) throws SQLException {
        return duckdb_v2_config_get_option_value_scoped(config, name, null);
    }

    static int duckdb_v2_config_get_bool_option(ByteBuffer config, byte[] name) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment value = Ffm.outPtr(a);
            MemorySegment scope = Ffm.outInt(a);
            MemorySegment err = Ffm.outPtr(a);
            int state = Capi.duckdb_v2_config_get_option_value(p(config, "config"), Ffm.bytes(a, name), Ffm.len(name),
                                                               value, scope, err);
            if (state != Ffm.ERROR_NONE) {
                Ffm.error(state, err);
                return -1;
            }
            MemorySegment v = value.get(ADDRESS, 0);
            try {
                MemorySegment res = a.allocate(JAVA_BOOLEAN);
                if (Capi.duckdb_v2_value_get_bool(v, res, Ffm.NULL) != Ffm.ERROR_NONE) {
                    return -1;
                }
                return res.get(JAVA_BOOLEAN, 0) ? 1 : 0;
            } finally {
                MemorySegment holder = a.allocate(ADDRESS);
                holder.set(ADDRESS, 0, v);
                Capi.duckdb_v2_value_destroy(holder);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Custom options
    // ---------------------------------------------------------------------------------------------------------

    static ByteBuffer duckdb_v2_custom_option_create(ByteBuffer factory) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_custom_option_create(p(factory, "factory"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_custom_option_destroy(ByteBuffer option) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(option, "custom option"));
            Capi.duckdb_v2_custom_option_destroy(holder);
        }
    }

    static void duckdb_v2_custom_option_set_name(ByteBuffer option, byte[] name) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_custom_option_set_name(p(option, "custom option"), Ffm.bytes(a, name),
                                                            Ffm.len(name), err),
                      err);
        }
    }

    static void duckdb_v2_custom_option_set_type(ByteBuffer option, ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_custom_option_set_type(p(option, "custom option"), FfmTypes.typePtr(type), err),
                      err);
        }
    }

    static void duckdb_v2_custom_option_set_default_value(ByteBuffer option, ByteBuffer value) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(
                Capi.duckdb_v2_custom_option_set_default_value(p(option, "custom option"), p(value, "value"), err),
                err);
        }
    }

    static void duckdb_v2_custom_option_set_description(ByteBuffer option, byte[] description) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_custom_option_set_description(
                          p(option, "custom option"), Ffm.bytes(a, description), Ffm.len(description), err),
                      err);
        }
    }

    static void duckdb_v2_custom_option_set_default_scope(ByteBuffer option, int scope) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_custom_option_set_default_scope(p(option, "custom option"), scope, err), err);
        }
    }

    static void duckdb_v2_custom_option_set_supports_scope(ByteBuffer option, int scope, boolean supported)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(
                Capi.duckdb_v2_custom_option_set_supports_scope(p(option, "custom option"), scope, supported, err),
                err);
        }
    }

    static void duckdb_v2_connection_register_custom_option(ByteBuffer conn, ByteBuffer option) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_register_custom_option(p(conn, "connection"),
                                                                       p(option, "custom option"), err),
                      err);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Profiling
    // ---------------------------------------------------------------------------------------------------------

    private static final ThreadLocal<byte[][]> TEXT_SINK = new ThreadLocal<>();

    private static final MemorySegment TEXT_SINK_STUB = textSinkStub();

    private static MemorySegment textSinkStub() {
        try {
            MethodHandle target =
                MethodHandles.lookup().findStatic(FfmV2.class, "textSink",
                                                  MethodType.methodType(void.class, MemorySegment.class, long.class,
                                                                        MemorySegment.class, MemorySegment.class));
            return Ffm.LINKER.upcallStub(target, FunctionDescriptor.ofVoid(ADDRESS, JAVA_LONG, ADDRESS, ADDRESS),
                                         Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @SuppressWarnings("unused")
    private static void textSink(MemorySegment text, long length, MemorySegment userData, MemorySegment err) {
        TEXT_SINK.get()[0] = Ffm.toBytes(text, length);
    }

    static byte[] duckdb_v2_connection_get_profiling_information(ByteBuffer conn, byte[] format) throws SQLException {
        byte[][] holder = new byte[1][];
        TEXT_SINK.set(holder);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_connection_get_profiling_information(
                          p(conn, "connection"), Ffm.bytes(a, format), Ffm.len(format), TEXT_SINK_STUB, Ffm.NULL, err),
                      err);
        } finally {
            TEXT_SINK.remove();
        }
        return holder[0] == null ? new byte[0] : holder[0];
    }

    static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Value casts
    // ---------------------------------------------------------------------------------------------------------

    // The value and the type are borrowed for the call, the returned value is owned by the caller
    static ByteBuffer duckdb_v2_value_cast(ByteBuffer factory, ByteBuffer value, ByteBuffer type) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(
                Capi.duckdb_v2_value_cast(p(factory, "factory"), p(value, "value"), FfmTypes.typePtr(type), out, err),
                err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Qualified names and table descriptions
    // ---------------------------------------------------------------------------------------------------------

    private static void destroy(ByteBuffer handle, String what, java.util.function.Consumer<MemorySegment> destroy)
        throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment holder = a.allocate(ADDRESS);
            holder.set(ADDRESS, 0, p(handle, what));
            destroy.accept(holder);
        }
    }

    // The parts are ordered outermost first, the returned name is owned by the caller
    static ByteBuffer duckdb_v2_qname_create(byte[][] parts) throws SQLException {
        byte[][] values = parts == null ? new byte[0][] : parts;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_qname_create(byteArrays(a, values), lengths(a, values), values.length, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_qname_destroy(ByteBuffer qname) throws SQLException {
        destroy(qname, "qualified name", Capi::duckdb_v2_qname_destroy);
    }

    static long duckdb_v2_qname_get_part_count(ByteBuffer qname) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_qname_get_part_count(p(qname, "qualified name"), out, err), err);
            return out.get(JAVA_LONG, 0);
        }
    }

    static byte[] duckdb_v2_qname_get_part(ByteBuffer qname, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment part = Ffm.outPtr(a);
            MemorySegment partLen = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_qname_get_part(p(qname, "qualified name"), index, part, partLen, err), err);
            return Ffm.toBytes(part.get(ADDRESS, 0), partLen.get(JAVA_LONG, 0));
        }
    }

    // The name as SQL text, its parts are quoted where the identifiers require it
    static byte[] duckdb_v2_qname_render(ByteBuffer qname) throws SQLException {
        MemorySegment name = p(qname, "qualified name");
        try (Arena a = Arena.ofConfined()) {
            MemorySegment length = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_qname_render(name, Ffm.NULL, 0, length, err), err);
            long capacity = length.get(JAVA_LONG, 0) + 1;
            MemorySegment text = a.allocate(capacity);
            Ffm.check(Capi.duckdb_v2_qname_render(name, text, capacity, length, err), err);
            return Ffm.toBytes(text, length.get(JAVA_LONG, 0));
        }
    }

    // The name is resolved like the same name in SQL, the returned description is owned by the caller
    static ByteBuffer duckdb_v2_connection_describe_table(ByteBuffer conn, ByteBuffer qname) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(
                Capi.duckdb_v2_connection_describe_table(p(conn, "connection"), p(qname, "qualified name"), out, err),
                err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_table_description_destroy(ByteBuffer description) throws SQLException {
        destroy(description, "table description", Capi::duckdb_v2_table_description_destroy);
    }

    // The resolved name of the table, the returned name is owned by the caller
    static ByteBuffer duckdb_v2_table_description_get_qname(ByteBuffer description) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_table_description_get_qname(p(description, "table description"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    // All the columns are counted, the generated columns included
    static long duckdb_v2_table_description_get_column_count(ByteBuffer description) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_table_description_get_column_count(p(description, "table description"), out, err),
                      err);
            return out.get(JAVA_LONG, 0);
        }
    }

    // The returned column description is owned by the caller
    static ByteBuffer duckdb_v2_table_description_get_column(ByteBuffer description, long index) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_table_description_get_column(p(description, "table description"), index, out, err),
                      err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static void duckdb_v2_column_description_destroy(ByteBuffer column) throws SQLException {
        destroy(column, "column description", Capi::duckdb_v2_column_description_destroy);
    }

    static byte[] duckdb_v2_column_description_get_name(ByteBuffer column) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment name = Ffm.outPtr(a);
            MemorySegment nameLen = Ffm.outLong(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_description_get_name(p(column, "column description"), name, nameLen, err),
                      err);
            return Ffm.toBytes(name.get(ADDRESS, 0), nameLen.get(JAVA_LONG, 0));
        }
    }

    // The returned type is borrowed from the column description and must not be destroyed
    static ByteBuffer duckdb_v2_column_description_get_type(ByteBuffer column) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_description_get_type(p(column, "column description"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    static boolean duckdb_v2_column_description_has_default(ByteBuffer column) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_description_has_default(p(column, "column description"), out, err), err);
            return out.get(JAVA_BOOLEAN, 0);
        }
    }

    static boolean duckdb_v2_column_description_has_generated(ByteBuffer column) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(JAVA_BOOLEAN);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_column_description_has_generated(p(column, "column description"), out, err), err);
            return out.get(JAVA_BOOLEAN, 0);
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Object cache
    // ---------------------------------------------------------------------------------------------------------

    // The returned object cache is borrowed from the instance and must not be destroyed
    static ByteBuffer duckdb_v2_instance_get_object_cache(ByteBuffer instance) throws SQLException {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_instance_get_object_cache(p(instance, "instance"), out, err), err);
            return Ffm.handle(out.get(ADDRESS, 0));
        }
    }

    /** The bytes of the entries that are being created, by the user data of the create callback. */
    private static final java.util.concurrent.ConcurrentHashMap<Long, byte[]> CACHE_CREATE =
        new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.concurrent.atomic.AtomicLong CACHE_CREATE_ID =
        new java.util.concurrent.atomic.AtomicLong(1);

    private static final MemorySegment CACHE_CREATE_STUB = cacheCreateStub();

    private static MemorySegment cacheCreateStub() {
        try {
            MethodHandle target = MethodHandles.lookup().findStatic(
                FfmV2.class, "cacheCreate",
                MethodType.methodType(void.class, MemorySegment.class, MemorySegment.class, MemorySegment.class,
                                      MemorySegment.class));
            return Ffm.LINKER.upcallStub(target, FunctionDescriptor.ofVoid(ADDRESS, ADDRESS, ADDRESS, ADDRESS),
                                         Arena.global());
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // The callback of the C API. The data of a new entry is a copy of the bytes, the entry is pinned: it is kept for
    // as long as the instance lives.
    @SuppressWarnings("unused")
    private static void cacheCreate(MemorySegment userData, MemorySegment data, MemorySegment sizeBytes,
                                    MemorySegment err) {
        try {
            byte[] bytes = CACHE_CREATE.get(userData.address());
            FfmFunctions.fillOpaque(data, bytes.clone());
            sizeBytes.reinterpret(8).set(JAVA_LONG, 0, 0);
        } catch (Throwable t) {
            // DUCKDB_V2_ERROR_INPUT_INVALID
            FfmFunctions.setCallbackError(err, 2001, String.valueOf(t.getMessage()));
        }
    }

    // Returns the bytes of the entry. The entry is created with the given bytes if there is none, only one of the
    // concurrent calls creates it.
    static byte[] duckdb_v2_object_cache_get_or_create(ByteBuffer cache, byte[] type, byte[] key, byte[] data)
        throws SQLException {
        MemorySegment cachePtr = p(cache, "object cache");
        long id = CACHE_CREATE_ID.getAndIncrement();
        CACHE_CREATE.put(id, data == null ? new byte[0] : data);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment entry = Ffm.outPtr(a);
            MemorySegment err = Ffm.outPtr(a);
            Ffm.check(Capi.duckdb_v2_object_cache_get_or_create(cachePtr, Ffm.bytes(a, type), Ffm.len(type),
                                                                Ffm.bytes(a, key), Ffm.len(key), CACHE_CREATE_STUB,
                                                                MemorySegment.ofAddress(id), entry, err),
                      err);
            try {
                MemorySegment stored = Ffm.outPtr(a);
                Ffm.check(Capi.duckdb_v2_object_cache_entry_get_data(entry.get(ADDRESS, 0), stored, err), err);
                Object bytes = FfmFunctions.objectOf(stored.get(ADDRESS, 0));
                return bytes instanceof byte[] ? ((byte[]) bytes).clone() : null;
            } finally {
                Capi.duckdb_v2_object_cache_entry_destroy(entry);
            }
        } finally {
            CACHE_CREATE.remove(id);
        }
    }
}
