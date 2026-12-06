import java.sql.*;
import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBDataChunkWriter;
import org.duckdb.DuckDBFunctions;
import org.duckdb.DuckDBTableFunction;
import org.duckdb.DuckDBTableFunctionBindInfo;
import org.duckdb.DuckDBTableFunctionCallInfo;
import org.duckdb.DuckDBTableFunctionInitInfo;

public class Hello {
    public static void main(String[] a) {
        try {
            Class.forName("org.duckdb.DuckDBDriver");
            try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement s = c.createStatement();
                 ResultSet r = s.executeQuery("SELECT 42 AS answer")) {
                while (r.next()) {
                    System.out.println(r.getInt(1));
                }
            }
            checkTimestampNs();
            checkFunctions();
        } catch (Throwable t) {
            // The default uncaught exception handler can fail to print in a native image,
            // masking the real cause, so report it explicitly here.
            for (Throwable e = t; e != null; e = e.getCause()) {
                System.out.println((e == t ? "ERROR: " : "Caused by: ") + e.getClass().getName());
                try {
                    System.out.println("  message: " + e.getMessage());
                    for (StackTraceElement el : e.getStackTrace()) {
                        System.out.println("  at " + el);
                    }
                } catch (Throwable ignored) {
                    System.out.println("  (could not print message/stack trace: " + ignored.getClass().getName() + ")");
                }
            }
            System.exit(1);
        }
    }

    // The functions are called back from the native library
    private static void checkFunctions() throws Exception {
        try (DuckDBConnection c = DriverManager.getConnection("jdbc:duckdb:").unwrap(DuckDBConnection.class);
             Statement s = c.createStatement()) {
            DuckDBFunctions.scalarFunction()
                .withName("java_plus_one")
                .withParameter(Integer.class)
                .withReturnType(Integer.class)
                .withFunction((Function<Integer, Integer>) x -> x + 1)
                .register(c);
            try (ResultSet r = s.executeQuery("SELECT sum(java_plus_one(range::INTEGER)) FROM range(3)")) {
                if (!r.next() || r.getLong(1) != 6) {
                    throw new IllegalStateException("Scalar function result mismatch");
                }
            }
            DuckDBFunctions.tableFunction()
                .withName("java_table")
                .withParameter(int.class)
                .withFunction(new DuckDBTableFunction<Integer, AtomicBoolean, Object>() {
                    @Override
                    public Integer bind(DuckDBTableFunctionBindInfo info) throws Exception {
                        info.addResultColumn("col1", Integer.TYPE).addResultColumn("col2", String.class);
                        return info.getParameter(0).getInt();
                    }

                    @Override
                    public AtomicBoolean init(DuckDBTableFunctionInitInfo info) throws Exception {
                        info.setMaxThreads(1);
                        return new AtomicBoolean(false);
                    }

                    @Override
                    public long apply(DuckDBTableFunctionCallInfo info, DuckDBDataChunkWriter output) throws Exception {
                        Integer bindData = info.getBindData();
                        AtomicBoolean done = info.getInitData();
                        if (done.get()) {
                            return 0;
                        }
                        output.vector(0).setInt(0, bindData);
                        output.vector(1).setString(0, "foo");
                        done.set(true);
                        return 1;
                    }
                })
                .register(c);
            try (ResultSet r = s.executeQuery("SELECT col1, col2 FROM java_table(41)")) {
                if (!r.next() || r.getInt(1) != 41 || !"foo".equals(r.getString(2)) || r.next()) {
                    throw new IllegalStateException("Table function result mismatch");
                }
            }
        }
    }

    private static void checkTimestampNs() throws Exception {
        LocalDateTime expected = LocalDateTime.of(2026, 2, 20, 12, 0, 0, 123456789);
        long expectedNanos = 1771588800123456789L;
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE ns_bind (id INT, ts TIMESTAMP_NS)");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO ns_bind VALUES (?, ?)")) {
                ps.setInt(1, 1);
                ps.setTimestamp(2, Timestamp.valueOf(expected));
                ps.execute();
                ps.setInt(1, 2);
                ps.setObject(2, expected);
                ps.execute();
            }
            try (ResultSet r = s.executeQuery("SELECT epoch_ns(ts), ts FROM ns_bind ORDER BY id")) {
                for (int i = 0; i < 2; i++) {
                    if (!r.next()) {
                        throw new IllegalStateException("TIMESTAMP_NS round trip returned no row " + i);
                    }
                    long actual = r.getLong(1);
                    if (actual != expectedNanos) {
                        throw new IllegalStateException("TIMESTAMP_NS epoch_ns mismatch on row " + i + ": expected " +
                                                        expectedNanos + ", actual " + actual);
                    }
                    LocalDateTime readBack = r.getObject(2, LocalDateTime.class);
                    if (!expected.equals(readBack)) {
                        throw new IllegalStateException("TIMESTAMP_NS read back mismatch on row " + i + ": expected " +
                                                        expected + ", actual " + readBack);
                    }
                }
                if (r.next()) {
                    throw new IllegalStateException("TIMESTAMP_NS round trip returned extra rows");
                }
            }
        }
    }
}
