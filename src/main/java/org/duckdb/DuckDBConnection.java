package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.duckdb.DuckDBDriver.JDBC_AUTO_COMMIT;
import static org.duckdb.JdbcUtils.*;

import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import org.duckdb.user.DuckDBMap;
import org.duckdb.user.DuckDBUserArray;
import org.duckdb.user.DuckDBUserStruct;

public final class DuckDBConnection implements java.sql.Connection {

    /** Name of the DuckDB default schema. */
    public static final String DEFAULT_SCHEMA = "main";

    ByteBuffer connRef;
    DuckDBInstances.InstanceRef instanceRef;
    // The config and the factory of the connection, that are borrowed from it
    private ByteBuffer configRef;
    private ByteBuffer factoryRef;
    // The ids of the Arrow streams that are registered with the connection, by the names of their views
    final java.util.HashMap<String, Long> arrowStreams = new java.util.HashMap<>();
    final ReentrantLock connRefLock = new ReentrantLock();
    final LinkedHashSet<DuckDBPendingQuery> pendingQueries = new LinkedHashSet<>();
    final LinkedHashSet<DuckDBPreparedStatement> preparedStatements = new LinkedHashSet<>();
    // The connection has one live result at a time, the queries are run one by one
    final Semaphore queryGate = new Semaphore(1);
    final LinkedHashSet<DuckDBAppender> appenders = new LinkedHashSet<>();
    volatile boolean closing;

    volatile boolean autoCommit;
    volatile boolean transactionRunning;
    final String url;
    private final boolean readOnly;
    private final String sessionInitSQL;

    /**
     * User-supplied identifier for JFR memory monitoring (the value of the
     * {@value DuckDBDriver#JDBC_JFR_MEMORY_MONITOR} property). Either {@code null}
     * (the user did not opt in, or this is the monitor's own internal duplicate
     * connection) or a non-empty string; empty or absent property values are
     * normalised to {@code null} in the constructor.
     */
    final String monitorName;

    /**
     * Native address of the underlying DuckDB instance. Captured once at construction so that
     * {@link #close()} can notify {@link JfrMemoryMonitor} without an additional JNI call
     * and so the JFR event can expose it as a stable per-instance identifier.
     */
    final long dbAddress;

    public static DuckDBConnection newConnection(String url, boolean readOnly, Properties properties) throws Exception {
        return newConnection(url, readOnly, null, properties);
    }

    public static DuckDBConnection newConnection(String url, boolean readOnly, String sessionInitSQL,
                                                 Properties properties) throws SQLException {
        // Ensure the JFR periodic memory-usage event is registered for callers
        // that bypass DuckDBDriver (which also calls this in its static init).
        // Idempotent and a no-op on JVMs without JFR.
        JfrMemoryMonitor.init();
        if (null == properties) {
            properties = new Properties();
        }
        String dbName = dbNameFromUrl(url);
        String autoCommitStr = removeOption(properties, JDBC_AUTO_COMMIT);
        boolean autoCommit = isStringTruish(autoCommitStr, true);
        String monitorName = removeOption(properties, DuckDBDriver.JDBC_JFR_MEMORY_MONITOR);
        String instanceCacheStr = removeOption(properties, DuckDBDriver.JDBC_INSTANCE_CACHE);
        boolean instanceCache = isStringTruish(instanceCacheStr, true);
        DuckDBInstances.Connected connected = DuckDBInstances.startup(dbName, readOnly, properties, instanceCache);
        return new DuckDBConnection(connected, url, readOnly, sessionInitSQL, autoCommit, monitorName);
    }

    private DuckDBConnection(DuckDBInstances.Connected connected, String url, boolean readOnly, String sessionInitSQL,
                             boolean autoCommit, String monitorName) throws SQLException {
        this.connRef = connected.conn;
        this.instanceRef = connected.instanceRef;
        this.url = url;
        this.readOnly = readOnly;
        this.autoCommit = autoCommit;
        this.sessionInitSQL = sessionInitSQL;
        this.monitorName = (monitorName != null && !monitorName.isEmpty()) ? monitorName : null;
        this.dbAddress = connected.instanceRef.address;
        if (this.monitorName != null) {
            JfrMemoryMonitor.connectionOpened(this);
        }
    }

    ByteBuffer config() throws SQLException {
        ByteBuffer res = configRef;
        if (res == null) {
            res = DuckDBBindings.duckdb_v2_connection_get_config(connRef);
            configRef = res;
        }
        return res;
    }

    ByteBuffer factory() throws SQLException {
        ByteBuffer res = factoryRef;
        if (res == null) {
            res = DuckDBBindings.duckdb_v2_connection_get_factory(connRef);
            factoryRef = res;
        }
        return res;
    }

    public Statement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability)
        throws SQLException {
        checkOpen();
        if (resultSetConcurrency == ResultSet.CONCUR_READ_ONLY && resultSetType == ResultSet.TYPE_FORWARD_ONLY) {
            return new DuckDBPreparedStatement(this);
        }
        throw new SQLFeatureNotSupportedException("createStatement");
    }

    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency,
                                              int resultSetHoldability) throws SQLException {
        checkOpen();
        if ((resultSetConcurrency == ResultSet.CONCUR_READ_ONLY && resultSetType == ResultSet.TYPE_FORWARD_ONLY) ||
            readOnly) {
            return new DuckDBPreparedStatement(this, sql);
        }
        throw new SQLFeatureNotSupportedException("prepareStatement");
    }

    public Statement createStatement() throws SQLException {
        return createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
    }

    public DuckDBConnection duplicate() throws SQLException {
        return duplicate(this.monitorName);
    }

    /**
     * Creates a duplicate connection that is invisible to the JFR memory monitor.
     * Used exclusively by the monitor itself to avoid re-entrant lifecycle callbacks.
     */
    DuckDBConnection duplicateForMonitor() throws SQLException {
        return duplicate(null);
    }

    private DuckDBConnection duplicate(String monitorName) throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            DuckDBInstances.Connected dup = DuckDBInstances.connect(this);
            return new DuckDBConnection(dup, url, readOnly, sessionInitSQL, autoCommit, monitorName);
        } finally {
            connRefLock.unlock();
        }
    }

    /**
     * Starts a transaction when the connection is not in the auto-commit mode and has no running transaction, the
     * same as a statement does it before it is executed. It is called by an appender before it writes the rows: the
     * connection is not locked here, a connection that is being closed waits for the lock of the appender.
     */
    void startTransactionIfNeeded() throws SQLException {
        if (autoCommit || transactionRunning) {
            return;
        }
        transactionRunning = true;
        try {
            DuckDBCore.executeSql(this, "BEGIN TRANSACTION");
        } catch (SQLException e) {
            transactionRunning = false;
            throw e;
        }
    }

    public void commit() throws SQLException {
        try (Statement s = createStatement()) {
            s.execute("COMMIT");
            transactionRunning = false;
        }
    }

    public void rollback() throws SQLException {
        try (Statement s = createStatement()) {
            s.execute("ROLLBACK");
            transactionRunning = false;
        }
    }

    public void close() throws SQLException {
        if (isClosed()) {
            return;
        }
        // Notify the memory monitor only from the call that actually performed
        // the disconnect, and after releasing connRefLock so the monitor's own
        // native disconnect does not block the caller under our lock.
        boolean notifyMonitor = false;
        SQLException appenderError = null;
        connRefLock.lock();
        try {
            if (isClosed()) {
                return;
            }

            // Mark this instance as 'closing' to skip untrack logic in
            // prepared statements, that requires connection lock and can
            // cause a deadlock when the statement closure is caused by the
            // connection interrupt called by us.
            this.closing = true;

            // Interrupt running query if any
            try {
                interrupt();
            } catch (SQLException e) {
                // suppress
            }

            // Last pending query created is first deleted
            List<DuckDBPendingQuery> pendingList = new ArrayList<>(pendingQueries);
            Collections.reverse(pendingList);
            for (DuckDBPendingQuery pending : pendingList) {
                pending.close();
            }
            pendingQueries.clear();

            // Last statement created is first deleted
            List<DuckDBPreparedStatement> psList = new ArrayList<>(preparedStatements);
            Collections.reverse(psList);
            for (DuckDBPreparedStatement ps : psList) {
                ps.close();
            }
            preparedStatements.clear();

            // Last appender created is first deleted
            List<DuckDBAppender> appList = new ArrayList<>(appenders);
            Collections.reverse(appList);
            for (DuckDBAppender app : appList) {
                try {
                    app.close();
                } catch (SQLException e) {
                    // the rows of the appender cannot be written, it is reported when the connection is closed
                    if (null == appenderError) {
                        appenderError = e;
                    } else {
                        appenderError.addSuppressed(e);
                    }
                }
            }
            appenders.clear();

            // Arrow streams are owned by their consumers and are not tracked
            // on Java side, last stream created is first closed on native side
            DuckDBNative.duckdb_jdbc_arrow_close_streams(connRef);

            DuckDBInstances.disconnect(connRef, instanceRef);
            connRef = null;
            configRef = null;
            factoryRef = null;
            notifyMonitor = (monitorName != null);
        } finally {
            connRefLock.unlock();
        }
        if (notifyMonitor) {
            try {
                JfrMemoryMonitor.connectionClosed(dbAddress);
            } catch (Throwable t) {
                // The connection is already disconnected at this point; a failure
                // in the monitor teardown must not propagate to close() callers.
            }
        }
        if (null != appenderError) {
            throw appenderError;
        }
    }

    public boolean isClosed() throws SQLException {
        return connRef == null;
    }

    public boolean isValid(int timeout) throws SQLException {
        if (isClosed()) {
            return false;
        }
        // run a query just to be sure
        try (Statement s = createStatement(); ResultSet rs = s.executeQuery("SELECT 42")) {
            return rs.next() && rs.getInt(1) == 42;
        }
    }

    public SQLWarning getWarnings() throws SQLException {
        return null;
    }

    public void clearWarnings() throws SQLException {
    }

    public void setTransactionIsolation(int level) throws SQLException {
        if (level > TRANSACTION_REPEATABLE_READ) {
            throw new SQLFeatureNotSupportedException("setTransactionIsolation");
        }
    }

    public int getTransactionIsolation() throws SQLException {
        return TRANSACTION_REPEATABLE_READ;
    }

    public void setReadOnly(boolean readOnly) throws SQLException {
        if (readOnly != this.readOnly) {
            throw new SQLFeatureNotSupportedException("Can't change read-only status on connection level.");
        }
    }

    public boolean isReadOnly() {
        return readOnly;
    }

    public void setAutoCommit(boolean autoCommit) throws SQLException {
        if (isClosed()) {
            throw createSQLException("Connection was closed", ErrorCode.CONNECTION_CLOSED);
        }

        if (this.autoCommit != autoCommit) {
            this.autoCommit = autoCommit;

            // A running transaction is committed if switched to auto-commit
            if (transactionRunning && autoCommit) {
                this.commit();
            }
        }
        return;
    }

    public boolean getAutoCommit() throws SQLException {
        if (isClosed()) {
            throw createSQLException("Connection was closed", ErrorCode.CONNECTION_CLOSED);
        }
        return this.autoCommit;
    }

    public PreparedStatement prepareStatement(String sql) throws SQLException {
        return prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, 0);
    }

    public DuckDBPreparedStatement prepare(String sql) throws SQLException {
        PreparedStatement ps = prepareStatement(sql);
        return ps.unwrap(DuckDBPreparedStatement.class);
    }

    public DatabaseMetaData getMetaData() throws SQLException {
        checkOpen();
        return new DuckDBDatabaseMetaData(this);
    }

    public void setCatalog(String catalog) throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            DuckDBCore.setCatalog(this, catalog);
        } finally {
            connRefLock.unlock();
        }
    }

    public String getCatalog() throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            return DuckDBCore.getCatalog(this);
        } finally {
            connRefLock.unlock();
        }
    }

    public void setSchema(String schema) throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            DuckDBCore.setSchema(this, schema);
        } finally {
            connRefLock.unlock();
        }
    }

    public String getSchema() throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            return DuckDBCore.getSchema(this);
        } finally {
            connRefLock.unlock();
        }
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        return JdbcUtils.unwrap(this, iface);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
    }

    public void abort(Executor executor) throws SQLException {
        throw new SQLFeatureNotSupportedException("abort");
    }

    public Clob createClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createClob");
    }

    public Blob createBlob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createBlob");
    }

    // less likely to implement this stuff

    public CallableStatement prepareCall(String sql) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall");
    }

    public String nativeSQL(String sql) throws SQLException {
        throw new SQLFeatureNotSupportedException("nativeSQL");
    }

    public Statement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
        return createStatement(resultSetType, resultSetConcurrency, 0);
    }

    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency)
        throws SQLException {
        return prepareStatement(sql, resultSetType, resultSetConcurrency, 0);
    }

    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall");
    }

    public Map<String, Class<?>> getTypeMap() throws SQLException {
        if (isClosed()) {
            throw createSQLException("Connection was closed", ErrorCode.CONNECTION_CLOSED);
        }
        return new HashMap<>();
    }

    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        if (isClosed()) {
            throw createSQLException("Connection was closed", ErrorCode.CONNECTION_CLOSED);
        }
        if (map != null && (map instanceof java.util.HashMap)) {
            // we return an empty Hash map if the user gives this back make sure we accept it.
            if (map.isEmpty()) {
                return;
            }
        }
        throw new SQLFeatureNotSupportedException("setTypeMap");
    }

    public void setHoldability(int holdability) throws SQLException {
        throw new SQLFeatureNotSupportedException("setHoldability");
    }

    public int getHoldability() throws SQLException {
        throw new SQLFeatureNotSupportedException("getHoldability");
    }

    public Savepoint setSavepoint() throws SQLException {
        throw new SQLFeatureNotSupportedException("setSavepoint");
    }

    public Savepoint setSavepoint(String name) throws SQLException {
        throw new SQLFeatureNotSupportedException("setSavepoint");
    }

    public void rollback(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException("rollback");
    }

    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        throw new SQLFeatureNotSupportedException("releaseSavepoint");
    }

    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency,
                                         int resultSetHoldability) throws SQLException {
        throw new SQLFeatureNotSupportedException("prepareCall");
    }

    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        checkOpen();
        if (Statement.NO_GENERATED_KEYS == autoGeneratedKeys) {
            return prepareStatement(sql);
        }
        if (Statement.RETURN_GENERATED_KEYS == autoGeneratedKeys) {
            return new DuckDBPreparedStatement(this, sql, true, null, null);
        }
        throw new SQLFeatureNotSupportedException(
            "prepareStatement(String sql, int autoGeneratedKeys=" + autoGeneratedKeys + ")");
    }

    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        checkOpen();
        if (columnIndexes == null || columnIndexes.length == 0) {
            return prepareStatement(sql);
        }
        return new DuckDBPreparedStatement(this, sql, true, columnIndexes, null);
    }

    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        checkOpen();
        if (columnNames == null || columnNames.length == 0) {
            return prepareStatement(sql);
        }
        return new DuckDBPreparedStatement(this, sql, true, null, columnNames);
    }

    public NClob createNClob() throws SQLException {
        throw new SQLFeatureNotSupportedException("createNClob");
    }

    public SQLXML createSQLXML() throws SQLException {
        throw new SQLFeatureNotSupportedException("createSQLXML"); // hell no
    }

    public void setClientInfo(String name, String value) throws SQLClientInfoException {
        throw new SQLClientInfoException();
    }

    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        throw new SQLClientInfoException();
    }

    public String getClientInfo(String name) throws SQLException {
        throw new SQLFeatureNotSupportedException("getClientInfo");
    }

    public Properties getClientInfo() throws SQLException {
        throw new SQLFeatureNotSupportedException("getClientInfo");
    }

    public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
        checkOpen();
        return new DuckDBUserArray(typeName, elements);
    }

    public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
        checkOpen();
        return new DuckDBUserStruct(typeName, attributes);
    }

    public <K, V> Map<K, V> createMap(String typeName, Map<K, V> map) {
        return new DuckDBMap<>(typeName, map);
    }

    public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
        throw new SQLFeatureNotSupportedException("setNetworkTimeout");
    }

    public int getNetworkTimeout() throws SQLException {
        throw new SQLFeatureNotSupportedException("getNetworkTimeout");
    }

    public DuckDBAppender createAppender(String tableName) throws SQLException {
        return createAppender(null, null, tableName);
    }

    public DuckDBAppender createAppender(String schemaName, String tableName) throws SQLException {
        return createAppender(null, schemaName, tableName);
    }

    public DuckDBAppender createAppender(String catalogName, String schemaName, String tableName) throws SQLException {
        DuckDBAppender appender = new DuckDBAppender(this, catalogName, schemaName, tableName);
        this.appenders.add(appender);
        return appender;
    }

    /**
     * Creates an appender that executes the query with the appended rows, instead of inserting them into a table.
     * The query reads the rows from the table {@code appended_data} with the columns {@code col1}, {@code col2}, ...
     *
     * @see #createQueryAppender(String, String[], String, String[])
     */
    public DuckDBAppender createQueryAppender(String query, String[] columnTypes) throws SQLException {
        return createQueryAppender(query, columnTypes, null, null);
    }

    /**
     * Creates an appender that executes the query with the appended rows, instead of inserting them into a table.
     * The query is an {@code INSERT}, {@code UPDATE}, {@code DELETE} or {@code MERGE INTO} statement without
     * parameters, that reads the appended rows as a table:
     *
     * <pre>{@code
     * try (DuckDBAppender appender = conn.createQueryAppender(
     *          "INSERT INTO tab1 SELECT id, upper(name) FROM rows ON CONFLICT (id) DO UPDATE SET name = excluded.name",
     *          new String[] {"INTEGER", "VARCHAR"}, "rows", new String[] {"id", "name"})) {
     *     appender.beginRow().append(42).append("foo").endRow();
     * }
     * }</pre>
     *
     * <p>The query is executed with the batches of the appended rows: by {@link DuckDBAppender#flush()}, when the
     * appender is closed, and when many rows are appended. A query, which result depends on the other rows of the
     * batch, must be used with the explicit flushes. {@link DuckDBAppender#appendDefault()} is not supported.
     *
     * @param query the query to execute
     * @param columnTypes the types of the columns of the appended rows as SQL text, for example {@code INTEGER},
     *     {@code DECIMAL(18, 3)}, {@code VARCHAR[]} or the name of an {@code ENUM} type
     * @param tableName the name of the table of the appended rows in the query, {@code appended_data} when it is
     *     null
     * @param columnNames the names of the columns of the appended rows in the query, {@code col1}, {@code col2}, ...
     *     when it is null
     */
    public DuckDBAppender createQueryAppender(String query, String[] columnTypes, String tableName,
                                              String[] columnNames) throws SQLException {
        DuckDBAppender appender = new DuckDBAppender(this, query, columnTypes, tableName, columnNames);
        this.appenders.add(appender);
        return appender;
    }

    private static long getArrowStreamAddress(Object arrow_array_stream) {
        try {
            Class<?> arrow_array_stream_class = Class.forName("org.apache.arrow.c.ArrowArrayStream");
            if (!arrow_array_stream_class.isInstance(arrow_array_stream)) {
                throw new RuntimeException("Need to pass an ArrowArrayStream");
            }
            return (Long) arrow_array_stream_class.getMethod("memoryAddress").invoke(arrow_array_stream);

        } catch (IllegalAccessException | InvocationTargetException | NoSuchMethodException | SecurityException |
                 ClassNotFoundException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Register an Arrow stream as a temporary view in this connection
     *
     * <p>Ownership of the stream is taken by the connection, the passed instance is marked as released. The stream
     * can be consumed by a single query only. It is released when it is consumed, when the view is replaced or
     * when the connection is closed.
     *
     * @param name name of the view
     * @param arrow_array_stream an instance of {@link org.apache.arrow.c.ArrowArrayStream}
     */
    public void registerArrowStream(String name, Object arrow_array_stream) {
        try {
            checkOpen();
            long array_stream_address = getArrowStreamAddress(arrow_array_stream);
            connRefLock.lock();
            try {
                checkOpen();
                DuckDBNative.duckdb_jdbc_arrow_register(this, array_stream_address, name);
            } finally {
                connRefLock.unlock();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public String getProfilingInformation(ProfilerPrintFormat format) throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            return DuckDBNative.duckdb_jdbc_get_profiling_information(connRef, format);
        } finally {
            connRefLock.unlock();
        }
    }

    public DuckDBHugeInt createHugeInt(long lower, long upper) throws SQLException {
        return new DuckDBHugeInt(lower, upper);
    }

    public String getSessionInitSQL() throws SQLException {
        return sessionInitSQL;
    }

    void checkOpen() throws SQLException {
        if (isClosed()) {
            throw createSQLException("Connection was closed", ErrorCode.CONNECTION_CLOSED);
        }
    }

    /**
     * This function calls the underlying C++ interrupt function which aborts the query running on this connection.
     */
    void interrupt() throws SQLException {
        if (!connRefLock.isHeldByCurrentThread()) {
            throw createSQLException("Connection lock state error", ErrorCode.CONNECTION_LOCK_STATE);
        }
        checkOpen();
        DuckDBNative.duckdb_jdbc_interrupt(connRef);
    }

    QueryProgress queryProgress() throws SQLException {
        checkOpen();
        connRefLock.lock();
        try {
            checkOpen();
            return DuckDBNative.duckdb_jdbc_query_progress(connRef);
        } finally {
            connRefLock.unlock();
        }
    }
}
