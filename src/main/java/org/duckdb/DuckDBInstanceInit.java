package org.duckdb;

import java.nio.ByteBuffer;
import java.sql.SQLException;

// the initializer of a new shared instance, called with the instance (that is borrowed for the call)
interface DuckDBInstanceInit {
    void init(ByteBuffer instance) throws SQLException;
}
