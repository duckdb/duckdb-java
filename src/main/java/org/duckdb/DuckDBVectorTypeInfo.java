package org.duckdb;

import static org.duckdb.DuckDBBindings.*;
import static org.duckdb.JdbcUtils.createSQLException;

import java.nio.ByteBuffer;
import java.sql.SQLException;

final class DuckDBVectorTypeInfo {
    final DuckDBColumnType columnType;
    final DuckDBBindings.CAPIType capiType;
    final DuckDBBindings.CAPIType storageType;
    final int widthBytes;
    final DuckDBColumnTypeMetaData decimalMeta;

    private DuckDBVectorTypeInfo(DuckDBColumnType columnType, DuckDBBindings.CAPIType capiType,
                                 DuckDBBindings.CAPIType storageType, int widthBytes,
                                 DuckDBColumnTypeMetaData decimalMeta) {
        this.columnType = columnType;
        this.capiType = capiType;
        this.storageType = storageType;
        this.widthBytes = widthBytes;
        this.decimalMeta = decimalMeta;
    }

    static DuckDBVectorTypeInfo fromVector(ByteBuffer vectorRef) throws SQLException {
        ByteBuffer logicalType = duckdb_vector_get_column_type(vectorRef);
        if (logicalType == null) {
            throw createSQLException("Cannot read vector type", ErrorCode.VECTOR_TYPE_READ);
        }

        try {
            DuckDBBindings.CAPIType capiType =
                DuckDBBindings.CAPIType.capiTypeFromTypeId(duckdb_get_type_id(logicalType));
            switch (capiType) {
            case DUCKDB_TYPE_BOOLEAN:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.BOOLEAN, capiType, capiType, 1, null);
            case DUCKDB_TYPE_TINYINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TINYINT, capiType, capiType, 1, null);
            case DUCKDB_TYPE_UTINYINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.UTINYINT, capiType, capiType, 1, null);
            case DUCKDB_TYPE_SMALLINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.SMALLINT, capiType, capiType, 2, null);
            case DUCKDB_TYPE_USMALLINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.USMALLINT, capiType, capiType, 2, null);
            case DUCKDB_TYPE_INTEGER:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.INTEGER, capiType, capiType, 4, null);
            case DUCKDB_TYPE_UINTEGER:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.UINTEGER, capiType, capiType, 4, null);
            case DUCKDB_TYPE_BIGINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.BIGINT, capiType, capiType, 8, null);
            case DUCKDB_TYPE_HUGEINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.HUGEINT, capiType, capiType, 16, null);
            case DUCKDB_TYPE_UBIGINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.UBIGINT, capiType, capiType, 8, null);
            case DUCKDB_TYPE_UHUGEINT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.UHUGEINT, capiType, capiType, 16, null);
            case DUCKDB_TYPE_FLOAT:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.FLOAT, capiType, capiType, 4, null);
            case DUCKDB_TYPE_DOUBLE:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.DOUBLE, capiType, capiType, 8, null);
            case DUCKDB_TYPE_DATE:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.DATE, capiType, capiType, 4, null);
            case DUCKDB_TYPE_TIMESTAMP_S:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TIMESTAMP_S, capiType, capiType, 8, null);
            case DUCKDB_TYPE_TIMESTAMP_MS:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TIMESTAMP_MS, capiType, capiType, 8, null);
            case DUCKDB_TYPE_TIMESTAMP:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TIMESTAMP, capiType, capiType, 8, null);
            case DUCKDB_TYPE_TIMESTAMP_NS:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TIMESTAMP_NS, capiType, capiType, 8, null);
            case DUCKDB_TYPE_TIMESTAMP_TZ:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE, capiType, capiType, 8, null);
            case DUCKDB_TYPE_VARCHAR:
                return new DuckDBVectorTypeInfo(DuckDBColumnType.VARCHAR, capiType, capiType, 16, null);
            case DUCKDB_TYPE_DECIMAL: {
                DuckDBBindings.CAPIType internalType =
                    DuckDBBindings.CAPIType.capiTypeFromTypeId(duckdb_decimal_internal_type(logicalType));
                // decimals wider than 38 digits are stored as BIGNUM blobs that have no fixed size
                boolean wide = internalType == DuckDBBindings.CAPIType.DUCKDB_TYPE_VARINT;
                short typeSize =
                    wide ? DuckDBColumnTypeMetaData.VARIABLE_TYPE_SIZE : (short) (internalType.widthBytes * 8);
                DuckDBColumnTypeMetaData decimalMeta = new DuckDBColumnTypeMetaData(
                    typeSize, duckdb_decimal_width(logicalType), duckdb_decimal_scale(logicalType));
                return new DuckDBVectorTypeInfo(DuckDBColumnType.DECIMAL, capiType, internalType,
                                                (int) internalType.widthBytes, decimalMeta);
            }
            default:
                throw createSQLException("Unsupported scalar function vector type: " + capiType,
                                         ErrorCode.VECTOR_TYPE_UNSUPPORTED);
            }
        } finally {
            duckdb_destroy_logical_type(logicalType);
        }
    }
}
