package org.duckdb;

import static org.duckdb.DuckDBBindings.duckdb_bignum_decode;
import static org.duckdb.DuckDBBindings.duckdb_bignum_encode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;

/**
 * Conversions of the BIGNUM values. A DECIMAL wider than 38 digits stores its unscaled value in this form.
 *
 * <p>The storage format of a BIGNUM belongs to the engine and is not interpreted here: the storage bytes are
 * translated on the native side with the {@code duckdb_v2_bignum_decode} and {@code duckdb_v2_bignum_encode}
 * functions of the DuckDB C API. Between the native side and Java the integer is passed as the big-endian
 * two's-complement bytes of a {@link BigInteger}, see {@link BigInteger#toByteArray()}.
 */
final class DuckDBBignum {

    private DuckDBBignum() {
    }

    /**
     * Creates the integer from its two's-complement bytes, this method is also called from the native side.
     */
    static BigInteger toBigInteger(byte[] twosComplement) {
        return new BigInteger(twosComplement);
    }

    /**
     * Creates the decimal from the two's-complement bytes of its unscaled value, this method is also called
     * from the native side.
     */
    static BigDecimal toBigDecimal(byte[] twosComplement, int scale) {
        return new BigDecimal(toBigInteger(twosComplement), scale);
    }

    /**
     * Decodes the storage bytes of a BIGNUM.
     *
     * @throws SQLException if the storage bytes are not valid
     */
    static BigInteger decode(byte[] storage) throws SQLException {
        return toBigInteger(duckdb_bignum_decode(storage));
    }

    /**
     * Encodes the integer into the storage bytes of a BIGNUM.
     *
     * @throws SQLException if the integer is too large for a BIGNUM
     */
    static byte[] encode(BigInteger value) throws SQLException {
        return duckdb_bignum_encode(value.toByteArray());
    }
}
