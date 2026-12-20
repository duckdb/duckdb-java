package org.duckdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.duckdb.DuckDBBindings.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.locks.ReentrantLock;
import org.duckdb.DuckDBFunctions.FunctionException;

public final class DuckDBWritableVector {
    private static final BigInteger UINT64_MAX = new BigInteger("18446744073709551615");
    private static final ByteOrder NATIVE_ORDER = ByteOrder.nativeOrder();

    private ByteBuffer vectorRef;
    private final ReentrantLock vectorRefLock = new ReentrantLock();
    private final long rowCount;
    private final DuckDBVectorTypeInfo typeInfo;
    private final ByteBuffer data;
    private final ByteBuffer validity;
    private final ReentrantLock validityLock = new ReentrantLock();
    private static final class StringBatchState {
        byte[] payload;
        CharsetEncoder encoder;
    }

    DuckDBWritableVector(ByteBuffer vectorRef, long rowCount) {
        if (vectorRef == null) {
            throw new FunctionException("Invalid vector reference");
        }
        this.vectorRef = vectorRef;
        this.rowCount = rowCount;
        try {
            this.typeInfo = DuckDBVectorTypeInfo.fromVector(vectorRef);
        } catch (java.sql.SQLException exception) {
            throw new FunctionException("Failed to resolve vector type info", exception);
        }
        this.data = duckdb_vector_get_data_zeroed(vectorRef, Math.multiplyExact(rowCount, typeInfo.widthBytes))
                        .order(NATIVE_ORDER);
        duckdb_vector_ensure_validity_writable(vectorRef);
        ByteBuffer validity = duckdb_vector_get_validity(vectorRef, rowCount);
        validity.order(NATIVE_ORDER);
        while (validity.remaining() > 0) {
            validity.putLong(0);
        }
        validity.clear();
        this.validity = validity;
    }

    public DuckDBColumnType getType() {
        return typeInfo.columnType;
    }

    public long rowCount() {
        return rowCount;
    }

    public void setNull(long row) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        setRowValidity(row, false);
    }

    public void setBoolean(long row, boolean value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.BOOLEAN);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.put(checkedRowIndex(row), value ? (byte) 1 : (byte) 0);
        markValid(row);
    }

    public void setByte(long row, byte value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.TINYINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.put(checkedRowIndex(row), value);
        markValid(row);
    }

    public void setShort(long row, short value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.SMALLINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.putShort(checkedByteOffset(row, Short.BYTES), value);
        markValid(row);
    }

    public void setUint8(long row, int value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.UTINYINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        String rangeError = unsignedRangeErrorMessage("UTINYINT", value, 0xFFL);
        if (rangeError != null) {
            throw new FunctionException(rangeError);
        }
        data.put(checkedRowIndex(row), (byte) value);
        markValid(row);
    }

    public void setUint16(long row, int value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.USMALLINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        String rangeError = unsignedRangeErrorMessage("USMALLINT", value, 0xFFFFL);
        if (rangeError != null) {
            throw new FunctionException(rangeError);
        }
        data.putShort(checkedByteOffset(row, Short.BYTES), (short) value);
        markValid(row);
    }

    public void setInt(long row, int value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.INTEGER);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.putInt(checkedByteOffset(row, Integer.BYTES), value);
        markValid(row);
    }

    public void setUint32(long row, long value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.UINTEGER);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        String rangeError = unsignedRangeErrorMessage("UINTEGER", value, 0xFFFFFFFFL);
        if (rangeError != null) {
            throw new FunctionException(rangeError);
        }
        data.putInt(checkedByteOffset(row, Integer.BYTES), (int) value);
        markValid(row);
    }

    public void setLong(long row, long value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.BIGINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.putLong(checkedByteOffset(row, Long.BYTES), value);
        markValid(row);
    }

    public void setHugeInt(long row, BigInteger value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.HUGEINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        DuckDBHugeInt hugeInt;
        try {
            hugeInt = new DuckDBHugeInt(value);
        } catch (java.sql.SQLException exception) {
            throw new FunctionException("Value out of range for HUGEINT: " + value, exception);
        }
        int offset = checkedByteOffset(row, typeInfo.widthBytes);
        data.putLong(offset, hugeInt.lower());
        data.putLong(offset + Long.BYTES, hugeInt.upper());
        markValid(row);
    }

    public void setUHugeInt(long row, BigInteger value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.UHUGEINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        if (value.signum() < 0 || value.compareTo(DuckDBHugeInt.UHUGE_INT_MAX) > 0) {
            throw new FunctionException("Value out of range for UHUGEINT: " + value);
        }
        int offset = checkedByteOffset(row, typeInfo.widthBytes);
        data.putLong(offset, value.longValue());
        data.putLong(offset + Long.BYTES, value.shiftRight(Long.SIZE).longValue());
        markValid(row);
    }

    public void setUint64(long row, BigInteger value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.UBIGINT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        if (value.signum() < 0 || value.compareTo(UINT64_MAX) > 0) {
            throw new FunctionException("Value out of range for UBIGINT: " + value);
        }
        data.putLong(checkedByteOffset(row, Long.BYTES), value.longValue());
        markValid(row);
    }

    public void setFloat(long row, float value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.FLOAT);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.putFloat(checkedByteOffset(row, Float.BYTES), value);
        markValid(row);
    }

    public void setDouble(long row, double value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.DOUBLE);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        data.putDouble(checkedByteOffset(row, Double.BYTES), value);
        markValid(row);
    }

    public void setDate(long row, LocalDate value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.DATE);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        long days = value.toEpochDay();
        if (days < Integer.MIN_VALUE || days > Integer.MAX_VALUE) {
            throw new FunctionException("Value out of range for DATE: " + value);
        }
        data.putInt(checkedByteOffset(row, Integer.BYTES), (int) days);
        markValid(row);
    }

    public void setDate(long row, java.sql.Date value) {
        setDate(row, value == null ? null : DuckDBTimestamp.sqlDateToLocalDate(value));
    }

    public void setDate(long row, java.util.Date value) {
        if (value == null) {
            setNull(row);
            return;
        }
        if (value instanceof java.sql.Date) {
            setDate(row, (java.sql.Date) value);
            return;
        }
        LocalDate localDate = Instant.ofEpochMilli(value.getTime()).atZone(ZoneOffset.UTC).toLocalDate();
        setDate(row, localDate);
    }

    public void setTimestamp(long row, LocalDateTime value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = timestampTypeMismatchMessage(false);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        data.putLong(checkedByteOffset(row, Long.BYTES), encodeLocalDateTime(value));
        markValid(row);
    }

    public void setTimestamp(long row, Timestamp value) {
        if (value == null) {
            setNull(row);
            return;
        }
        if (typeInfo.columnType == DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE) {
            String rowError = rowIndexErrorMessage(row);
            if (rowError != null) {
                throw new IndexOutOfBoundsException(rowError);
            }
            data.putLong(checkedByteOffset(row, Long.BYTES),
                         encodeInstant(DuckDBTimestamp.sqlTimestampToInstant(value)));
            markValid(row);
            return;
        }
        setTimestamp(row, DuckDBTimestamp.sqlTimestampToLocalDateTime(value));
    }

    public void setTimestamp(long row, java.util.Date value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = timestampTypeMismatchMessage(false);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        if (value instanceof Timestamp) {
            setTimestamp(row, (Timestamp) value);
            return;
        }
        data.putLong(checkedByteOffset(row, Long.BYTES), encodeJavaUtilDate(value));
        markValid(row);
    }

    public void setTimestamp(long row, LocalDate value) {
        if (value == null) {
            setNull(row);
            return;
        }
        if (typeInfo.columnType == DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE) {
            String rowError = rowIndexErrorMessage(row);
            if (rowError != null) {
                throw new IndexOutOfBoundsException(rowError);
            }
            Instant instant = value.atStartOfDay(ZoneId.systemDefault()).toInstant();
            data.putLong(checkedByteOffset(row, Long.BYTES), encodeInstant(instant));
            markValid(row);
            return;
        }
        setTimestamp(row, value.atStartOfDay());
    }

    public void setOffsetDateTime(long row, OffsetDateTime value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = timestampTypeMismatchMessage(true);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        data.putLong(
            checkedByteOffset(row, Long.BYTES),
            DuckDBTimestamp.localDateTime2Micros(value.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime()));
        markValid(row);
    }

    public void setBigDecimal(long row, BigDecimal value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.DECIMAL);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        BigDecimal scaled;
        try {
            scaled = value.setScale(typeInfo.decimalMeta.getScale());
        } catch (ArithmeticException e) {
            throw decimalOutOfRange(value, e);
        }
        if (scaled.precision() > typeInfo.decimalMeta.getWidth()) {
            throw decimalOutOfRange(value);
        }
        switch (typeInfo.storageType) {
        case DUCKDB_TYPE_SMALLINT:
            try {
                data.putShort(checkedByteOffset(row, Short.BYTES), scaled.unscaledValue().shortValueExact());
            } catch (ArithmeticException e) {
                throw decimalOutOfRange(value, e);
            }
            break;
        case DUCKDB_TYPE_INTEGER:
            try {
                data.putInt(checkedByteOffset(row, Integer.BYTES), scaled.unscaledValue().intValueExact());
            } catch (ArithmeticException e) {
                throw decimalOutOfRange(value, e);
            }
            break;
        case DUCKDB_TYPE_BIGINT:
            try {
                data.putLong(checkedByteOffset(row, Long.BYTES), scaled.unscaledValue().longValueExact());
            } catch (ArithmeticException e) {
                throw decimalOutOfRange(value, e);
            }
            break;
        case DUCKDB_TYPE_HUGEINT: {
            BigInteger unscaled = scaled.unscaledValue();
            int offset = checkedByteOffset(row, typeInfo.widthBytes);
            data.putLong(offset, unscaled.longValue());
            data.putLong(offset + Long.BYTES, unscaled.shiftRight(Long.SIZE).longValue());
            break;
        }
        case DUCKDB_TYPE_VARINT: {
            byte[] blob;
            try {
                blob = DuckDBBignum.encode(scaled.unscaledValue());
            } catch (java.sql.SQLException e) {
                FunctionException exception = decimalOutOfRange(value);
                exception.initCause(e);
                throw exception;
            }
            checkOpen();
            vectorRefLock.lock();
            try {
                checkOpen();
                duckdb_vector_assign_string_element_len(vectorRef, row, blob);
            } finally {
                vectorRefLock.unlock();
            }
            break;
        }
        default:
            throw new FunctionException("Unsupported DECIMAL storage type: " + typeInfo.storageType);
        }
        markValid(row);
    }

    public void setString(long row, String value) {
        String rowError = rowIndexErrorMessage(row);
        if (rowError != null) {
            throw new IndexOutOfBoundsException(rowError);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.VARCHAR);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (value == null) {
            setNull(row);
            return;
        }
        checkOpen();
        vectorRefLock.lock();
        try {
            checkOpen();
            duckdb_vector_assign_string_element_len(vectorRef, row, value.getBytes(UTF_8));
        } finally {
            vectorRefLock.unlock();
        }
        markValid(row);
    }

    /**
     * Batch variant of {@link #setString(long, String)}: writes {@code values.length} VARCHAR
     * elements starting at {@code rowOffset} using a single JNI call and a single lock, with
     * all values UTF-8 encoded into one payload first. A null element marks the
     * corresponding row as NULL. Semantics are identical to calling
     * {@code setString(rowOffset + i, values[i])} for every element.
     */
    public void setStrings(long rowOffset, String[] values) {
        setStringsWithState(rowOffset, values, new StringBatchState());
    }

    private void setStringsWithState(long rowOffset, String[] values, StringBatchState state) {
        if (values == null) {
            throw new FunctionException("Values array must not be null");
        }
        if (state == null) {
            throw new FunctionException("String batch state must not be null");
        }
        if (rowOffset < 0 || rowOffset > rowCount - values.length) {
            throw new IndexOutOfBoundsException("Row index out of bounds: " + rowOffset + " + " + values.length +
                                                " > " + rowCount);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.VARCHAR);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (values.length == 0) {
            return;
        }
        checkOpen();
        long[] lengths = new long[values.length];
        long requiredBytes = 0;
        for (String value : values) {
            requiredBytes += value == null ? 0 : 4L * value.length();
        }
        if (requiredBytes == 0) {
            requiredBytes = 1;
        }
        vectorRefLock.lock();
        try {
            checkOpen();
            if (state.payload == null || state.payload.length < requiredBytes) {
                int capacity = (int) Math.min(
                    Integer.MAX_VALUE, Math.max(requiredBytes, state.payload == null ? 0 : 2L * state.payload.length));
                state.payload = new byte[capacity];
            }
            int position = 0;
            for (int i = 0; i < values.length; i++) {
                String value = values[i];
                if (value == null) {
                    lengths[i] = -1;
                    continue;
                }
                int start = position;
                position = encodeUtf8(state, position, value);
                lengths[i] = position - start;
            }
            try {
                duckdb_vector_assign_string_elements(vectorRef, rowOffset, state.payload, lengths, position);
            } catch (Exception exception) {
                throw new FunctionException("Failed to assign string batch", exception);
            }
        } finally {
            vectorRefLock.unlock();
        }
    }

    /**
     * Batch variant for producers that already own UTF-8 encoded values. Each non-null element must contain valid
     * UTF-8 bytes; null elements become SQL NULL and empty arrays become empty strings. The arrays are flattened into
     * one payload before a single JNI call, so this method does not cross JNI once per byte array.
     */
    public void setStringUtf8Batch(long rowOffset, byte[][] values) {
        setStringUtf8BatchWithState(rowOffset, values, new StringBatchState());
    }

    private void setStringUtf8BatchWithState(long rowOffset, byte[][] values, StringBatchState state) {
        if (values == null) {
            throw new FunctionException("Values array must not be null");
        }
        if (state == null) {
            throw new FunctionException("String batch state must not be null");
        }
        if (rowOffset < 0 || rowOffset > rowCount - values.length) {
            throw new IndexOutOfBoundsException("Row index out of bounds: " + rowOffset + " + " + values.length +
                                                " > " + rowCount);
        }
        String typeError = typeMismatchMessage(DuckDBColumnType.VARCHAR);
        if (typeError != null) {
            throw new FunctionException(typeError);
        }
        if (values.length == 0) {
            return;
        }
        checkOpen();
        long[] lengths = new long[values.length];
        long requiredBytes = 0;
        for (byte[] value : values) {
            requiredBytes += value == null ? 0 : value.length;
        }
        if (requiredBytes == 0) {
            requiredBytes = 1;
        }
        vectorRefLock.lock();
        try {
            checkOpen();
            if (state.payload == null || state.payload.length < requiredBytes) {
                int capacity = (int) Math.min(
                    Integer.MAX_VALUE, Math.max(requiredBytes, state.payload == null ? 0 : 2L * state.payload.length));
                state.payload = new byte[capacity];
            }
            int position = 0;
            for (int i = 0; i < values.length; i++) {
                byte[] value = values[i];
                if (value == null) {
                    lengths[i] = -1;
                    continue;
                }
                System.arraycopy(value, 0, state.payload, position, value.length);
                position += value.length;
                lengths[i] = value.length;
            }
            try {
                duckdb_vector_assign_string_elements(vectorRef, rowOffset, state.payload, lengths, position);
            } catch (Exception exception) {
                throw new FunctionException("Failed to assign UTF-8 string batch", exception);
            }
        } finally {
            vectorRefLock.unlock();
        }
    }

    private int encodeUtf8(StringBatchState state, int position, String value) {
        byte[] target = state.payload;
        int length = value.length();
        int i = 0;
        for (; i < length; i++) {
            char c = value.charAt(i);
            if (c > 0x7F) {
                break;
            }
            target[position + i] = (byte) c;
        }
        position += i;
        if (i < length) {
            CharsetEncoder encoder = utf8Encoder(state);
            encoder.reset();
            ByteBuffer out = ByteBuffer.wrap(target, position, target.length - position);
            CharBuffer source = CharBuffer.wrap(value, i, length);
            try {
                CoderResult result = encoder.encode(source, out, true);
                if (result.isOverflow()) {
                    throw new IllegalStateException("UTF-8 batch buffer too small");
                }
                throwIfCodingError(result);
                throwIfCodingError(encoder.flush(out));
            } catch (CharacterCodingException e) {
                throw new FunctionException("Failed to encode string to UTF-8", e);
            }
            position = out.position();
        }
        return position;
    }

    private CharsetEncoder utf8Encoder(StringBatchState state) {
        if (state.encoder == null) {
            state.encoder = UTF_8.newEncoder()
                                .onMalformedInput(CodingErrorAction.REPLACE)
                                .onUnmappableCharacter(CodingErrorAction.REPLACE);
        }
        return state.encoder;
    }

    private static void throwIfCodingError(CoderResult result) throws CharacterCodingException {
        if (result.isError()) {
            result.throwException();
        }
    }

    private void markValid(long row) {
        setRowValidity(row, true);
    }

    private void setRowValidity(long row, boolean valid) {
        int entryOffset = Math.toIntExact(Math.multiplyExact(row / Long.SIZE, (long) Long.BYTES));
        long bitIndex = row % Long.SIZE;
        long mask = 1L << bitIndex;
        // Row validity is packed 64 rows per word, so producers writing disjoint rows still share the word;
        // guard only this read-modify-write so concurrent mark/clear of different bits is not lost.
        validityLock.lock();
        try {
            long entry = validity.getLong(entryOffset);
            if (valid) {
                entry |= mask;
            } else {
                entry &= ~mask;
            }
            validity.putLong(entryOffset, entry);
        } finally {
            validityLock.unlock();
        }
    }

    private String typeMismatchMessage(DuckDBColumnType expected) {
        if (typeInfo.columnType != expected) {
            return "Expected vector type " + expected + ", found " + typeInfo.columnType;
        }
        return null;
    }

    private String rowIndexErrorMessage(long row) {
        if (row < 0 || row >= rowCount) {
            return "Row index out of bounds: " + row;
        }
        return null;
    }

    private String timestampTypeMismatchMessage(boolean requireTimezone) {
        if (requireTimezone) {
            if (typeInfo.columnType != DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE) {
                return "Expected vector type TIMESTAMP WITH TIME ZONE, found " + typeInfo.columnType;
            }
            return null;
        }
        switch (typeInfo.columnType) {
        case TIMESTAMP:
        case TIMESTAMP_S:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_WITH_TIME_ZONE:
            return null;
        default:
            return "Expected vector type TIMESTAMP*, found " + typeInfo.columnType;
        }
    }

    private long encodeLocalDateTime(LocalDateTime value) {
        Instant instant;
        if (typeInfo.columnType == DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE) {
            instant = value.atZone(ZoneId.systemDefault()).toInstant();
        } else {
            instant = value.toInstant(ZoneOffset.UTC);
        }
        return encodeInstant(instant);
    }

    private long encodeJavaUtilDate(java.util.Date value) {
        return encodeInstant(Instant.ofEpochMilli(value.getTime()));
    }

    private long encodeInstant(Instant instant) {
        long epochSeconds = instant.getEpochSecond();
        int nano = instant.getNano();
        switch (typeInfo.capiType) {
        case DUCKDB_TYPE_TIMESTAMP_S:
            return epochSeconds;
        case DUCKDB_TYPE_TIMESTAMP_MS:
            return Math.addExact(Math.multiplyExact(epochSeconds, 1_000L), nano / 1_000_000L);
        case DUCKDB_TYPE_TIMESTAMP:
        case DUCKDB_TYPE_TIMESTAMP_TZ:
            return Math.addExact(Math.multiplyExact(epochSeconds, 1_000_000L), nano / 1_000L);
        case DUCKDB_TYPE_TIMESTAMP_NS:
            return Math.addExact(Math.multiplyExact(epochSeconds, 1_000_000_000L), nano);
        default:
            throw new FunctionException("Expected vector type TIMESTAMP*, found " + typeInfo.columnType);
        }
    }

    private static String unsignedRangeErrorMessage(String typeName, long value, long maxValue) {
        if (value < 0 || value > maxValue) {
            return "Value out of range for " + typeName + ": " + value;
        }
        return null;
    }

    private FunctionException decimalOutOfRange(BigDecimal value) {
        return new FunctionException("Value out of range for " + decimalTypeName() + ": " + value);
    }

    private FunctionException decimalOutOfRange(BigDecimal value, ArithmeticException cause) {
        FunctionException exception = decimalOutOfRange(value);
        exception.initCause(cause);
        return exception;
    }

    private String decimalTypeName() {
        return "DECIMAL(" + typeInfo.decimalMeta.getWidth() + "," + typeInfo.decimalMeta.getScale() + ")";
    }

    private int checkedRowIndex(long row) {
        return Math.toIntExact(row);
    }

    private int checkedByteOffset(long row, int elementWidth) {
        return Math.toIntExact(Math.multiplyExact(row, (long) elementWidth));
    }

    void close() {
        if (isClosed()) {
            return;
        }
        vectorRefLock.lock();
        try {
            if (isClosed()) {
                return;
            }
            vectorRef = null;
        } finally {
            vectorRefLock.unlock();
        }
    }

    private boolean isClosed() {
        return vectorRef == null;
    }

    private void checkOpen() {
        if (isClosed()) {
            throw new IllegalStateException("Vector was closed");
        }
    }
}
