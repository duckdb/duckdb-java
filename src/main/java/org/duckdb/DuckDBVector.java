package org.duckdb;

import static java.time.temporal.ChronoUnit.*;
import static org.duckdb.DuckDBTimestamp.*;
import static org.duckdb.JdbcUtils.createSQLException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Struct;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.TextStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

class DuckDBVector {
    // Constant to construct BigDecimals from hugeint_t
    final static BigDecimal ULONG_MULTIPLIER = new BigDecimal("18446744073709551616");
    private final static DateTimeFormatter ERA_FORMAT =
        new DateTimeFormatterBuilder()
            .appendValue(ChronoField.YEAR_OF_ERA)
            .appendLiteral("-")
            .appendValue(ChronoField.MONTH_OF_YEAR)
            .appendLiteral("-")
            .appendValue(ChronoField.DAY_OF_MONTH)
            .appendOptional(new DateTimeFormatterBuilder()
                                .appendLiteral(" (")
                                .appendText(ChronoField.ERA, TextStyle.SHORT)
                                .appendLiteral(")")
                                .toFormatter())
            .toFormatter();
    // Text of a BCE date or timestamp: "YYYY-MM-DD (BC)[ HH:MM:SS[.f]]" is the form of DuckDB and
    // "-YYYY-MM-DD[ HH:MM:SS[.f]]" is the form with the year of java.time, that getString returns
    private static final Pattern BCE_TEXT = Pattern.compile(
        "(-?)(\\d{1,9})-(\\d{1,2})-(\\d{1,2})( \\(BC\\))?(?: (\\d{1,2}):(\\d{1,2}):(\\d{1,2})(?:\\.(\\d{1,9}))?)?");

    private final DuckDBColumnTypeMetaData meta;
    protected final DuckDBColumnType duckdb_type;
    final int length;
    private final boolean[] nullmask;
    ByteBuffer constlen_data = null;
    Object[] varlen_data = null;
    String[] string_data = null;

    DuckDBVector(String duckdb_type, int length, boolean[] nullmask) {
        super();
        this.duckdb_type = DuckDBResultSetMetaData.TypeNameToType(duckdb_type);
        this.meta = this.duckdb_type == DuckDBColumnType.DECIMAL
                        ? DuckDBColumnTypeMetaData.parseColumnTypeMetadata(duckdb_type)
                        : null;
        this.length = length;
        this.nullmask = nullmask;
    }

    void retainConstlenData() {
        if (null != constlen_data) {
            byte[] constlenBytes = new byte[constlen_data.capacity()];
            constlen_data.get(constlenBytes);
            this.constlen_data = ByteBuffer.wrap(constlenBytes);
        }
    }

    Object getObject(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        switch (duckdb_type) {
        case BOOLEAN:
            return getBoolean(idx);
        case TINYINT:
            return getByte(idx);
        case SMALLINT:
            return getShort(idx);
        case INTEGER:
            return getInt(idx);
        case BIGINT:
            return getLong(idx);
        case HUGEINT:
            return getHugeint(idx);
        case UHUGEINT:
            return getUhugeint(idx);
        case UTINYINT:
            return getUint8(idx);
        case USMALLINT:
            return getUint16(idx);
        case UINTEGER:
            return getUint32(idx);
        case UBIGINT:
            return getUint64(idx);
        case FLOAT:
            return getFloat(idx);
        case DOUBLE:
            return getDouble(idx);
        case DECIMAL:
            return getBigDecimal(idx);
        case TIME:
        case TIME_NS:
            return getLocalTime(idx);
        case TIME_WITH_TIME_ZONE:
            return getOffsetTime(idx);
        case DATE:
            return getLocalDate(idx);
        case TIMESTAMP:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_MS:
            return getTimestamp(idx);
        case TIMESTAMP_WITH_TIME_ZONE:
            return getOffsetDateTime(idx);
        case JSON:
            return getJsonObject(idx);
        case BLOB:
        case GEOMETRY:
            return getBlob(idx);
        case UUID:
            return getUuid(idx);
        case INTERVAL:
            return getInterval(idx);
        case MAP:
            return getMap(idx);
        case LIST:
        case ARRAY:
            return getArray(idx);
        case STRUCT:
            return getStruct(idx);
        case UNION:
            return getUnion(idx);
        case VARIANT:
            return getVariant(idx);
        default:
            return getLazyString(idx);
        }
    }

    long getTimeNanos(int idx) {
        long value = getLongFromConstlen(idx);
        if (isType(DuckDBColumnType.TIME_WITH_TIME_ZONE)) {
            return timeTzToNanos(value);
        }
        return isType(DuckDBColumnType.TIME_NS) ? value : TimeUnit.MICROSECONDS.toNanos(value);
    }

    /**
     * The text of a 24:00:00 value of TIME, TIME_NS or TIMETZ, also of the one in a VARIANT. The value is read as
     * {@link LocalTime#MAX}, that has the text of TIME_NS '23:59:59.999999999'.
     *
     * @return {@code null} for all other values
     */
    String getEndOfDayString(int idx) {
        if (isNull(idx)) {
            return null;
        }
        switch (duckdb_type) {
        case TIME:
        case TIME_NS:
            return getTimeNanos(idx) == NANOS_PER_DAY ? "24:00:00" : null;
        case TIME_WITH_TIME_ZONE:
            if (getTimeNanos(idx) != NANOS_PER_DAY) {
                return null;
            }
            return "24:00:00" + toOffsetTime(getLongFromConstlen(idx)).getOffset();
        case VARIANT:
            return ((DuckDBVector) varlen_data[idx]).getEndOfDayString(0);
        default:
            return null;
        }
    }

    LocalTime getLocalTime(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case TIME:
        case TIME_NS:
        case TIME_WITH_TIME_ZONE:
            return localTimeFromNanos(getTimeNanos(idx));
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            LocalDateTime ldt = getLocalDateTimeFromTimestamp(idx, null);
            return ldt.toLocalTime();
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        return LocalTime.parse(lazyString);
    }

    LocalDate getLocalDate(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case DATE: {
            int day = getbuf(idx, 4).getInt();
            return LocalDate.ofEpochDay(day);
        }
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            LocalDateTime ldt = getLocalDateTimeFromTimestamp(idx, null);
            return ldt.toLocalDate();
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        if ("infinity".equals(lazyString)) {
            return LocalDate.MAX;
        } else if ("-infinity".equals(lazyString)) {
            return LocalDate.MIN;
        }

        return LocalDate.from(ERA_FORMAT.parse(lazyString));
    }

    BigDecimal getBigDecimal(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        if (isType(DuckDBColumnType.DECIMAL)) {
            switch (meta.type_size) {
            case DuckDBColumnTypeMetaData.VARIABLE_TYPE_SIZE:
                // wider than 38 digits, the unscaled value arrives as the two's-complement bytes of a BigInteger
                byte[] unscaled = (byte[]) varlen_data[idx];
                if (unscaled == null || unscaled.length == 0) {
                    throw createSQLException("Invalid DECIMAL value: the unscaled value is empty",
                                             ErrorCode.VECTOR_DECIMAL_INVALID);
                }
                return DuckDBBignum.toBigDecimal(unscaled, meta.getScale());
            case 16:
                return new BigDecimal((int) getbuf(idx, 2).getShort()).scaleByPowerOfTen(meta.getScale() * -1);
            case 32:
                return new BigDecimal(getbuf(idx, 4).getInt()).scaleByPowerOfTen(meta.getScale() * -1);
            case 64:
                return new BigDecimal(getbuf(idx, 8).getLong()).scaleByPowerOfTen(meta.getScale() * -1);
            case 128:
                ByteBuffer buf = getbuf(idx, 16);
                long lower = buf.getLong();
                long upper = buf.getLong();
                return new BigDecimal(upper)
                    .multiply(ULONG_MULTIPLIER)
                    .add(new BigDecimal(Long.toUnsignedString(lower)))
                    .scaleByPowerOfTen(meta.getScale() * -1);
            }
        }
        Object o = getObject(idx);
        return parseNumber(o, "BigDecimal", BigDecimal::new);
    }

    OffsetDateTime getOffsetDateTime(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            LocalDateTime ldt = getLocalDateTimeFromTimestamp(idx, null);
            Instant instant = ldt.toInstant(ZoneOffset.UTC);
            ZoneId systemZone = ZoneId.systemDefault();
            ZoneOffset zoneOffset = systemZone.getRules().getOffset(instant);
            return ldt.atOffset(zoneOffset);
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        return OffsetDateTime.parse(lazyString);
    }

    Timestamp getTimestamp(int idx) throws SQLException {
        return getTimestamp(idx, null);
    }

    UUID getUuid(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        if (isType(DuckDBColumnType.UUID)) {
            ByteBuffer buffer = getbuf(idx, 16);
            long leastSignificantBits = buffer.getLong();
            long mostSignificantBits = buffer.getLong();
            // Account for the following logic in UUID::FromString:
            // Flip the first bit to make `order by uuid` same as `order by uuid::varchar`
            mostSignificantBits ^= Long.MIN_VALUE;
            return new UUID(mostSignificantBits, leastSignificantBits);
        }
        Object o = getObject(idx);
        return UUID.fromString(o.toString());
    }

    String getLazyString(int idx) {
        if (isNull(idx)) {
            return null;
        }
        if (isType(DuckDBColumnType.INTERVAL)) {
            return getInterval(idx).toString();
        }
        return varlen_data[idx].toString();
    }

    // int32 months, int32 days, int64 micros, as in duckdb_interval
    DuckDBInterval getInterval(int idx) {
        if (isNull(idx)) {
            return null;
        }
        ByteBuffer buf = getbuf(idx, 16);
        return new DuckDBInterval(buf.getInt(), buf.getInt(), buf.getLong());
    }

    Array getArray(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        if (isType(DuckDBColumnType.LIST) || isType(DuckDBColumnType.ARRAY)) {
            return (Array) varlen_data[idx];
        }
        throw new SQLFeatureNotSupportedException("getArray");
    }

    Map<Object, Object> getMap(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        if (!isType(DuckDBColumnType.MAP)) {
            throw new SQLFeatureNotSupportedException("getMap");
        }

        Object[] entries = (Object[]) (((Array) varlen_data[idx]).getArray());
        Map<Object, Object> result = new LinkedHashMap<>();

        for (Object entry : entries) {
            Object[] entry_val = ((Struct) entry).getAttributes();
            result.put(entry_val[0], entry_val[1]);
        }

        return result;
    }

    Blob getBlob(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        if (isType(DuckDBColumnType.BLOB) || isType(DuckDBColumnType.GEOMETRY)) {
            return new DuckDBResultSet.DuckDBBlobResult(ByteBuffer.wrap((byte[]) varlen_data[idx]));
        }

        throw new SQLFeatureNotSupportedException("getBlob");
    }

    byte[] getBytes(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        if (isType(DuckDBColumnType.BLOB) || isType(DuckDBColumnType.GEOMETRY)) {
            return (byte[]) varlen_data[idx];
        }

        throw new SQLFeatureNotSupportedException("getBytes");
    }

    JsonNode getJsonObject(int idx) {
        if (isNull(idx)) {
            return null;
        }
        String result = getLazyString(idx);
        return result == null ? null : new JsonNode(result);
    }

    Date getDate(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case DATE:
            return Date.valueOf(this.getLocalDate(idx));
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            LocalDateTime ldt = getLocalDateTimeFromTimestamp(idx, null);
            LocalDateTime ldtTruncated = ldt.truncatedTo(ChronoUnit.DAYS);
            Timestamp tsTruncated = Timestamp.valueOf(ldtTruncated);
            return new Date(tsTruncated.getTime());
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        LocalDateTime bce = parseBceText(lazyString, false);
        if (bce != null) {
            return Date.valueOf(bce.toLocalDate());
        }
        return Date.valueOf(lazyString);
    }

    OffsetTime getOffsetTime(int idx) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case TIME:
        case TIME_NS: {
            LocalTime lt = getLocalTime(idx);
            return lt.atOffset(ZoneOffset.UTC);
        }
        case TIME_WITH_TIME_ZONE: {
            long micros = getLongFromConstlen(idx);
            return DuckDBTimestamp.toOffsetTime(micros);
        }
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            OffsetDateTime odt = getOffsetDateTime(idx);
            return odt.toOffsetTime();
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        return OffsetTime.parse(lazyString);
    }

    Time getTime(int idx) throws SQLException {
        return getTime(idx, null);
    }

    Time getTime(int idx, Calendar cal) throws SQLException {
        if (isNull(idx)) {
            return null;
        }

        switch (duckdb_type) {
        case TIME:
        case TIME_NS:
        case TIME_WITH_TIME_ZONE:
            return Time.valueOf(getLocalTime(idx));
        case TIMESTAMP:
        case TIMESTAMP_MS:
        case TIMESTAMP_NS:
        case TIMESTAMP_S:
        case TIMESTAMP_WITH_TIME_ZONE: {
            Timestamp ts = getTimestamp(idx, cal);
            return new Time(ts.getTime());
        }
        }

        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        return Time.valueOf(lazyString);
    }

    Boolean getBoolean(int idx) throws SQLException {
        if (isNull(idx)) {
            return false;
        }
        if (isType(DuckDBColumnType.BOOLEAN)) {
            return getbuf(idx, 1).get() == 1;
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).byteValue() == 1;
        }

        return Boolean.parseBoolean(o.toString());
    }

    protected ByteBuffer getbuf(int idx, int typeWidth) {
        ByteBuffer buf = constlen_data;
        buf.order(ByteOrder.nativeOrder());
        buf.position(idx * typeWidth);
        return buf;
    }

    private long getLongFromConstlen(int idx) {
        ByteBuffer buf = getbuf(idx, 8);
        return buf.getLong();
    }

    boolean isNull(int idx) {
        return nullmask[idx];
    }

    long getLong(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.BIGINT) || isType(DuckDBColumnType.TIMESTAMP) ||
            isType(DuckDBColumnType.TIMESTAMP_WITH_TIME_ZONE)) {
            return getbuf(idx, 8).getLong();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).longValue();
        }
        return parseNumber(o, "long", Long::parseLong);
    }

    int getInt(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.INTEGER)) {
            return getbuf(idx, 4).getInt();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).intValue();
        }
        return parseNumber(o, "int", Integer::parseInt);
    }

    short getUint8(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.UTINYINT)) {
            return (short) Byte.toUnsignedInt(getbuf(idx, 1).get());
        }
        throw new SQLFeatureNotSupportedException("getUint8");
    }

    long getUint32(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.UINTEGER)) {
            return Integer.toUnsignedLong(getbuf(idx, 4).getInt());
        }
        throw new SQLFeatureNotSupportedException("getUint32");
    }

    int getUint16(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.USMALLINT)) {
            return Short.toUnsignedInt(getbuf(idx, 2).getShort());
        }
        throw new SQLFeatureNotSupportedException("getUint16");
    }

    BigInteger getUint64(int idx) throws SQLException {
        if (isNull(idx)) {
            return BigInteger.ZERO;
        }
        if (isType(DuckDBColumnType.UBIGINT)) {
            byte[] buf_res = new byte[8];
            long value = getbuf(idx, 8).getLong();
            ByteBuffer.wrap(buf_res).putLong(value);
            return new BigInteger(1, buf_res);
        }
        throw new SQLFeatureNotSupportedException("getUint64");
    }

    double getDouble(int idx) throws SQLException {
        if (isNull(idx)) {
            return Double.NaN;
        }
        if (isType(DuckDBColumnType.DOUBLE)) {
            return getbuf(idx, 8).getDouble();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).doubleValue();
        }
        return parseNumber(o, "double", Double::parseDouble);
    }

    byte getByte(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.TINYINT)) {
            return getbuf(idx, 1).get();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).byteValue();
        }
        return parseNumber(o, "byte", Byte::parseByte);
    }

    short getShort(int idx) throws SQLException {
        if (isNull(idx)) {
            return 0;
        }
        if (isType(DuckDBColumnType.SMALLINT)) {
            return getbuf(idx, 2).getShort();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).shortValue();
        }
        return parseNumber(o, "short", Short::parseShort);
    }

    BigInteger getHugeint(int idx) throws SQLException {
        if (isNull(idx)) {
            return BigInteger.ZERO;
        }
        if (isType(DuckDBColumnType.HUGEINT)) {
            byte[] buf_res = new byte[16];
            ByteBuffer buf = getbuf(idx, 16);
            long lower = buf.getLong();
            long upper = buf.getLong();
            ByteBuffer.wrap(buf_res).putLong(upper).putLong(lower);
            return new BigInteger(buf_res);
        }
        Object o = getObject(idx);
        return parseNumber(o, "BigInteger", BigInteger::new);
    }

    BigInteger getUhugeint(int idx) throws SQLException {
        if (isNull(idx)) {
            return BigInteger.ZERO;
        }
        if (isType(DuckDBColumnType.UHUGEINT)) {
            byte[] buf_res = new byte[16];
            ByteBuffer buf = getbuf(idx, 16);
            long lower = buf.getLong();
            long upper = buf.getLong();
            ByteBuffer.wrap(buf_res).putLong(upper).putLong(lower);
            return new BigInteger(1, buf_res);
        }
        Object o = getObject(idx);
        return parseNumber(o, "BigInteger", BigInteger::new);
    }

    float getFloat(int idx) throws SQLException {
        if (isNull(idx)) {
            return Float.NaN;
        }
        if (isType(DuckDBColumnType.FLOAT)) {
            return getbuf(idx, 4).getFloat();
        }
        Object o = getObject(idx);
        if (o instanceof Number) {
            return ((Number) o).floatValue();
        }
        return parseNumber(o, "float", Float::parseFloat);
    }

    private <T> T parseNumber(Object value, String targetType, Function<String, T> parser) throws SQLException {
        try {
            return parser.apply(value.toString());
        } catch (NumberFormatException e) {
            throw createSQLException("Can't convert value to " + targetType + ", SQL type: " + duckdb_type,
                                     ErrorCode.VECTOR_NUMBER_CONVERSION, e);
        }
    }

    private boolean isType(DuckDBColumnType columnType) {
        return duckdb_type == columnType;
    }

    private LocalDateTime getLocalDateTimeFromDate(int idx) throws SQLException {
        LocalDate ld = getLocalDate(idx);
        if (ld == null) {
            return null;
        }
        return ld.atStartOfDay();
    }

    Timestamp getTimestamp(int idx, Calendar calNullable) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        final LocalDateTime ldt;
        if (duckdb_type == DuckDBColumnType.DATE) {
            ldt = getLocalDateTimeFromDate(idx);
        } else {
            ldt = getLocalDateTimeFromTimestamp(idx, calNullable);
        }
        if (ldt != null) {
            return Timestamp.valueOf(ldt);
        }
        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        LocalDateTime bce = parseBceText(lazyString, true);
        if (bce != null) {
            return Timestamp.valueOf(bce);
        }
        return Timestamp.valueOf(lazyString);
    }

    /**
     * Parses the text of a BCE date or timestamp, {@code Date.valueOf} and {@code Timestamp.valueOf} of the JDK
     * do not accept it. The time is required in the text of a timestamp and is not allowed in the text of a date,
     * the same as in the JDK.
     *
     * @return the parsed value with the year of java.time (the year 0 is 1 BCE), the time of a date is the
     *         midnight; {@code null} when the text is not a BCE one
     */
    private static LocalDateTime parseBceText(String text, boolean withTime) throws SQLException {
        String trimmed = text.trim();
        boolean negativeYear = trimmed.startsWith("-");
        boolean eraMarker = trimmed.contains("(BC)");
        if (!negativeYear && !eraMarker) {
            return null;
        }
        Throwable cause = null;
        Matcher m = BCE_TEXT.matcher(trimmed);
        // the text of DuckDB has the year of the era, that starts from 1, and has no sign
        if (m.matches() && negativeYear != eraMarker && (m.group(6) != null) == withTime) {
            try {
                int year = Integer.parseInt(m.group(2));
                if (year > 0) {
                    LocalDate date = LocalDate.of(negativeYear ? -year : 1 - year, Integer.parseInt(m.group(3)),
                                                  Integer.parseInt(m.group(4)));
                    if (!withTime) {
                        return date.atStartOfDay();
                    }
                    String fraction = m.group(9) != null ? m.group(9) : "";
                    int nanos = Integer.parseInt((fraction + "000000000").substring(0, 9));
                    return date.atTime(Integer.parseInt(m.group(6)), Integer.parseInt(m.group(7)),
                                       Integer.parseInt(m.group(8)), nanos);
                }
            } catch (DateTimeException e) {
                cause = e;
            }
        }
        throw createSQLException("Invalid BCE " + (withTime ? "TIMESTAMP" : "DATE") + " text: '" + text + "'",
                                 ErrorCode.VECTOR_BCE_TEXT_INVALID, cause);
    }

    LocalDateTime getLocalDateTime(int idx) throws SQLException {
        final LocalDateTime ldt;
        if (duckdb_type == DuckDBColumnType.DATE) {
            ldt = getLocalDateTimeFromDate(idx);
        } else {
            ldt = getLocalDateTimeFromTimestamp(idx, null);
        }
        if (ldt != null) {
            return ldt;
        }
        String lazyString = getLazyString(idx);
        if (lazyString == null) {
            return null;
        }
        return LocalDateTime.parse(lazyString);
    }

    private LocalDateTime getLocalDateTimeFromTimestamp(int idx, Calendar calNullable) throws SQLException {
        if (isNull(idx)) {
            return null;
        }
        ZoneId zoneIdNullable = calNullable != null ? calNullable.getTimeZone().toZoneId() : null;
        switch (duckdb_type) {
        case TIMESTAMP:
            return localDateTimeFromTimestamp(getLongFromConstlen(idx), MICROS, zoneIdNullable);
        case TIMESTAMP_MS:
            return localDateTimeFromTimestamp(getLongFromConstlen(idx), MILLIS, zoneIdNullable);
        case TIMESTAMP_NS:
            return localDateTimeFromTimestamp(getLongFromConstlen(idx), NANOS, zoneIdNullable);
        case TIMESTAMP_S:
            return localDateTimeFromTimestamp(getLongFromConstlen(idx), SECONDS, zoneIdNullable);
        case TIMESTAMP_WITH_TIME_ZONE: {
            return localDateTimeFromTimestampWithTimezone(getLongFromConstlen(idx), MICROS, zoneIdNullable);
        }
        }
        return null;
    }

    Struct getStruct(int idx) {
        return isNull(idx) ? null : (Struct) varlen_data[idx];
    }

    Object getUnion(int idx) throws SQLException {
        if (isNull(idx))
            return null;

        Struct struct = getStruct(idx);

        Object[] attributes = struct.getAttributes();

        short tag = (short) attributes[0];

        return attributes[1 + tag];
    }

    Object getVariant(int idx) throws SQLException {
        DuckDBVector vec = (DuckDBVector) varlen_data[idx];
        return vec.getObject(0);
    }
}
