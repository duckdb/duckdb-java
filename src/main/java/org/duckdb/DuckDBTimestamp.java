package org.duckdb;

import static org.duckdb.JdbcUtils.createSQLException;

import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.Locale;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

public class DuckDBTimestamp {

    /*
     * The java.sql.Timestamp and java.sql.Date values have the same fields (year, month, day, hour, ...) as the
     * values of DuckDB, in the calendar of java.util.Date: Julian before the Gregorian cutover of the year 1582, with
     * the BCE and CE eras. They are created with Timestamp#valueOf(LocalDateTime) and Date#valueOf(LocalDate), that
     * keep the era.
     *
     * The opposite conversions of the JDK, Timestamp#toLocalDateTime() and Date#toLocalDate(), lose the era
     * (JDK-8249280): a value of the year 491 BCE is converted to the year 491 CE. So the values that are older than
     * FIELDS_MATCH_MILLIS are converted with the fields of a calendar here. The newer values are in the CE era and are
     * the same in both calendars, they are converted by the JDK as before.
     */

    // 1583-01-01T00:00:00Z, the calendar of java.util.Date is the same as the one of java.time after the cutover year
    private static final long FIELDS_MATCH_MILLIS =
        LocalDate.of(1583, 1, 1).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();

    // The fields of the value of java.util.Date in the time zone, the BCE years are the years of java.time
    private static LocalDateTime calendarFields(long millis, int nanos, TimeZone timeZone) {
        GregorianCalendar cal = new GregorianCalendar(timeZone, Locale.ROOT);
        cal.setTimeInMillis(millis);
        int year = cal.get(Calendar.YEAR);
        if (cal.get(Calendar.ERA) == GregorianCalendar.BC) {
            // the year 1 BCE is the year 0 of java.time
            year = 1 - year;
        }
        return LocalDateTime.of(year, cal.get(Calendar.MONTH) + 1, cal.get(Calendar.DAY_OF_MONTH),
                                cal.get(Calendar.HOUR_OF_DAY), cal.get(Calendar.MINUTE), cal.get(Calendar.SECOND),
                                nanos);
    }

    /**
     * The date-time that has the same fields as the timestamp in the default time zone, the opposite of
     * {@link Timestamp#valueOf(LocalDateTime)}. Unlike {@link Timestamp#toLocalDateTime()} it keeps the era.
     */
    static LocalDateTime sqlTimestampToLocalDateTime(Timestamp sqlTimestamp) {
        if (sqlTimestamp.getTime() >= FIELDS_MATCH_MILLIS) {
            return sqlTimestamp.toLocalDateTime();
        }
        return calendarFields(sqlTimestamp.getTime(), sqlTimestamp.getNanos(), TimeZone.getDefault());
    }

    // The number of days between the date of the value in java.time and its date in the calendar of java.util.Date
    private static long calendarDays(long millis) {
        TimeZone timeZone = TimeZone.getDefault();
        long localDay = Math.floorDiv(millis + timeZone.getOffset(millis), 86_400_000L);
        return calendarFields(millis, 0, timeZone).toLocalDate().toEpochDay() - localDay;
    }

    /**
     * The instant of the timestamp. Unlike {@link Timestamp#toInstant()} it is moved to the day of java.time that has
     * the same fields as the day of the timestamp, so the date of the timestamp is the same in all the conversions.
     */
    static Instant sqlTimestampToInstant(Timestamp sqlTimestamp) {
        // the full instant, with the sub-millisecond precision
        Instant instant = sqlTimestamp.toInstant();
        if (sqlTimestamp.getTime() >= FIELDS_MATCH_MILLIS) {
            return instant;
        }
        return instant.plus(calendarDays(sqlTimestamp.getTime()), ChronoUnit.DAYS);
    }

    /** The date-time of the timestamp in the time zone, that is the time zone of a Calendar of a JDBC call. */
    static LocalDateTime sqlTimestampToLocalDateTime(Timestamp sqlTimestamp, TimeZone timeZone) {
        return LocalDateTime.ofInstant(sqlTimestampToInstant(sqlTimestamp), timeZone.toZoneId());
    }

    /**
     * The date that has the same fields as the SQL date in the default time zone, the opposite of
     * {@link Date#valueOf(LocalDate)}. Unlike {@link Date#toLocalDate()} it keeps the era.
     */
    static LocalDate sqlDateToLocalDate(Date sqlDate) {
        if (sqlDate.getTime() >= FIELDS_MATCH_MILLIS) {
            return sqlDate.toLocalDate();
        }
        return calendarFields(sqlDate.getTime(), 0, TimeZone.getDefault()).toLocalDate();
    }

    /** The date of the SQL date in the time zone, that is the time zone of a Calendar of a JDBC call. */
    static LocalDate sqlDateToLocalDate(Date sqlDate, TimeZone timeZone) {
        Instant instant = Instant.ofEpochMilli(sqlDate.getTime());
        if (sqlDate.getTime() < FIELDS_MATCH_MILLIS) {
            instant = instant.plus(calendarDays(sqlDate.getTime()), ChronoUnit.DAYS);
        }
        return instant.atZone(timeZone.toZoneId()).toLocalDate();
    }

    /**
     * The text of the timestamp in the format of {@link Timestamp#toString()}, that does not print the era. The
     * BCE timestamps are printed with the year of java.time, the same as the dates: 0000 is 1 BCE, -0490 is 491 BCE.
     */
    static String sqlTimestampToString(Timestamp sqlTimestamp) {
        if (sqlTimestamp.getTime() >= FIELDS_MATCH_MILLIS) {
            return sqlTimestamp.toString();
        }
        LocalDateTime ldt = sqlTimestampToLocalDateTime(sqlTimestamp);
        if (ldt.getYear() > 0) {
            return sqlTimestamp.toString();
        }
        StringBuilder sb = new StringBuilder(32);
        if (ldt.getYear() < 0) {
            sb.append('-');
        }
        appendPadded(sb, -ldt.getYear(), 4).append('-');
        appendPadded(sb, ldt.getMonthValue(), 2).append('-');
        appendPadded(sb, ldt.getDayOfMonth(), 2).append(' ');
        appendPadded(sb, ldt.getHour(), 2).append(':');
        appendPadded(sb, ldt.getMinute(), 2).append(':');
        appendPadded(sb, ldt.getSecond(), 2).append('.');
        // the fraction has no trailing zeros, but has at least one digit
        appendPadded(sb, ldt.getNano(), 9);
        int len = sb.length();
        while (sb.charAt(len - 1) == '0' && sb.charAt(len - 2) != '.') {
            len--;
        }
        sb.setLength(len);
        return sb.toString();
    }

    private static StringBuilder appendPadded(StringBuilder sb, int value, int width) {
        String digits = Integer.toString(value);
        for (int i = digits.length(); i < width; i++) {
            sb.append('0');
        }
        return sb.append(digits);
    }

    public DuckDBTimestamp(long timeMicros) {
        this.timeMicros = timeMicros;
    }

    public DuckDBTimestamp(LocalDateTime localDateTime) {
        this.timeMicros = localDateTime2Micros(localDateTime);
    }

    public DuckDBTimestamp(OffsetDateTime offsetDateTime) {
        this.timeMicros = localDateTime2Micros(offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime());
    }

    public DuckDBTimestamp(Timestamp sqlTimestamp) {
        this.timeMicros = localDateTime2Micros(sqlTimestampToLocalDateTime(sqlTimestamp));
    }

    protected long timeMicros;

    private static Instant createInstant(long value, ChronoUnit unit) throws SQLException {
        switch (unit) {
        case SECONDS:
            return Instant.ofEpochSecond(value);
        case MILLIS:
            return Instant.ofEpochMilli(value);
        case MICROS: {
            long epochSecond = value / 1_000_000L;
            long nanoAdjustment = (value % 1_000_000L) * 1000L;
            return Instant.ofEpochSecond(epochSecond, nanoAdjustment);
        }
        case NANOS: {
            long epochSecond = value / 1_000_000_000L;
            long nanoAdjustment = value % 1_000_000_000L;
            return Instant.ofEpochSecond(epochSecond, nanoAdjustment);
        }
        default:
            throw createSQLException("Unsupported unit type: [" + unit + "]", ErrorCode.TIMESTAMP_UNSUPPORTED_UNIT);
        }
    }

    public static LocalDateTime localDateTimeFromTimestampWithTimezone(long value, ChronoUnit unit,
                                                                       ZoneId zoneIdNullable) throws SQLException {
        Instant instant = createInstant(value, unit);
        ZoneId zoneId = zoneIdNullable != null ? zoneIdNullable : ZoneId.systemDefault();
        return LocalDateTime.ofInstant(instant, zoneId);
    }

    static LocalDateTime localDateTimeFromTimestamp(long value, ChronoUnit unit) throws SQLException {
        return localDateTimeFromTimestamp(value, unit, null);
    }

    public static LocalDateTime localDateTimeFromTimestamp(long value, ChronoUnit unit, ZoneId zoneIdNullable)
        throws SQLException {
        Instant instant = createInstant(value, unit);
        LocalDateTime ldt = LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
        if (null == zoneIdNullable) {
            return ldt;
        }
        ZoneId zoneIdDefault = ZoneId.systemDefault();
        LocalDateTime ldtDefault = LocalDateTime.ofInstant(instant, zoneIdDefault);
        LocalDateTime ldtZoned = LocalDateTime.ofInstant(instant, zoneIdNullable);
        Duration duration = Duration.between(ldtZoned, ldtDefault);
        LocalDateTime ldtAdjusted = ldt.plus(duration);
        return ldtAdjusted;
    }

    static final long NANOS_PER_DAY = TimeUnit.DAYS.toNanos(1);

    // The maximum TIME in DuckDB is 24:00:00, one nanosecond past LocalTime.MAX
    static LocalTime localTimeFromNanos(long nanos) {
        return nanos == NANOS_PER_DAY ? LocalTime.MAX : LocalTime.ofNanoOfDay(nanos);
    }

    // The opposite of localTimeFromNanos: LocalTime.MAX is written as 24:00:00, so a 24:00:00 that was read is
    // written back unchanged. Other values are truncated to microseconds.
    static long localTimeToMicros(LocalTime time) {
        return LocalTime.MAX.equals(time) ? TimeUnit.DAYS.toMicros(1)
                                          : TimeUnit.NANOSECONDS.toMicros(time.toNanoOfDay());
    }

    static long timeTzToNanos(long timeBits) {
        return TimeUnit.MICROSECONDS.toNanos(timeBits >> 24); // High 40 bits are micros
    }

    public static OffsetTime toOffsetTime(long timeBits) {
        LocalTime time = localTimeFromNanos(timeTzToNanos(timeBits));
        long offset = timeBits & 0x0FFFFFF; // Low 24 bits are inverted biased offset in seconds
        long max_offset = 16 * 60 * 60 - 1; // ±15:59:59
        offset = max_offset - offset;
        int sign = (offset < 0) ? -1 : 1;
        offset = Math.abs(offset);

        int ss = (int) offset % 60;
        offset = offset / 60;

        int mm = (int) offset % 60;
        int hh = (int) offset / 60;

        if (hh > 15) {
            return OffsetTime.of(time, ZoneOffset.UTC);
        } else {
            return OffsetTime.of(time, ZoneOffset.ofHoursMinutesSeconds(sign * hh, sign * mm, sign * ss));
        }
    }

    public static long localDateTime2Micros(LocalDateTime localDateTime) {
        // Whole microseconds since the epoch, rounded toward negative infinity (floor).
        //
        // A naive RefLocalDateTime.until(localDateTime, ChronoUnit.MICROS) truncates the
        // interval toward zero, so a pre-epoch timestamp whose sub-microsecond remainder is
        // not exact (e.g. 1969-12-31T23:59:59.987654321) is rounded up by one microsecond
        // (to .987655 instead of the expected floor .987654). Computing from the UTC epoch
        // second (which is already floored) plus the floored microsecond part of the nanos
        // keeps the negative floor exact for every path (Timestamp/LocalDateTime/OffsetDateTime).
        long epochSecond = localDateTime.toEpochSecond(ZoneOffset.UTC);
        int nanoOfSecond = localDateTime.getNano();
        return Math.addExact(Math.multiplyExact(epochSecond, 1_000_000L), nanoOfSecond / 1000L);
    }

    // TODO: move this to C++ side
    public static Object valueOf(Object x) {
        // Change sql.Timestamp to DuckDBTimestamp
        if (x instanceof Timestamp) {
            x = new DuckDBTimestamp((Timestamp) x);
        } else if (x instanceof LocalDateTime) {
            x = new DuckDBTimestamp((LocalDateTime) x);
        } else if (x instanceof LocalDate) {
            x = new DuckDBDate((LocalDate) x);
        } else if (x instanceof OffsetDateTime) {
            x = new DuckDBTimestampTZ((OffsetDateTime) x);
        } else if (x instanceof Date) {
            x = new DuckDBDate((Date) x);
        } else if (x instanceof Time) {
            x = new DuckDBTime((Time) x);
        } else if (x instanceof LocalTime) {
            x = new DuckDBTime((LocalTime) x);
        }
        return x;
    }

    public Timestamp toSqlTimestamp() {
        return Timestamp.valueOf(this.toLocalDateTime());
    }

    public LocalDateTime toLocalDateTime() {
        return LocalDateTime.ofEpochSecond(micros2seconds(timeMicros), nanosPartMicros(timeMicros), ZoneOffset.UTC);
    }

    public OffsetDateTime toOffsetDateTime() {
        return OffsetDateTime.of(toLocalDateTime(), ZoneOffset.UTC);
    }

    public static long getMicroseconds(Timestamp sqlTimestamp) {
        return localDateTime2Micros(sqlTimestampToLocalDateTime(sqlTimestamp));
    }

    public long getMicrosEpoch() {
        return this.timeMicros;
    }

    public String toString() {
        return this.toLocalDateTime().toString();
    }

    private static long micros2seconds(long micros) {
        if ((micros % 1000_000L) >= 0) {
            return micros / 1000_000L;
        } else {
            return (micros / 1000_000L) - 1;
        }
    }

    private static int nanosPartMicros(long micros) {
        if ((micros % 1000_000L) >= 0) {
            return (int) ((micros % 1000_000L) * 1000);
        } else {
            return (int) ((1000_000L + (micros % 1000_000L)) * 1000);
        }
    }
}
