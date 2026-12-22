package org.duckdb;

/**
 * A DuckDB INTERVAL value: months, days and microseconds, kept separately as DuckDB stores them.
 * Two intervals are equal when all three fields are equal, so 1 month is not equal to 30 days here,
 * although DuckDB treats them as equal in SQL comparisons.
 */
public final class DuckDBInterval {
    private final int months;
    private final int days;
    private final long micros;

    public DuckDBInterval(int months, int days, long micros) {
        this.months = months;
        this.days = days;
        this.micros = micros;
    }

    public int getMonths() {
        return months;
    }

    public int getDays() {
        return days;
    }

    public long getMicros() {
        return micros;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof DuckDBInterval)) {
            return false;
        }
        DuckDBInterval other = (DuckDBInterval) o;
        return months == other.months && days == other.days && micros == other.micros;
    }

    @Override
    public int hashCode() {
        return 31 * (31 * months + days) + Long.hashCode(micros);
    }

    /** The same text as DuckDB's cast of an INTERVAL to VARCHAR (IntervalToStringCast). */
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        if (months != 0) {
            appendPart(sb, months / 12, " year");
            appendPart(sb, months % 12, " month");
        }
        appendPart(sb, days, " day");
        if (micros != 0) {
            if (sb.length() != 0) {
                sb.append(' ');
            }
            // kept negative so that Long.MIN_VALUE does not overflow
            long rest = micros;
            if (rest < 0) {
                sb.append('-');
            } else {
                rest = -rest;
            }
            long hours = -(rest / 3_600_000_000L);
            rest += hours * 3_600_000_000L;
            long minutes = -(rest / 60_000_000L);
            rest += minutes * 60_000_000L;
            long seconds = -(rest / 1_000_000L);
            rest = -(rest + seconds * 1_000_000L);
            if (hours < 10) {
                sb.append('0');
            }
            sb.append(hours).append(':');
            appendTwoDigits(sb, minutes).append(':');
            appendTwoDigits(sb, seconds);
            if (rest != 0) {
                String fraction = String.valueOf(1_000_000 + rest).substring(1);
                int end = fraction.length();
                while (fraction.charAt(end - 1) == '0') {
                    end--;
                }
                sb.append('.').append(fraction, 0, end);
            }
        } else if (sb.length() == 0) {
            return "00:00:00";
        }
        return sb.toString();
    }

    private static void appendPart(StringBuilder sb, int value, String name) {
        if (value == 0) {
            return;
        }
        if (sb.length() != 0) {
            sb.append(' ');
        }
        sb.append(value).append(name);
        if (value != 1 && value != -1) {
            sb.append('s');
        }
    }

    private static StringBuilder appendTwoDigits(StringBuilder sb, long value) {
        return sb.append(value < 10 ? "0" : "").append(value);
    }
}
