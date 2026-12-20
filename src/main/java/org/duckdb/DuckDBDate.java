package org.duckdb;

import java.sql.Date;
import java.time.LocalDate;

public class DuckDBDate {
    private final long daysSinceEpoch;

    public DuckDBDate(Date date) {
        // Date#toLocalDate() loses the era of the BCE dates
        this(DuckDBTimestamp.sqlDateToLocalDate(date));
    }

    public DuckDBDate(LocalDate date) {
        this.daysSinceEpoch = date.toEpochDay();
    }

    public long getDaysSinceEpoch() {
        return daysSinceEpoch;
    }
}
