package org.duckdb;

public class DuckDBColumnTypeMetaData {
    /**
     * Value of {@link #type_size} for a DECIMAL wider than 38 digits, such values have no fixed size.
     */
    public static final short VARIABLE_TYPE_SIZE = 0;

    public final short type_size;
    /**
     * Width of the DECIMAL, {@link Short#MAX_VALUE} for the widths that do not fit, see {@link #getWidth()}.
     */
    public final short width;
    /**
     * Scale of the DECIMAL, {@link Short#MAX_VALUE} for the scales that do not fit, see {@link #getScale()}.
     */
    public final short scale;

    private final int fullWidth;
    private final int fullScale;

    public DuckDBColumnTypeMetaData(short type_size, short width, short scale) {
        this(type_size, (int) width, (int) scale);
    }

    /**
     * A DECIMAL wider than 38 digits can have a width and a scale that do not fit a {@code short}.
     */
    public DuckDBColumnTypeMetaData(short type_size, int width, int scale) {
        this.type_size = type_size;
        this.width = clampToShort(width);
        this.scale = clampToShort(scale);
        this.fullWidth = width;
        this.fullScale = scale;
    }

    /**
     * Width of the DECIMAL, it is not limited to the range of the {@link #width} field.
     */
    public int getWidth() {
        return fullWidth;
    }

    /**
     * Scale of the DECIMAL, it is not limited to the range of the {@link #scale} field.
     */
    public int getScale() {
        return fullScale;
    }

    public static DuckDBColumnTypeMetaData parseColumnTypeMetadata(String columnTypeDetail) {
        String[] split_details = columnTypeDetail.split(";");
        String storage = split_details[0].replace("DECIMAL", "");
        short type_size = "BIGNUM".equals(storage) ? VARIABLE_TYPE_SIZE : Short.parseShort(storage);
        return new DuckDBColumnTypeMetaData(type_size, Integer.parseInt(split_details[1]),
                                            Integer.parseInt(split_details[2]));
    }

    private static short clampToShort(int value) {
        return value > Short.MAX_VALUE ? Short.MAX_VALUE : (short) value;
    }
}
