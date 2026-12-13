package org.spark.rust.bridge;

import org.apache.spark.sql.expressions.MutableAggregationBuffer;
import org.apache.spark.sql.types.StructType;

/**
 * Minimal {@link MutableAggregationBuffer} backed by an Object array,
 * used by the aggregate provider to host Spark UDAF buffers without
 * depending on Spark's internal buffer-construction machinery.
 */
public final class MutableBuffer extends MutableAggregationBuffer {
    private final Object[] values;
    private final StructType schema;

    public MutableBuffer(StructType schema) {
        this.schema = schema;
        this.values = new Object[schema.length()];
    }

    public MutableBuffer(int numFields) {
        this.schema = null;
        this.values = new Object[numFields];
    }

    @Override
    public StructType schema() {
        return schema;
    }

    @Override
    public int size() {
        return values.length;
    }

    @Override
    public int length() {
        return values.length;
    }

    @Override
    public Object get(int index) {
        return values[index];
    }

    @Override
    public void update(int index, Object value) {
        values[index] = value;
    }

    @Override
    public Object apply(int index) {
        return values[index];
    }

    @Override
    public MutableBuffer copy() {
        MutableBuffer copy = new MutableBuffer(values.length);
        System.arraycopy(values, 0, copy.values, 0, values.length);
        return copy;
    }
}
