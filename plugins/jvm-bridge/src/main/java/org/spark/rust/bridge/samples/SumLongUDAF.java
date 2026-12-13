package org.spark.rust.bridge.samples;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.MutableAggregationBuffer;
import org.apache.spark.sql.expressions.UserDefinedAggregateFunction;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/** Sample long-sum UDAF used by the bridge e2e tests (Spark 4.3 UDAF API). */
public class SumLongUDAF extends UserDefinedAggregateFunction {
    private static final StructType INPUT_SCHEMA =
            new StructType(
                    new StructField[] {
                        new StructField("value", DataTypes.LongType, true, Metadata.empty())
                    });
    private static final StructType BUFFER_SCHEMA =
            new StructType(
                    new StructField[] {
                        new StructField("sum", DataTypes.LongType, true, Metadata.empty())
                    });

    @Override
    public StructType inputSchema() {
        return INPUT_SCHEMA;
    }

    @Override
    public boolean deterministic() {
        return true;
    }

    @Override
    public StructType bufferSchema() {
        return BUFFER_SCHEMA;
    }

    @Override
    public DataType dataType() {
        return DataTypes.LongType;
    }

    @Override
    public void initialize(MutableAggregationBuffer buffer) {
        buffer.update(0, 0L);
    }

    @Override
    public void update(MutableAggregationBuffer buffer, Row input) {
        long sum = buffer.getLong(0);
        if (!input.isNullAt(0)) {
            sum += input.getLong(0);
        }
        buffer.update(0, sum);
    }

    @Override
    public void merge(MutableAggregationBuffer buffer, Row mergeBuffer) {
        buffer.update(0, buffer.getLong(0) + mergeBuffer.getLong(0));
    }

    @Override
    public Object evaluate(Row buffer) {
        return buffer.getLong(0);
    }
}
