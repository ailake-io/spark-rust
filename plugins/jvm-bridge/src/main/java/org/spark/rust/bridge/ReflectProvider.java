package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;

/**
 * Spark's {@code reflect} / {@code java_method} / {@code try_reflect}
 * ({@code CallMethodViaReflection}): a public static method found by name
 * and argument types with Spark's type mapping, called once per row.
 *
 * <p>Operation {@code reflect:}; aux = JSON {@code {class, method, try}};
 * Arrow IPC = the argument columns. Returns one {@code output} string
 * column, or the text {@code class_missing} / {@code method_missing} as the
 * error so the engine reports Spark's analysis error.
 */
public final class ReflectProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String operation() {
        return "reflect:";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException("reflect requires config in aux_payload");
    }

    /** Spark's CallMethodViaReflection.typeMapping. */
    private static List<Class<?>> accepted(DataType type) {
        if (type.equals(DataTypes.BooleanType)) return List.of(Boolean.class, boolean.class);
        if (type.equals(DataTypes.ByteType)) return List.of(Byte.class, byte.class);
        if (type.equals(DataTypes.ShortType)) return List.of(Short.class, short.class);
        if (type.equals(DataTypes.IntegerType)) return List.of(Integer.class, int.class);
        if (type.equals(DataTypes.LongType)) return List.of(Long.class, long.class);
        if (type.equals(DataTypes.FloatType)) return List.of(Float.class, float.class);
        if (type.equals(DataTypes.DoubleType)) return List.of(Double.class, double.class);
        if (type instanceof org.apache.spark.sql.types.StringType) return List.of(String.class);
        return List.of();
    }

    private static Object value(InternalRow row, int i, DataType type) {
        if (row.isNullAt(i)) return null;
        if (type.equals(DataTypes.BooleanType)) return row.getBoolean(i);
        if (type.equals(DataTypes.ByteType)) return row.getByte(i);
        if (type.equals(DataTypes.ShortType)) return row.getShort(i);
        if (type.equals(DataTypes.IntegerType)) return row.getInt(i);
        if (type.equals(DataTypes.LongType)) return row.getLong(i);
        if (type.equals(DataTypes.FloatType)) return row.getFloat(i);
        if (type.equals(DataTypes.DoubleType)) return row.getDouble(i);
        return row.getUTF8String(i).toString();
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        String className = config.path("class").asText();
        String methodName = config.path("method").asText();
        boolean tryMode = config.path("try").asBoolean(false);
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        Class<?> cls;
        try {
            cls = Class.forName(className, true, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            throw new IllegalStateException("class_missing");
        }
        try (BufferAllocator allocator =
                        ArrowUtils.rootAllocator().newChildAllocator("reflect", 0, Long.MAX_VALUE);
                ArrowReader reader = new ArrowStreamReader(new ByteArrayInputStream(arrowIpc), allocator)) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            StructType schema = ArrowUtils.fromArrowSchema(root.getSchema());
            DataType[] types = new DataType[schema.fields().length];
            for (int i = 0; i < types.length; i++) {
                types[i] = schema.fields()[i].dataType();
            }
            Method method = null;
            for (Method m : cls.getMethods()) {
                if (!m.getName().equals(methodName)
                        || !Modifier.isStatic(m.getModifiers())
                        || m.getParameterCount() != types.length) {
                    continue;
                }
                Class<?>[] params = m.getParameterTypes();
                boolean matches = true;
                for (int i = 0; i < params.length && matches; i++) {
                    Class<?> param = params[i];
                    matches = accepted(types[i]).stream().anyMatch(param::isAssignableFrom);
                }
                if (matches) {
                    method = m;
                    break;
                }
            }
            if (method == null) {
                throw new IllegalStateException("method_missing");
            }
            List<String> results = new ArrayList<>();
            int task = 0;
            while (reader.loadNextBatch()) {
                List<FieldVector> vectors = root.getFieldVectors();
                ColumnVector[] columns = new ColumnVector[vectors.size()];
                for (int i = 0; i < columns.length; i++) {
                    columns[i] = new ArrowColumnVector(vectors.get(i));
                }
                ColumnarBatch batch = new ColumnarBatch(columns, root.getRowCount());
                java.util.Iterator<InternalRow> rows = batch.rowIterator();
                Object[] buffer = new Object[types.length];
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    for (int i = 0; i < types.length; i++) {
                        buffer[i] = value(row, i, types[i]);
                    }
                    try {
                        Object ret = method.invoke(null, buffer);
                        results.add(ret == null ? null : String.valueOf(ret));
                    } catch (Exception e) {
                        if (!tryMode) {
                            throw stageFailure(task, e);
                        }
                        results.add(null);
                    }
                }
            }
            Schema out = new Schema(List.of(new Field("output", FieldType.nullable(new ArrowType.Utf8()), null)));
            try (VectorSchemaRoot result = VectorSchemaRoot.create(out, allocator);
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    ArrowStreamWriter writer = new ArrowStreamWriter(result, null, Channels.newChannel(bytes))) {
                VarCharVector vector = (VarCharVector) result.getVector(0);
                vector.allocateNew(results.size());
                for (int i = 0; i < results.size(); i++) {
                    String value = results.get(i);
                    if (value == null) {
                        vector.setNull(i);
                    } else {
                        vector.setSafe(i, value.getBytes(StandardCharsets.UTF_8));
                    }
                }
                vector.setValueCount(results.size());
                result.setRowCount(results.size());
                writer.start();
                writer.writeBatch();
                writer.end();
                return bytes.toByteArray();
            }
        }
    }

    /** A failing call as Spark's driver reports the task failure. */
    private static RuntimeException stageFailure(int task, Throwable cause) {
        String host;
        try {
            host = java.net.InetAddress.getLocalHost().getCanonicalHostName();
        } catch (Exception e) {
            host = "localhost";
        }
        String classes = "org.apache.spark.SparkException,java.lang.Exception,java.lang.Throwable";
        return new RuntimeException("[_JVM_EXCEPTION:" + classes + "] Job aborted due to stage failure: Task "
                + task + " in stage 0.0 failed 1 times, most recent failure: Lost task " + task
                + ".0 in stage 0.0 (TID " + task + ") (" + host + " executor driver): " + cause
                + "\nDriver stacktrace:");
    }
}
