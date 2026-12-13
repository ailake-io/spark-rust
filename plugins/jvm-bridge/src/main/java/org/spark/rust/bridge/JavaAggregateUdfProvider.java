package org.spark.rust.bridge;

import java.io.ByteArrayInputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.ArrowType;

/**
 * Generic reflective aggregate-UDF provider. The operation name is
 * {@code aggregate_udf:<fully-qualified-class-name>}; the class must be
 * a Spark {@code UserDefinedAggregateFunction} (zero/reduce/evaluate,
 * with initialize/update accepted as fallbacks). The whole input batch
 * is replayed through {@code reduce} in row order, then
 * {@code evaluate} produces a single output row.
 */
public final class JavaAggregateUdfProvider implements OperationProvider {

    @Override
    public String operation() {
        return "aggregate_udf:";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        String className = operation.substring("aggregate_udf:".length());
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        Class<?> cls = Class.forName(className, true, loader);
        Object udaf = cls.getDeclaredConstructor().newInstance();
        Method bufferSchema = findMethod(cls, new String[] {"bufferSchema"}, 0);
        Object schema = bufferSchema.invoke(udaf);
        Method fields = schema.getClass().getMethod("fields");
        int numFields = SparkRows.seqLength(fields.invoke(schema));
        Object buffer;
        try {
            buffer =
                    new MutableBuffer(
                            (org.apache.spark.sql.types.StructType) schema);
        } catch (ClassCastException e) {
            buffer = SparkRows.newMutableRow(loader, numFields);
        }
        Method zero =
                findBufferMethod(cls, new String[] {"zero", "initialize"}, 1);
        invokeBuffer(zero, udaf, buffer, className, "zero");
        Method reduce =
                findBufferMethod(cls, new String[] {"reduce", "update"}, 2);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                ByteArrayInputStream input = new ByteArrayInputStream(arrowIpc);
                ArrowReader reader = new ArrowStreamReader(input, allocator)) {
            while (reader.loadNextBatch()) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                int columns = root.getSchema().getFields().size();
                int rows = root.getRowCount();
                for (int row = 0; row < rows; row++) {
                    Object[] values = new Object[columns];
                    for (int col = 0; col < columns; col++) {
                        values[col] =
                                SparkRows.toInternalValue(
                                        loader,
                                        JavaScalarUdfProvider.toJavaValue(root.getVector(col), row));
                    }
                    Object internalRow = SparkRows.newSqlRow(loader, values);
                    try {
                        reduce.invoke(udaf, buffer, internalRow);
                    } catch (InvocationTargetException e) {
                        Throwable cause = e.getCause() == null ? e : e.getCause();
                        throw new Exception(
                                "Java UDAF " + className + " reduce failed: " + cause, cause);
                    }
                }
            }
        }
        Method evaluate = findMethod(cls, new String[] {"evaluate"}, 1);
        Object result;
        try {
            result = evaluate.invoke(udaf, buffer);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new Exception("Java UDAF " + className + " evaluate failed: " + cause, cause);
        }
        List<Object> results = new ArrayList<>();
        results.add(result == null ? null : sparkToJava(loader, result));
        ArrowType forced = result == null ? arrowTypeForDataType(udaf, cls) : null;
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            return JavaScalarUdfProvider.writeResults(allocator, results, forced);
        }
    }

    private static Object sparkToJava(ClassLoader loader, Object value) throws Exception {
        // UTF8String and friends stringify to the underlying text.
        if (value != null
                && value.getClass().getName().equals("org.apache.spark.unsafe.types.UTF8String")) {
            return value.toString();
        }
        return value;
    }

    private static ArrowType arrowTypeForDataType(Object udaf, Class<?> cls) throws Exception {
        try {
            Method dataType = findMethod(cls, new String[] {"dataType"}, 0);
            Object dt = dataType.invoke(udaf);
            String name = dt == null ? "" : dt.getClass().getSimpleName();
            switch (name) {
                case "LongType":
                    return new ArrowType.Int(64, true);
                case "IntegerType":
                case "ShortType":
                case "ByteType":
                    return new ArrowType.Int(32, true);
                case "DoubleType":
                    return new ArrowType.FloatingPoint(
                            org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE);
                case "FloatType":
                    return new ArrowType.FloatingPoint(
                            org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE);
                case "StringType":
                    return new ArrowType.Utf8();
                case "BooleanType":
                    return new ArrowType.Bool();
                default:
                    return null;
            }
        } catch (Exception e) {
            return null;
        }
    }

    private static void invokeBuffer(
            Method method, Object target, Object buffer, String className, String label)
            throws Exception {
        try {
            method.invoke(target, buffer);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new Exception(
                    "Java UDAF " + className + " " + label + " failed: " + cause, cause);
        }
    }

    private static Method findMethod(Class<?> cls, String[] names, int arity) throws Exception {
        for (Method method : cls.getMethods()) {
            for (String name : names) {
                if (method.getName().equals(name) && method.getParameterCount() == arity) {
                    return method;
                }
            }
        }
        throw new IllegalArgumentException(
                "Java UDAF "
                        + cls.getName()
                        + " has no public method "
                        + String.join("/", names)
                        + " with "
                        + arity
                        + " argument(s)");
    }

    private static Method findBufferMethod(Class<?> cls, String[] names, int arity)
            throws Exception {
        Method fallback = null;
        for (Method method : cls.getMethods()) {
            boolean nameMatches = false;
            for (String name : names) {
                if (method.getName().equals(name) && method.getParameterCount() == arity) {
                    nameMatches = true;
                    break;
                }
            }
            if (!nameMatches) {
                continue;
            }
            if (arity >= 1
                    && method.getParameterTypes()[0].getSimpleName().contains("Mutable")) {
                return method;
            }
            if (fallback == null) {
                fallback = method;
            }
        }
        if (fallback != null) {
            return fallback;
        }
        throw new IllegalArgumentException(
                "Java UDAF "
                        + cls.getName()
                        + " has no public method "
                        + String.join("/", names)
                        + " with "
                        + arity
                        + " argument(s)");
    }
}
