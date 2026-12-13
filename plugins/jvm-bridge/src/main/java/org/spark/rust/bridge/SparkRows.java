package org.spark.rust.bridge;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;

/**
 * Reflective helpers to build Spark internal rows (used by UDAF
 * `reduce` and `ScalaUDF.eval`) without a compile-time dependency on
 * catalyst classes beyond what the bridge classpath already carries.
 */
final class SparkRows {
    private SparkRows() {}

    static Class<?> internalRowClass(ClassLoader loader) throws Exception {
        return Class.forName("org.apache.spark.sql.catalyst.InternalRow", true, loader);
    }

    static Object newInternalRow(ClassLoader loader, Object[] values) throws Exception {
        Class<?> cls =
                Class.forName(
                        "org.apache.spark.sql.catalyst.expressions.GenericInternalRow",
                        true,
                        loader);
        Constructor<?> ctor = cls.getConstructor(Object[].class);
        return ctor.newInstance((Object) values);
    }

    static Object newMutableRow(ClassLoader loader, int numFields) throws Exception {
        // Spark 4.x: MutableAggregationBufferImpl wrapping a GenericInternalRow.
        try {
            Class<?> impl =
                    Class.forName(
                            "org.apache.spark.sql.execution.aggregate.MutableAggregationBufferImpl",
                            true,
                            loader);
            Object buffer = impl.getDeclaredConstructor().newInstance();
            Object underlying = newInternalRow(loader, new Object[numFields]);
            Method setter = impl.getMethod("underlyingBuffer_$eq", internalRowClass(loader));
            setter.invoke(buffer, underlying);
            return buffer;
        } catch (ClassNotFoundException ignored) {
            // Fall through to the pre-4.x GenericMutableRow.
        }
        Class<?> cls =
                Class.forName(
                        "org.apache.spark.sql.catalyst.expressions.GenericMutableRow",
                        true,
                        loader);
        try {
            Constructor<?> ctor = cls.getConstructor(int.class);
            return ctor.newInstance(numFields);
        } catch (NoSuchMethodException e) {
            Constructor<?> ctor = cls.getConstructor(Object[].class);
            return ctor.newInstance((Object) new Object[numFields]);
        }
    }

    /** Convert a Java value to its Spark internal representation. */
    /** Row in the sql-api `Row` hierarchy (for UDAF `update(Row)` inputs). */
    static Object newSqlRow(ClassLoader loader, Object[] values) throws Exception {
        Class<?> cls =
                Class.forName(
                        "org.apache.spark.sql.catalyst.expressions.GenericRow", true, loader);
        Constructor<?> ctor = cls.getConstructor(Object[].class);
        return ctor.newInstance((Object) values);
    }

    static Object toInternalValue(ClassLoader loader, Object value) throws Exception {
        if (value instanceof String) {
            Class<?> utf8String =
                    Class.forName("org.apache.spark.unsafe.types.UTF8String", true, loader);
            Method fromString = utf8String.getMethod("fromString", String.class);
            return fromString.invoke(null, value);
        }
        return value;
    }

    static int seqLength(Object seq) throws Exception {
        if (seq != null && seq.getClass().isArray()) {
            return java.lang.reflect.Array.getLength(seq);
        }
        try {
            Method length = seq.getClass().getMethod("length");
            return ((Number) length.invoke(seq)).intValue();
        } catch (NoSuchMethodException e) {
            Method size = seq.getClass().getMethod("size");
            return ((Number) size.invoke(seq)).intValue();
        }
    }
}
