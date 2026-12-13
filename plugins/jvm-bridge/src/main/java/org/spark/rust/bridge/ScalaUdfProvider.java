package org.spark.rust.bridge;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;

/**
 * Serialized-Scala-UDF provider. The operation name is {@code scala_udf:}
 * and the auxiliary payload is the Java-serialized Spark {@code ScalaUDF}
 * object carried by Spark Connect's {@code ScalarScalaUDF.payload}. The
 * object is deserialized with the bridge/user classloader and its
 * {@code eval(InternalRow)} method is invoked per Arrow row.
 */
public final class ScalaUdfProvider implements OperationProvider {

    @Override
    public String operation() {
        return "scala_udf:";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException(
                "scala_udf operation requires the serialized payload in aux_payload");
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        if (auxPayload == null || auxPayload.length == 0) {
            throw new IllegalArgumentException(
                    "scala_udf operation requires the serialized payload in aux_payload");
        }
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(loader);
        try {
            Object udf = deserializePayload(loader, auxPayload);
            Class<?> internalRowClass = SparkRows.internalRowClass(loader);
            Method eval = findEvalMethod(udf.getClass(), internalRowClass);
            try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                    ByteArrayInputStream input = new ByteArrayInputStream(arrowIpc);
                    ArrowReader reader = new ArrowStreamReader(input, allocator)) {
                List<Object> results = new ArrayList<>();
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
                                            JavaScalarUdfProvider.toJavaValue(
                                                    root.getVector(col), row));
                        }
                        Object internalRow = SparkRows.newInternalRow(loader, values);
                        try {
                            Object result = eval.invoke(udf, internalRow);
                            results.add(
                                    result != null
                                            && result
                                                    .getClass()
                                                    .getName()
                                                    .equals(
                                                            "org.apache.spark.unsafe.types.UTF8String")
                                            ? result.toString()
                                            : result);
                        } catch (InvocationTargetException e) {
                            Throwable cause = e.getCause() == null ? e : e.getCause();
                            throw new Exception("Scala UDF eval failed: " + cause, cause);
                        }
                    }
                }
                return JavaScalarUdfProvider.writeResults(allocator, results);
            }
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    private static Object deserializePayload(ClassLoader loader, byte[] auxPayload)
            throws Exception {
        try {
            return deserializeKryo(loader, auxPayload);
        } catch (Throwable kryoFailure) {
            try {
                return deserializeJava(loader, auxPayload);
            } catch (Throwable javaFailure) {
                Throwable kryoCause = kryoFailure;
                while (kryoCause.getCause() != null
                        && kryoCause.getCause() != kryoCause
                        && !(kryoCause instanceof java.lang.reflect.InvocationTargetException
                                && kryoCause.getCause() == null)) {
                    kryoCause = kryoCause.getCause();
                    if (kryoCause.toString().contains("FAILED_REGISTER")) {
                        // keep unwrapping to the deepest cause
                    }
                }
                throw new Exception(
                        "failed to deserialize Scala UDF payload via Kryo ("
                                + kryoCause
                                + ") or Java serialization ("
                                + javaFailure
                                + ")");
            }
        }
    }

    private static Object deserializeKryo(ClassLoader loader, byte[] auxPayload) throws Exception {
        Class<?> sparkConfClass = Class.forName("org.apache.spark.SparkConf", true, loader);
        Object conf = sparkConfClass.getDeclaredConstructor().newInstance();
        Method set = sparkConfClass.getMethod("set", String.class, String.class);
        set.invoke(conf, "spark.serializer", "org.apache.spark.serializer.KryoSerializer");
        Class<?> kryoSerializerClass =
                Class.forName("org.apache.spark.serializer.KryoSerializer", true, loader);
        Object serializer = kryoSerializerClass.getConstructor(sparkConfClass).newInstance(conf);
        try {
            Method setLoader = kryoSerializerClass.getMethod("setDefaultClassLoader", ClassLoader.class);
            setLoader.invoke(serializer, loader);
        } catch (NoSuchMethodException ignored) {
            // Optional; deserialize below passes the loader explicitly.
        }
        Object instance = kryoSerializerClass.getMethod("newInstance").invoke(serializer);
        Method deserializeStream =
                instance.getClass().getMethod("deserializeStream", java.io.InputStream.class);
        Object stream = deserializeStream.invoke(instance, new ByteArrayInputStream(auxPayload));
        Method asIterator = stream.getClass().getMethod("asIterator");
        Object iterator = asIterator.invoke(stream);
        Method next = iterator.getClass().getMethod("next");
        return next.invoke(iterator);
    }

    private static Object deserializeJava(ClassLoader loader, byte[] auxPayload) throws Exception {
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(auxPayload)) {
                    @Override
                    protected Class<?> resolveClass(ObjectStreamClass desc)
                            throws IOException, ClassNotFoundException {
                        return Class.forName(desc.getName(), false, loader);
                    }

                    @Override
                    protected Class<?> resolveProxyClass(String[] interfaces)
                            throws IOException, ClassNotFoundException {
                        Class<?>[] ifaceClasses = new Class<?>[interfaces.length];
                        for (int i = 0; i < interfaces.length; i++) {
                            ifaceClasses[i] = Class.forName(interfaces[i], false, loader);
                        }
                        return java.lang.reflect.Proxy.getProxyClass(loader, ifaceClasses);
                    }
                }) {
            return ois.readObject();
        }
    }

    private static Method findEvalMethod(Class<?> cls, Class<?> internalRowClass)
            throws Exception {
        try {
            return cls.getMethod("eval", internalRowClass);
        } catch (NoSuchMethodException e) {
            for (Method method : cls.getMethods()) {
                if (method.getName().equals("eval") && method.getParameterCount() == 1) {
                    return method;
                }
            }
            throw new IllegalArgumentException(
                    "serialized Scala UDF "
                            + cls.getName()
                            + " has no public eval(InternalRow) method");
        }
    }
}
