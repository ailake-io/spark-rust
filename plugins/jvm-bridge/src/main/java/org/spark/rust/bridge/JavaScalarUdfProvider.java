package org.spark.rust.bridge;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Generic reflective scalar-UDF provider. The operation name is
 * {@code scalar_udf:<fully-qualified-class-name>}; the class is loaded from
 * the bridge classpath plus any jars listed in
 * {@code SPARK_RUST_PLUGIN_CLASSPATH}, instantiated via its no-arg
 * constructor, and its {@code call} method (Spark {@code UDF0}..{@code UDF3}
 * style) is invoked per Arrow row. Results are written back as a
 * single-column Arrow IPC stream named {@code output}.
 */
public final class JavaScalarUdfProvider implements OperationProvider {
    private static volatile ClassLoader userClassLoader;

    @Override
    public String operation() {
        return "scalar_udf:";
    }

    /** JAR set the current loader was built from (SPARK_RUST_PLUGIN_JAR_DIR). */
    private static volatile List<String> loadedJars = List.of();

    /**
     * Loader over SPARK_RUST_PLUGIN_CLASSPATH plus every JAR in
     * SPARK_RUST_PLUGIN_JAR_DIR (uploaded with spark.addArtifacts / ADD JAR).
     * A new JAR in that directory gives a new loader that also sees it.
     */
    static ClassLoader userClassLoader() {
        List<String> jars = jarDirEntries();
        ClassLoader existing = userClassLoader;
        if (existing != null && jars.equals(loadedJars)) {
            return existing;
        }
        synchronized (JavaScalarUdfProvider.class) {
            if (userClassLoader != null && jars.equals(loadedJars)) {
                return userClassLoader;
            }
            List<URL> urls = new ArrayList<>();
            List<String> entries = new ArrayList<>();
            String classpath = System.getenv("SPARK_RUST_PLUGIN_CLASSPATH");
            if (classpath != null && !classpath.isBlank()) {
                for (String entry : classpath.split(java.io.File.pathSeparator)) {
                    if (!entry.isBlank()) {
                        entries.add(entry.trim());
                    }
                }
            }
            entries.addAll(jars);
            // Class files uploaded with addArtifact (Scala REPL lambdas).
            String classDir = System.getenv("SPARK_RUST_PLUGIN_CLASS_DIR");
            if (classDir != null && !classDir.isBlank()) {
                entries.add(classDir.endsWith("/") ? classDir : classDir + "/");
            }
            for (String entry : entries) {
                try {
                    urls.add(Path.of(entry).toUri().toURL());
                } catch (Exception ignored) {
                    // Skip malformed entries; class loading will fail clearly later.
                }
            }
            userClassLoader =
                    urls.isEmpty()
                            ? JavaScalarUdfProvider.class.getClassLoader()
                            : new URLClassLoader(
                                    urls.toArray(new URL[0]),
                                    JavaScalarUdfProvider.class.getClassLoader());
            loadedJars = jars;
            return userClassLoader;
        }
    }

    static List<String> jarDirEntries() {
        String dir = System.getenv("SPARK_RUST_PLUGIN_JAR_DIR");
        if (dir == null || dir.isBlank()) {
            return List.of();
        }
        java.io.File[] files = new java.io.File(dir).listFiles((d, name) -> name.endsWith(".jar"));
        if (files == null) {
            return List.of();
        }
        List<String> jars = new ArrayList<>();
        for (java.io.File file : files) {
            jars.add(file.getAbsolutePath());
        }
        java.util.Collections.sort(jars);
        return jars;
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        String className = operation.substring("scalar_udf:".length());
        Class<?> cls = Class.forName(className, true, userClassLoader());
        Object udf = cls.getDeclaredConstructor().newInstance();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                ByteArrayInputStream input = new ByteArrayInputStream(arrowIpc);
                ArrowReader reader = new ArrowStreamReader(input, allocator)) {
            Method call = null;
            List<Object> results = new ArrayList<>();
            while (reader.loadNextBatch()) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                int columns = root.getSchema().getFields().size();
                if (call == null) {
                    call = findCallMethod(cls, columns);
                }
                int rows = root.getRowCount();
                for (int row = 0; row < rows; row++) {
                    Object[] args = new Object[columns];
                    for (int col = 0; col < columns; col++) {
                        args[col] = toJavaValue(root.getVector(col), row);
                    }
                    try {
                        results.add(call.invoke(udf, args));
                    } catch (InvocationTargetException e) {
                        Throwable cause = e.getCause() == null ? e : e.getCause();
                        throw new Exception("Java UDF " + className + " failed: " + cause, cause);
                    }
                }
            }
            if (call == null) {
                throw new IllegalArgumentException(
                        "Java UDF " + className + " has no public call method matching the input arity");
            }
            return writeResults(allocator, results);
        }
    }

    private static Method findCallMethod(Class<?> cls, int arity) throws Exception {
        Method fallback = null;
        for (Method method : cls.getMethods()) {
            if (!method.getName().equals("call") || method.getParameterCount() != arity) {
                continue;
            }
            // Prefer methods declared by Spark UDF interfaces.
            for (Class<?> iface : cls.getInterfaces()) {
                if (iface.getName().startsWith("org.apache.spark.sql.api.java.UDF")) {
                    return method;
                }
            }
            if (fallback == null) {
                fallback = method;
            }
        }
        if (fallback != null) {
            return fallback;
        }
        throw new IllegalArgumentException(
                "Java UDF " + cls.getName() + " has no public call method with " + arity + " argument(s)");
    }

    static Object toJavaValue(FieldVector vector, int row) {
        if (vector.isNull(row)) {
            return null;
        }
        if (vector instanceof VarCharVector) {
            Object value = ((VarCharVector) vector).getObject(row);
            if (value instanceof byte[]) {
                return new String((byte[]) value, StandardCharsets.UTF_8);
            }
            return value == null ? null : value.toString();
        }
        Object value = vector.getObject(row);
        if (value instanceof byte[]) {
            return new String((byte[]) value, StandardCharsets.UTF_8);
        }
        return value;
    }

    static byte[] writeResults(BufferAllocator allocator, List<Object> results) throws Exception {
        return writeResults(allocator, results, null);
    }

    static byte[] writeResults(
            BufferAllocator allocator, List<Object> results, ArrowType forcedType)
            throws Exception {
        Class<?> resultClass = null;
        for (Object result : results) {
            if (result != null) {
                resultClass = result.getClass();
                break;
            }
        }
        if (resultClass == null && forcedType == null) {
            throw new IllegalArgumentException(
                    "cannot infer output Arrow type for Java UDF with all-null/empty results");
        }
        ArrowType outType = forcedType;
        if (outType != null) {
            // forced type wins
        } else if (resultClass == Integer.class || resultClass == Short.class || resultClass == Byte.class) {
            outType = new ArrowType.Int(32, true);
        } else if (resultClass == Long.class) {
            outType = new ArrowType.Int(64, true);
        } else if (resultClass == Double.class) {
            outType = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        } else if (resultClass == Float.class) {
            outType = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        } else if (resultClass == String.class) {
            outType = new ArrowType.Utf8();
        } else if (resultClass == Boolean.class) {
            outType = new ArrowType.Bool();
        } else {
            throw new IllegalArgumentException(
                    "unsupported Java UDF result type: " + resultClass.getName());
        }
        Schema schema = new Schema(List.of(new Field("output", FieldType.nullable(outType), null)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                ArrowStreamWriter writer =
                        new ArrowStreamWriter(root, null, Channels.newChannel(buffer))) {
            FieldVector vector = root.getVector("output");
            for (int i = 0; i < results.size(); i++) {
                Object r = results.get(i);
                if (r == null) {
                    vector.setNull(i);
                } else if (vector instanceof IntVector) {
                    ((IntVector) vector).setSafe(i, ((Number) r).intValue());
                } else if (vector instanceof BigIntVector) {
                    ((BigIntVector) vector).setSafe(i, ((Number) r).longValue());
                } else if (vector instanceof Float8Vector) {
                    ((Float8Vector) vector).setSafe(i, ((Number) r).doubleValue());
                } else if (vector instanceof Float4Vector) {
                    ((Float4Vector) vector).setSafe(i, ((Number) r).floatValue());
                } else if (vector instanceof VarCharVector) {
                    ((VarCharVector) vector).setSafe(
                            i, r.toString().getBytes(StandardCharsets.UTF_8));
                } else if (vector instanceof BitVector) {
                    ((BitVector) vector).setSafe(i, (Boolean) r ? 1 : 0);
                }
            }
            vector.setValueCount(results.size());
            root.setRowCount(results.size());
            writer.start();
            writer.writeBatch();
            writer.close();
            return buffer.toByteArray();
        }
    }
}
