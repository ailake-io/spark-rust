package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.util.ArrowUtils;

/**
 * Scala/Java {@code foreachBatch} functions of Spark Connect JVM clients,
 * run as Spark's StreamingForeachBatchHelper runs them: the function
 * (a {@code UdfPacket} holding {@code (Dataset, Long) => Unit}) is called
 * with the micro-batch as a DataFrame of a Spark Connect session to the
 * engine, so everything it does goes back to the engine.
 *
 * <p>Operation {@code scala_foreach_batch:}; Arrow IPC = the batch's rows;
 * aux = JSON {@code payload} (the serialized function, base64), {@code url}
 * (the engine's Connect URL) and {@code batchId}.
 */
public final class ScalaForeachProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String operation() {
        return "scala_foreach_";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException("scala_foreach_batch requires config in aux_payload");
    }

    /** One client loader per session class directory (bounded). */
    private static final Map<String, ClassLoader> LOADERS = java.util.Collections.synchronizedMap(
            new java.util.LinkedHashMap<String, ClassLoader>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, ClassLoader> eldest) {
                    return size() > 64;
                }
            });

    /**
     * The session's class directory, only when it is
     * {@code <artifact root>/sessions/<uuid>/classes} (else none).
     */
    private static String sessionClassDir(JsonNode config) {
        String dir = config.path("classDir").asText(null);
        String root = System.getenv("SPARK_RUST_PLUGIN_ARTIFACT_ROOT");
        if (dir == null || root == null) {
            return null;
        }
        java.nio.file.Path path = java.nio.file.Path.of(dir).normalize();
        java.nio.file.Path base = java.nio.file.Path.of(root).normalize().resolve("sessions");
        if (path.getNameCount() != base.getNameCount() + 2
                || !path.startsWith(base)
                || !path.getFileName().toString().equals("classes")
                || !path.getName(base.getNameCount()).toString().matches("[0-9a-f-]{36}")) {
            throw new IllegalArgumentException("not a session class directory: " + dir);
        }
        return path.toString();
    }

    /**
     * The Spark Connect JVM client in a loader of its own: it ships its own
     * sql-api, shaded Arrow and gRPC, which must not mix with the bridge's
     * Spark (that carries the Connect server). Child-first except for the
     * JDK, Scala and the bridge; user classes (jars, REPL class files) are
     * resolved here too, so the user's function sees the client's Dataset.
     */
    static ClassLoader clientLoader(String classDir) throws Exception {
        String key = classDir == null ? "" : classDir;
        ClassLoader existing = LOADERS.get(key);
        if (existing != null) {
            return existing;
        }
        synchronized (ScalaForeachProvider.class) {
            List<java.net.URL> urls = new java.util.ArrayList<>();
            String client = System.getenv("SPARK_RUST_PLUGIN_CONNECT_CLIENT");
            if (client == null || client.isBlank()) {
                throw new IllegalStateException(
                        "Scala streaming functions need the Spark Connect JVM client (SPARK_HOME/jars/connect-repl)");
            }
            for (String entry : client.split(java.io.File.pathSeparator)) {
                urls.add(java.nio.file.Path.of(entry).toUri().toURL());
            }
            if (classDir != null) {
                urls.add(java.nio.file.Path.of(classDir).toUri().toURL());
            }
            for (String jar : JavaScalarUdfProvider.jarDirEntries()) {
                urls.add(java.nio.file.Path.of(jar).toUri().toURL());
            }
            ClassLoader clientLoader = new java.net.URLClassLoader(urls.toArray(new java.net.URL[0]), ScalaForeachProvider.class.getClassLoader()) {
                @Override
                protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                    for (String shared : new String[] {"java.", "javax.", "jdk.", "sun.", "scala.", "org.spark.rust."}) {
                        if (name.startsWith(shared)) {
                            return super.loadClass(name, resolve);
                        }
                    }
                    synchronized (getClassLoadingLock(name)) {
                        Class<?> loaded = findLoadedClass(name);
                        if (loaded == null) {
                            try {
                                loaded = findClass(name);
                            } catch (ClassNotFoundException notHere) {
                                return super.loadClass(name, resolve);
                            }
                        }
                        if (resolve) {
                            resolveClass(loaded);
                        }
                        return loaded;
                    }
                }
            };
            LOADERS.put(key, clientLoader);
            return clientLoader;
        }
    }

    /** A new Connect session to the engine for one call (closed after it). */
    private static Object session(String url, ClassLoader loader) throws Exception {
        Class<?> sessionClass = Class.forName("org.apache.spark.sql.connect.SparkSession", true, loader);
        Object builder = sessionClass.getMethod("builder").invoke(null);
        builder = builder.getClass().getMethod("remote", String.class).invoke(builder, url);
        return builder.getClass().getMethod("create").invoke(builder);
    }

    /** A bridge-side value as the client loader's: rows become the client's Rows. */
    private static Object clientValue(Object value, ClassLoader loader) throws Exception {
        if (value instanceof org.apache.spark.sql.Row) {
            org.apache.spark.sql.Row row = (org.apache.spark.sql.Row) value;
            Object[] fields = new Object[row.length()];
            for (int i = 0; i < fields.length; i++) {
                fields[i] = clientValue(row.get(i), loader);
            }
            return Class.forName("org.apache.spark.sql.RowFactory", true, loader)
                    .getMethod("create", Object[].class)
                    .invoke(null, (Object) fields);
        }
        if (value instanceof scala.collection.Seq) {
            java.util.List<Object> items = new java.util.ArrayList<>();
            for (Object item : scala.jdk.javaapi.CollectionConverters.asJava((scala.collection.Seq<?>) value)) {
                items.add(clientValue(item, loader));
            }
            return scala.jdk.javaapi.CollectionConverters.asScala(items).toSeq();
        }
        if (value instanceof scala.collection.Map) {
            java.util.Map<Object, Object> map = new java.util.LinkedHashMap<>();
            for (java.util.Map.Entry<?, ?> e : scala.jdk.javaapi.CollectionConverters.asJava((scala.collection.Map<?, ?>) value).entrySet()) {
                map.put(clientValue(e.getKey(), loader), clientValue(e.getValue(), loader));
            }
            return scala.collection.immutable.Map$.MODULE$.from(scala.jdk.javaapi.CollectionConverters.asScala(map));
        }
        return value;
    }

    /** The batch (Arrow IPC) as a DataFrame of the client session (its rows and schema). */
    private static Object dataFrame(Object session, byte[] arrowIpc, ClassLoader loader) throws Exception {
        java.util.List<Object> rows = new java.util.ArrayList<>();
        org.apache.spark.sql.types.StructType schema;
        try (BufferAllocator allocator = ArrowUtils.rootAllocator().newChildAllocator("foreach_batch", 0, Long.MAX_VALUE);
                org.apache.arrow.vector.ipc.ArrowStreamReader reader = new org.apache.arrow.vector.ipc.ArrowStreamReader(
                        new java.io.ByteArrayInputStream(arrowIpc), allocator)) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            schema = ArrowUtils.fromArrowSchema(root.getSchema());
            scala.Function1<Object, Object> toScala =
                    org.apache.spark.sql.catalyst.CatalystTypeConverters.createToScalaConverter(schema);
            while (reader.loadNextBatch()) {
                List<org.apache.arrow.vector.FieldVector> vectors = root.getFieldVectors();
                org.apache.spark.sql.vectorized.ColumnVector[] columns =
                        new org.apache.spark.sql.vectorized.ColumnVector[vectors.size()];
                for (int i = 0; i < columns.length; i++) {
                    columns[i] = new org.apache.spark.sql.vectorized.ArrowColumnVector(vectors.get(i));
                }
                java.util.Iterator<org.apache.spark.sql.catalyst.InternalRow> it =
                        new org.apache.spark.sql.vectorized.ColumnarBatch(columns, root.getRowCount()).rowIterator();
                while (it.hasNext()) {
                    rows.add(clientValue(toScala.apply(it.next()), loader));
                }
            }
        }
        Class<?> structType = Class.forName("org.apache.spark.sql.types.StructType", true, loader);
        Object clientSchema = structType.getMethod("fromDDL", String.class).invoke(null, schema.toDDL());
        return session.getClass().getMethod("createDataFrame", java.util.List.class, structType)
                .invoke(session, rows, clientSchema);
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        ClassLoader loader = clientLoader(sessionClassDir(config));
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(loader);
        Object session = null;
        try {
            Object packet = ScalaUdfProvider.deserializePayload(
                    loader, Base64.getDecoder().decode(config.path("payload").asText()));
            // Spark's clients wrap the function in a ForeachWriterPacket (or a UdfPacket).
            String kind = packet.getClass().getName();
            Object function = kind.equals("org.apache.spark.sql.connect.common.ForeachWriterPacket")
                    ? packet.getClass().getMethod("foreachWriter").invoke(packet)
                    : kind.equals("org.apache.spark.sql.connect.common.UdfPacket")
                            ? packet.getClass().getMethod("function").invoke(packet)
                            : packet;
            session = session(config.path("url").asText(), loader);
            Object df = dataFrame(session, arrowIpc, loader);
            long batchId = config.path("batchId").asLong();
            if (operation.startsWith("scala_foreach_writer:")) {
                runWriter(function, packet, df, batchId, loader);
                return emptyResult();
            }
            if (function instanceof scala.Function2) {
                ((scala.Function2<Object, Object, Object>) function).apply(df, batchId);
            } else if (function instanceof org.apache.spark.api.java.function.VoidFunction2) {
                ((org.apache.spark.api.java.function.VoidFunction2<Object, Long>) function).call(df, batchId);
            } else {
                throw new IllegalArgumentException("not a foreachBatch function: " + function.getClass().getName());
            }
            return emptyResult();
        } catch (Throwable e) {
            Throwable cause = e;
            while (cause instanceof java.lang.reflect.InvocationTargetException && cause.getCause() != null) {
                cause = cause.getCause();
            }
            StringBuilder classes = new StringBuilder();
            for (Class<?> c = cause.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
                classes.append(classes.length() > 0 ? "," : "").append(c.getName());
            }
            java.io.StringWriter trace = new java.io.StringWriter();
            cause.printStackTrace(new java.io.PrintWriter(trace));
            System.err.println("foreachBatch function failed: " + trace);
            throw new RuntimeException("[_JVM_EXCEPTION:" + classes + "] "
                    + (cause.getMessage() == null ? cause.getClass().getName() : cause.getMessage()));
        } finally {
            if (session != null) {
                try {
                    session.getClass().getMethod("close").invoke(session);
                } catch (Exception ignored) {
                    // the batch's result stands
                }
            }
            thread.setContextClassLoader(previous);
        }
    }

    /**
     * A ForeachWriter over the batch as Spark's ForeachWriterTable runs it
     * per partition: open(partition, epoch), process each value (Rows, or
     * the single column for a primitive encoder), close(error).
     */
    private static void runWriter(Object writer, Object packet, Object df, long batchId, ClassLoader loader)
            throws Exception {
        Object encoder = packet.getClass().getMethod("datasetEncoder").invoke(packet);
        boolean rows = encoder.getClass().getName().contains("RowEncoder");
        Object collected = df.getClass().getMethod("collectAsList").invoke(df);
        java.lang.reflect.Method open = writer.getClass().getMethod("open", long.class, long.class);
        java.lang.reflect.Method process = writer.getClass().getMethod("process", Object.class);
        java.lang.reflect.Method close = writer.getClass().getMethod("close", Throwable.class);
        boolean opened = (Boolean) open.invoke(writer, 0L, batchId);
        Throwable failure = null;
        try {
            if (opened) {
                for (Object row : (java.util.List<?>) collected) {
                    Object value = rows ? row : row.getClass().getMethod("get", int.class).invoke(row, 0);
                    process.invoke(writer, value);
                }
            }
        } catch (java.lang.reflect.InvocationTargetException e) {
            failure = e.getCause();
            throw e;
        } finally {
            close.invoke(writer, failure);
        }
    }

    private static byte[] emptyResult() throws Exception {
        try (BufferAllocator allocator = ArrowUtils.rootAllocator().newChildAllocator("foreach", 0, Long.MAX_VALUE);
                VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of()), allocator);
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(buffer))) {
            root.setRowCount(0);
            writer.start();
            writer.writeBatch();
            writer.end();
            return buffer.toByteArray();
        }
    }
}
