package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.BooleanWritable;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.spark.sql.util.ArrowUtils;

/**
 * PySpark's Hadoop input/output formats ({@code saveAsHadoopFile},
 * {@code saveAsNewAPIHadoopFile}, {@code saveAsSequenceFile},
 * {@code hadoopFile}, {@code newAPIHadoopFile}, {@code sequenceFile}, and
 * the {@code *Dataset} / {@code *RDD} variants), run with the Hadoop
 * classes Spark ships, as Spark's SparkHadoopWriter and HadoopRDD /
 * NewHadoopRDD run them.
 *
 * <p>Values travel as tagged JSON (the engine's encoding of what Pyrolite
 * would give Java): JSON null, true/false, strings as themselves;
 * {@code {"i":n}} Integer, {@code {"j":n}} Long, {@code {"d":x}} Double,
 * {@code {"f":x}} Float, {@code {"y":base64}} byte[], {@code {"m":[[k,v]..]}}
 * a Map, {@code {"a":[..]}} an Object[], {@code {"l":[..]}} a List.
 *
 * <p>{@code hadoop_write:} aux = JSON config (api old|new, path or conf
 * only for the *Dataset variants, outputFormat, keyClass, valueClass,
 * conf, codec, partitions), Arrow IPC = {@code part} int, {@code key} and
 * {@code value} strings. {@code hadoop_read:} aux = (api, path,
 * inputFormat, keyClass, valueClass, conf, minPartitions); returns the
 * same three columns, one partition number per input split.
 */
public final class HadoopProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    @Override
    public String operation() {
        return "hadoop_";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException("hadoop operations require config in aux_payload");
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        thread.setContextClassLoader(loader);
        try {
            if (operation.startsWith("hadoop_write:")) {
                return write(config, arrowIpc, loader);
            }
            if (operation.startsWith("hadoop_read:")) {
                return read(config, loader);
            }
            throw new IllegalArgumentException("unsupported hadoop operation: " + operation);
        } catch (Throwable error) {
            throw new RuntimeException(jvmError(error));
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private static String jvmError(Throwable error) {
        while (error instanceof java.lang.reflect.InvocationTargetException && error.getCause() != null) {
            error = error.getCause();
        }
        StringBuilder classes = new StringBuilder();
        for (Class<?> c = error.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            if (classes.length() > 0) {
                classes.append(',');
            }
            classes.append(c.getName());
        }
        String message = error.getMessage() == null ? error.getClass().getName() : error.getMessage();
        return "[_JVM_EXCEPTION:" + classes + "] " + message;
    }

    private static JobConf jobConf(JsonNode config, ClassLoader loader) {
        JobConf conf = new JobConf();
        conf.setClassLoader(loader);
        // Spark's default: task output reaches the destination only at job commit.
        conf.set("mapreduce.fileoutputcommitter.algorithm.version", "1");
        JsonNode entries = config.get("conf");
        if (entries != null) {
            entries.fields().forEachRemaining(e -> conf.set(e.getKey(), e.getValue().asText()));
        }
        return conf;
    }

    private static Class<?> classOf(String name, ClassLoader loader) throws ClassNotFoundException {
        return Class.forName(name, true, loader);
    }

    // ---- values ----

    /** The Java object Pyrolite would have produced for this JSON. */
    private static Object toJava(JsonNode node) {
        if (node == null || node.isNull()) return null;
        if (node.isBoolean()) return node.booleanValue();
        if (node.isTextual()) return node.textValue();
        if (node.has("i")) return node.get("i").intValue();
        if (node.has("j")) return node.get("j").longValue();
        if (node.has("d")) return node.get("d").doubleValue();
        if (node.has("f")) return (float) node.get("f").doubleValue();
        if (node.has("y")) return Base64.getDecoder().decode(node.get("y").textValue());
        if (node.has("z")) return new java.math.BigInteger(node.get("z").textValue());
        if (node.has("m")) {
            Map<Object, Object> map = new HashMap<>();
            for (JsonNode pair : node.get("m")) {
                map.put(toJava(pair.get(0)), toJava(pair.get(1)));
            }
            return map;
        }
        if (node.has("a")) {
            List<Object> items = new ArrayList<>();
            node.get("a").forEach(item -> items.add(toJava(item)));
            return items.toArray();
        }
        if (node.has("l")) {
            List<Object> items = new ArrayList<>();
            node.get("l").forEach(item -> items.add(toJava(item)));
            return items;
        }
        throw new IllegalArgumentException("bad value encoding: " + node);
    }

    /** Spark's JavaToWritableConverter. */
    private static Writable toWritable(Object value) throws org.apache.spark.SparkException {
        if (value instanceof Integer) return new IntWritable((Integer) value);
        if (value instanceof Double) return new DoubleWritable((Double) value);
        if (value instanceof Long) return new LongWritable((Long) value);
        if (value instanceof Float) return new FloatWritable((Float) value);
        if (value instanceof String) return new Text((String) value);
        if (value instanceof Boolean) return new BooleanWritable((Boolean) value);
        if (value instanceof byte[]) return new BytesWritable((byte[]) value);
        if (value == null) return NullWritable.get();
        if (value instanceof Map) {
            MapWritable map = new MapWritable();
            for (Map.Entry<?, ?> e : ((Map<?, ?>) value).entrySet()) {
                map.put(toWritable(e.getKey()), toWritable(e.getValue()));
            }
            return map;
        }
        if (value instanceof Object[]) {
            Object[] items = (Object[]) value;
            Writable[] mapped = new Writable[items.length];
            for (int i = 0; i < items.length; i++) {
                mapped[i] = toWritable(items[i]);
            }
            return new ArrayWritable(Writable.class, mapped);
        }
        if (value instanceof Writable) return (Writable) value;
        throw new org.apache.spark.SparkException("Data of type " + value.getClass().getName() + " cannot be used");
    }

    /** Spark's WritableToJavaConverter, as JSON for the engine. */
    private static JsonNode fromWritable(Object value, JobConf conf) {
        if (value instanceof IntWritable) return obj("i", JSON.numberNode(((IntWritable) value).get()));
        if (value instanceof DoubleWritable) return obj("d", JSON.numberNode(((DoubleWritable) value).get()));
        if (value instanceof LongWritable) return obj("j", JSON.numberNode(((LongWritable) value).get()));
        if (value instanceof FloatWritable) return obj("f", JSON.numberNode(((FloatWritable) value).get()));
        if (value instanceof Text) return JSON.textNode(value.toString());
        if (value instanceof BooleanWritable) return JSON.booleanNode(((BooleanWritable) value).get());
        if (value instanceof BytesWritable) {
            BytesWritable bytes = (BytesWritable) value;
            byte[] copy = java.util.Arrays.copyOf(bytes.getBytes(), bytes.getLength());
            return obj("y", JSON.textNode(Base64.getEncoder().encodeToString(copy)));
        }
        if (value instanceof NullWritable || value == null) return JSON.nullNode();
        if (value instanceof ArrayWritable) {
            ArrayNode items = JSON.arrayNode();
            for (Writable w : ((ArrayWritable) value).get()) {
                items.add(fromWritable(w, conf));
            }
            return obj("a", items);
        }
        if (value instanceof MapWritable) {
            ArrayNode pairs = JSON.arrayNode();
            for (Map.Entry<Writable, Writable> e : ((MapWritable) value).entrySet()) {
                pairs.add(JSON.arrayNode().add(fromWritable(e.getKey(), conf)).add(fromWritable(e.getValue(), conf)));
            }
            return obj("m", pairs);
        }
        if (value instanceof String) return JSON.textNode((String) value);
        if (value instanceof Integer) return obj("i", JSON.numberNode((Integer) value));
        if (value instanceof Long) return obj("j", JSON.numberNode((Long) value));
        if (value instanceof Double) return obj("d", JSON.numberNode((Double) value));
        if (value instanceof Boolean) return JSON.booleanNode((Boolean) value);
        // Any other Writable or object: its text (Pyrolite has no Python twin for it).
        return JSON.textNode(String.valueOf(value));
    }

    /** A read value through the user converter (it replaces WritableToJavaConverter) or Spark's. */
    private static String fromJava(Object converter, Object value, JobConf conf) throws Exception {
        return fromWritable(converter == null ? value : convert(converter, value), conf).toString();
    }

    private static ObjectNode obj(String tag, JsonNode value) {
        ObjectNode node = JSON.objectNode();
        node.set(tag, value);
        return node;
    }

    /** A user Converter (org.apache.spark.api.python.Converter) by class name, or null. */
    private static Object converter(JsonNode config, String key, ClassLoader loader) throws Exception {
        String name = config.path(key).asText(null);
        return name == null ? null : classOf(name, loader).getDeclaredConstructor().newInstance();
    }

    private static Object convert(Object converter, Object value) throws Exception {
        return converter.getClass().getMethod("convert", Object.class).invoke(converter, value);
    }

    // ---- write: SparkHadoopWriter ----

    private static byte[] write(JsonNode config, byte[] arrowIpc, ClassLoader loader) throws Exception {
        String api = config.path("api").asText("old");
        int partitions = Math.max(1, config.path("partitions").asInt(1));
        // Rows by partition, converted to Writables as Spark's Python writer does.
        Object keyConverter = converter(config, "keyConverter", loader);
        Object valueConverter = converter(config, "valueConverter", loader);
        List<List<Writable[]>> byPartition = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            byPartition.add(new ArrayList<>());
        }
        try (BufferAllocator allocator = ArrowUtils.rootAllocator().newChildAllocator("hadoop_write", 0, Long.MAX_VALUE);
                ArrowReader reader = new ArrowStreamReader(new ByteArrayInputStream(arrowIpc), allocator)) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            while (reader.loadNextBatch()) {
                IntVector part = (IntVector) root.getVector("part");
                VarCharVector keys = (VarCharVector) root.getVector("key");
                VarCharVector values = (VarCharVector) root.getVector("value");
                for (int i = 0; i < root.getRowCount(); i++) {
                    int p = part.isNull(i) ? 0 : part.get(i);
                    while (byPartition.size() <= p) {
                        byPartition.add(new ArrayList<>());
                    }
                    Object javaKey = toJava(MAPPER.readTree(new String(keys.get(i), StandardCharsets.UTF_8)));
                    Object javaValue = toJava(MAPPER.readTree(new String(values.get(i), StandardCharsets.UTF_8)));
                    // A given converter replaces JavaToWritableConverter, as in PySpark.
                    Writable key = keyConverter != null ? (Writable) convert(keyConverter, javaKey) : toWritable(javaKey);
                    Writable value = valueConverter != null ? (Writable) convert(valueConverter, javaValue) : toWritable(javaValue);
                    byPartition.get(p).add(new Writable[] {key, value});
                }
            }
        }
        JobConf conf = jobConf(config, loader);
        String keyClass = config.path("keyClass").asText(null);
        String valueClass = config.path("valueClass").asText(null);
        // saveAsSequenceFile: the classes of the first record's Writables.
        if (keyClass == null || valueClass == null) {
            Writable[] first = byPartition.stream().filter(p -> !p.isEmpty()).map(p -> p.get(0)).findFirst().orElse(null);
            if (first != null) {
                if (keyClass == null) keyClass = first[0].getClass().getName();
                if (valueClass == null) valueClass = first[1].getClass().getName();
            }
        }
        if (keyClass == null) keyClass = NullWritable.class.getName();
        if (valueClass == null) valueClass = NullWritable.class.getName();
        String codec = config.path("codec").asText(null);
        if ("new".equals(api)) {
            writeNew(config, conf, keyClass, valueClass, codec, byPartition, loader);
        } else {
            writeOld(config, conf, keyClass, valueClass, codec, byPartition, loader);
        }
        return emptyResult();
    }

    private static String stamp() {
        return new java.text.SimpleDateFormat("yyyyMMddHHmmss", java.util.Locale.US).format(new java.util.Date());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void writeOld(JsonNode config, JobConf conf, String keyClass, String valueClass, String codec,
            List<List<Writable[]>> rows, ClassLoader loader) throws Exception {
        String format = config.path("outputFormat").asText(null);
        if (format != null) {
            conf.setOutputFormat((Class) classOf(format, loader));
        }
        conf.setOutputKeyClass(classOf(keyClass, loader));
        conf.setOutputValueClass(classOf(valueClass, loader));
        if (codec != null) {
            conf.setCompressMapOutput(true);
            conf.set("mapreduce.output.fileoutputformat.compress", "true");
            conf.set("mapreduce.output.fileoutputformat.compress.codec", classOf(codec, loader).getCanonicalName());
            conf.set("mapreduce.output.fileoutputformat.compress.type", "BLOCK");
        }
        String path = config.path("path").asText(null);
        if (path != null) {
            org.apache.hadoop.mapred.FileOutputFormat.setOutputPath(conf, new Path(path));
        }
        org.apache.hadoop.mapred.OutputFormat outputFormat = conf.getOutputFormat();
        Path out = org.apache.hadoop.mapred.FileOutputFormat.getOutputPath(conf);
        FileSystem fs = out == null ? FileSystem.get(conf) : out.getFileSystem(conf);
        outputFormat.checkOutputSpecs(fs, conf);
        org.apache.hadoop.mapred.JobID jobId = new org.apache.hadoop.mapred.JobID(stamp(), 0);
        conf.set("mapreduce.job.id", jobId.toString());
        org.apache.hadoop.mapred.OutputCommitter committer = conf.getOutputCommitter();
        org.apache.hadoop.mapred.JobContext jobContext = new org.apache.hadoop.mapred.JobContextImpl(conf, jobId);
        committer.setupJob(jobContext);
        java.text.NumberFormat digits = java.text.NumberFormat.getInstance(java.util.Locale.US);
        digits.setMinimumIntegerDigits(5);
        digits.setGroupingUsed(false);
        try {
        for (int p = 0; p < rows.size(); p++) {
            org.apache.hadoop.mapred.TaskAttemptID attempt =
                    new org.apache.hadoop.mapred.TaskAttemptID(new org.apache.hadoop.mapred.TaskID(jobId, TaskType.MAP, p), 0);
            JobConf taskConf = new JobConf(conf);
            taskConf.set("mapreduce.task.id", attempt.getTaskID().toString());
            taskConf.set("mapreduce.task.attempt.id", attempt.toString());
            taskConf.setBoolean("mapreduce.task.ismap", true);
            taskConf.setInt("mapreduce.task.partition", p);
            org.apache.hadoop.mapred.TaskAttemptContext task = new org.apache.hadoop.mapred.TaskAttemptContextImpl(taskConf, attempt);
            committer.setupTask(task);
            org.apache.hadoop.mapred.RecordWriter writer =
                    outputFormat.getRecordWriter(fs, taskConf, "part-" + digits.format(p), Reporter.NULL);
            try {
                for (Writable[] row : rows.get(p)) {
                    writer.write(row[0], row[1]);
                }
            } finally {
                writer.close(Reporter.NULL);
            }
            if (committer.needsTaskCommit(task)) {
                committer.commitTask(task);
            }
        }
        } catch (Exception e) {
            // Spark aborts the job: nothing of it is left in the destination.
            committer.abortJob(jobContext, org.apache.hadoop.mapreduce.JobStatus.State.FAILED);
            throw e;
        }
        committer.commitJob(jobContext);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void writeNew(JsonNode config, JobConf conf, String keyClass, String valueClass, String codec,
            List<List<Writable[]>> rows, ClassLoader loader) throws Exception {
        org.apache.hadoop.mapreduce.Job job = org.apache.hadoop.mapreduce.Job.getInstance(conf);
        String format = config.path("outputFormat").asText(null);
        if (format != null) {
            job.setOutputFormatClass((Class) classOf(format, loader));
        }
        job.setOutputKeyClass(classOf(keyClass, loader));
        job.setOutputValueClass(classOf(valueClass, loader));
        String path = config.path("path").asText(null);
        if (path != null) {
            org.apache.hadoop.mapreduce.lib.output.FileOutputFormat.setOutputPath(job, new Path(path));
        }
        org.apache.hadoop.conf.Configuration jobConf = job.getConfiguration();
        org.apache.hadoop.mapreduce.JobID jobId = new org.apache.hadoop.mapreduce.JobID(stamp(), 0);
        jobConf.set("mapreduce.job.id", jobId.toString());
        org.apache.hadoop.mapreduce.OutputFormat outputFormat =
                ReflectionUtils.newInstance(job.getOutputFormatClass(), jobConf);
        org.apache.hadoop.mapreduce.JobContext jobContext = new org.apache.hadoop.mapreduce.task.JobContextImpl(jobConf, jobId);
        outputFormat.checkOutputSpecs(jobContext);
        // The job's committer (Spark's driver side) and one output format and
        // committer per task (each executor task makes its own).
        org.apache.hadoop.mapreduce.OutputCommitter jobCommitter = outputFormat.getOutputCommitter(
                new org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl(jobConf,
                        new org.apache.hadoop.mapreduce.TaskAttemptID(new org.apache.hadoop.mapreduce.TaskID(jobId, TaskType.JOB_SETUP, 0), 0)));
        jobCommitter.setupJob(jobContext);
        try {
            for (int p = 0; p < rows.size(); p++) {
                org.apache.hadoop.mapreduce.TaskAttemptID attempt = new org.apache.hadoop.mapreduce.TaskAttemptID(
                        new org.apache.hadoop.mapreduce.TaskID(jobId, TaskType.REDUCE, p), 0);
                org.apache.hadoop.mapreduce.TaskAttemptContext task =
                        new org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl(jobConf, attempt);
                org.apache.hadoop.mapreduce.OutputFormat taskFormat =
                        ReflectionUtils.newInstance(job.getOutputFormatClass(), jobConf);
                org.apache.hadoop.mapreduce.OutputCommitter committer = taskFormat.getOutputCommitter(task);
                committer.setupTask(task);
                org.apache.hadoop.mapreduce.RecordWriter writer = taskFormat.getRecordWriter(task);
                try {
                    for (Writable[] row : rows.get(p)) {
                        writer.write(row[0], row[1]);
                    }
                } finally {
                    writer.close(task);
                }
                if (committer.needsTaskCommit(task)) {
                    committer.commitTask(task);
                }
            }
        } catch (Exception e) {
            jobCommitter.abortJob(jobContext, org.apache.hadoop.mapreduce.JobStatus.State.FAILED);
            throw e;
        }
        jobCommitter.commitJob(jobContext);
    }

    // ---- read: HadoopRDD / NewHadoopRDD ----

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static byte[] read(JsonNode config, ClassLoader loader) throws Exception {
        JobConf conf = jobConf(config, loader);
        String api = config.path("api").asText("old");
        String path = config.path("path").asText(null);
        String format = config.path("inputFormat").asText();
        int minPartitions = config.path("minPartitions").asInt(2);
        // Spark loads the key and value classes it was given.
        for (String key : new String[] {"keyClass", "valueClass"}) {
            String name = config.path(key).asText(null);
            if (name != null) {
                classOf(name, loader);
            }
        }
        Object keyConverter = converter(config, "keyConverter", loader);
        Object valueConverter = converter(config, "valueConverter", loader);
        List<String[]> rows = new ArrayList<>();
        List<Integer> parts = new ArrayList<>();
        int splitCount = 0;
        if ("new".equals(api)) {
            org.apache.hadoop.mapreduce.Job job = org.apache.hadoop.mapreduce.Job.getInstance(conf);
            if (path != null) {
                org.apache.hadoop.mapreduce.lib.input.FileInputFormat.setInputPaths(job, path);
            }
            org.apache.hadoop.conf.Configuration jobConf = job.getConfiguration();
            org.apache.hadoop.mapreduce.InputFormat inputFormat =
                    (org.apache.hadoop.mapreduce.InputFormat) ReflectionUtils.newInstance(classOf(format, loader), jobConf);
            org.apache.hadoop.mapreduce.JobID jobId = new org.apache.hadoop.mapreduce.JobID(stamp(), 0);
            List<org.apache.hadoop.mapreduce.InputSplit> splits =
                    inputFormat.getSplits(new org.apache.hadoop.mapreduce.task.JobContextImpl(jobConf, jobId));
            for (int p = 0; p < splits.size(); p++) {
                org.apache.hadoop.mapreduce.TaskAttemptContext task = new org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl(
                        jobConf, new org.apache.hadoop.mapreduce.TaskAttemptID(new org.apache.hadoop.mapreduce.TaskID(jobId, TaskType.MAP, p), 0));
                org.apache.hadoop.mapreduce.RecordReader reader = inputFormat.createRecordReader(splits.get(p), task);
                try {
                    reader.initialize(splits.get(p), task);
                    while (reader.nextKeyValue()) {
                        rows.add(new String[] {
                            fromJava(keyConverter, reader.getCurrentKey(), conf),
                            fromJava(valueConverter, reader.getCurrentValue(), conf)});
                        parts.add(p);
                    }
                } finally {
                    reader.close();
                }
            }
            splitCount = splits.size();
        } else {
            if (path != null) {
                org.apache.hadoop.mapred.FileInputFormat.setInputPaths(conf, path);
            }
            org.apache.hadoop.mapred.InputFormat inputFormat =
                    (org.apache.hadoop.mapred.InputFormat) ReflectionUtils.newInstance(classOf(format, loader), conf);
            org.apache.hadoop.mapred.InputSplit[] splits = inputFormat.getSplits(conf, minPartitions);
            for (int p = 0; p < splits.length; p++) {
                org.apache.hadoop.mapred.RecordReader reader = inputFormat.getRecordReader(splits[p], conf, Reporter.NULL);
                try {
                    Object key = reader.createKey();
                    Object value = reader.createValue();
                    while (reader.next(key, value)) {
                        rows.add(new String[] {fromJava(keyConverter, key, conf), fromJava(valueConverter, value, conf)});
                        parts.add(p);
                    }
                } finally {
                    reader.close();
                }
            }
            splitCount = splits.length;
        }
        Schema schema = new Schema(List.of(
                new Field("part", FieldType.nullable(new ArrowType.Int(32, true)), null),
                new Field("key", FieldType.nullable(new ArrowType.Utf8()), null),
                new Field("value", FieldType.nullable(new ArrowType.Utf8()), null)));
        try (BufferAllocator allocator = ArrowUtils.rootAllocator().newChildAllocator("hadoop_read", 0, Long.MAX_VALUE);
                VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(bytes))) {
            IntVector part = (IntVector) root.getVector(0);
            VarCharVector keys = (VarCharVector) root.getVector(1);
            VarCharVector values = (VarCharVector) root.getVector(2);
            root.allocateNew();
            for (int i = 0; i < rows.size(); i++) {
                part.setSafe(i, parts.get(i));
                keys.setSafe(i, rows.get(i)[0].getBytes(StandardCharsets.UTF_8));
                values.setSafe(i, rows.get(i)[1].getBytes(StandardCharsets.UTF_8));
            }
            root.setRowCount(rows.size());
            writer.start();
            writer.writeBatch();
            writer.end();
            // The split count travels in the schema-less tail: as metadata of an empty batch.
            byte[] out = bytes.toByteArray();
            byte[] count = ("\n" + splitCount).getBytes(StandardCharsets.UTF_8);
            byte[] all = java.util.Arrays.copyOf(out, out.length + 0);
            return all.length == 0 ? out : withSplits(out, splitCount);
        }
    }

    /** IPC stream bytes followed by a 4-byte big-endian split count. */
    private static byte[] withSplits(byte[] ipc, int splits) {
        byte[] all = java.util.Arrays.copyOf(ipc, ipc.length + 4);
        all[ipc.length] = (byte) (splits >>> 24);
        all[ipc.length + 1] = (byte) (splits >>> 16);
        all[ipc.length + 2] = (byte) (splits >>> 8);
        all[ipc.length + 3] = (byte) splits;
        return all;
    }

    private static byte[] emptyResult() throws Exception {
        try (BufferAllocator allocator = ArrowUtils.rootAllocator().newChildAllocator("hadoop_empty", 0, Long.MAX_VALUE);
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
