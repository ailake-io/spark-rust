package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.nio.channels.Channels;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.spark.Partition;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.CatalystTypeConverters;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.errors.QueryCompilationErrors;
import org.apache.spark.sql.execution.arrow.ArrowWriter;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCPartition;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRelation$;
import org.apache.spark.sql.execution.datasources.jdbc.JdbcOptionsInWrite;
import org.apache.spark.sql.execution.datasources.jdbc.JdbcUtils;
import org.apache.spark.sql.jdbc.JdbcDialect;
import org.apache.spark.sql.jdbc.JdbcDialects;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import scala.Function1;
import scala.Function2;
import scala.Option;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Spark's own JDBC data source, run outside a Spark session: options,
 * dialects, schema resolution, partitioning, CREATE TABLE and INSERT come
 * from Spark 4.3's {@code JDBCOptions}, {@code JdbcUtils},
 * {@code JDBCRelation} and {@code JdbcDialects}, so quoting, type mapping
 * and errors are Spark's.
 *
 * <p>Operations: {@code jdbc_read:} (aux = JSON config, returns the rows as
 * Arrow IPC) and {@code jdbc_write:} (aux = JSON config with the save
 * mode, Arrow IPC = rows to write). Config: {@code options} (the data
 * source options), {@code mode}, {@code predicates}, {@code timeZone},
 * {@code caseSensitive}.
 *
 * <p>Errors come back as {@code [_JVM_EXCEPTION:class,superclass...] message},
 * the exception Spark would throw.
 */
public final class JdbcBridgeProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    /** Rows per Arrow batch read back. */
    private static final int BATCH_ROWS = 4096;

    @Override
    public String operation() {
        return "jdbc_";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException("jdbc operations require config in aux_payload");
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        // Drivers from user jars: Spark's DriverRegistry loads through the context loader.
        thread.setContextClassLoader(JavaScalarUdfProvider.userClassLoader());
        // Spark's JDBC code records task metrics: give it an empty task.
        org.apache.spark.TaskContext$.MODULE$.setTaskContext(org.apache.spark.TaskContext$.MODULE$.empty());
        try {
            if (operation.startsWith("jdbc_read:")) {
                return read(config);
            }
            if (operation.startsWith("jdbc_write:")) {
                return write(config, arrowIpc);
            }
            throw new IllegalArgumentException("unsupported jdbc operation: " + operation);
        } catch (Throwable error) {
            throw new RuntimeException(sparkError(error));
        } finally {
            org.apache.spark.TaskContext$.MODULE$.unset();
            thread.setContextClassLoader(previous);
        }
    }

    /** The exception as the engine relays it: its classes, then its message. */
    private static String sparkError(Throwable error) {
        while ((error instanceof InvocationTargetException || error instanceof RuntimeException)
                && error.getCause() != null
                && error.getClass() == RuntimeException.class) {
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

    private static scala.collection.immutable.Map<String, String> options(JsonNode config) {
        Map<String, String> options = new LinkedHashMap<>();
        JsonNode node = config.get("options");
        if (node != null) {
            node.fields().forEachRemaining(e -> options.put(e.getKey(), e.getValue().asText()));
        }
        return scala.collection.immutable.Map$.MODULE$.from(CollectionConverters.asScala(options));
    }

    private static Function2<String, String, Object> resolver(boolean caseSensitive) {
        return caseSensitive
                ? org.apache.spark.sql.catalyst.analysis.package$.MODULE$.caseSensitiveResolution()
                : org.apache.spark.sql.catalyst.analysis.package$.MODULE$.caseInsensitiveResolution();
    }

    /** A task's failure as Spark's driver reports it (one task per partition, stage 0). */
    private static org.apache.spark.SparkException stageFailure(int task, Throwable cause) {
        String host;
        try {
            host = java.net.InetAddress.getLocalHost().getCanonicalHostName();
        } catch (Exception e) {
            host = "localhost";
        }
        return new org.apache.spark.SparkException(
                "Job aborted due to stage failure: Task " + task + " in stage 0.0 failed 1 times, most recent failure: Lost task "
                        + task + ".0 in stage 0.0 (TID " + task + ") (" + host + " executor driver): " + cause
                        + "\nDriver stacktrace:",
                cause);
    }

    private static Connection connect(JdbcDialect dialect, JDBCOptions options, int partition) {
        Function1<Object, Connection> factory = dialect.createConnectionFactory(options);
        return factory.apply(partition);
    }

    // ---- read: JDBCRelation + JDBCRDD.compute ----

    private static byte[] read(JsonNode config) throws Exception {
        JDBCOptions options = new JDBCOptions(options(config));
        boolean caseSensitive = config.path("caseSensitive").asBoolean(false);
        String timeZone = config.path("timeZone").asText("UTC");
        StructType schema = JDBCRelation$.MODULE$.getSchema(resolver(caseSensitive), options);
        List<JDBCPartition> partitions = new ArrayList<>();
        // schemaOnly: the resolved schema and no rows (CREATE TABLE ... USING jdbc).
        boolean schemaOnly = config.path("schemaOnly").asBoolean(false);
        JsonNode predicates = config.get("predicates");
        if (predicates != null && predicates.isArray() && predicates.size() > 0) {
            int index = 0;
            for (JsonNode predicate : predicates) {
                partitions.add(new JDBCPartition(predicate.asText(), index++));
            }
        } else if (!schemaOnly) {
            for (Partition p : JDBCRelation$.MODULE$.columnPartition(
                    schema, resolver(caseSensitive), timeZone, options)) {
                partitions.add((JDBCPartition) p);
            }
        }
        JdbcDialect dialect = JdbcDialects.get(options.url());
        StructField[] fields = schema.fields();
        String[] columns = new String[fields.length];
        for (int i = 0; i < fields.length; i++) {
            columns[i] = dialect.quoteIdentifier(fields[i].name());
        }
        Function1<Object, Object> toCatalyst = CatalystTypeConverters.createToCatalystConverter(schema);
        try (BufferAllocator allocator =
                        ArrowUtils.rootAllocator().newChildAllocator("jdbc_read", 0, Long.MAX_VALUE);
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(schema, timeZone, true), allocator);
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                ArrowStreamWriter out = new ArrowStreamWriter(root, null, Channels.newChannel(buffer))) {
            ArrowWriter writer = ArrowWriter.create(root);
            out.start();
            int pending = 0;
            for (JDBCPartition partition : partitions) {
                String sql = dialect.getJdbcSQLQueryBuilder(options)
                        .withColumns(columns)
                        .withPredicates(new Predicate[0], partition)
                        .build();
                try (Connection conn = connect(dialect, options, partition.idx())) {
                  try {
                    Option<String> init = options.sessionInitStatement();
                    if (init.isDefined()) {
                        try (PreparedStatement statement = conn.prepareStatement(init.get())) {
                            statement.execute();
                        }
                    }
                    try (PreparedStatement statement = conn.prepareStatement(
                            sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                        statement.setFetchSize(options.fetchSize());
                        statement.setQueryTimeout(options.queryTimeout());
                        try (ResultSet rs = statement.executeQuery()) {
                            scala.collection.Iterator<Row> rows = JdbcUtils.resultSetToRows(rs, schema, dialect);
                            while (rows.hasNext()) {
                                writer.write((InternalRow) toCatalyst.apply(rows.next()));
                                if (++pending == BATCH_ROWS) {
                                    writer.finish();
                                    out.writeBatch();
                                    writer.reset();
                                    pending = 0;
                                }
                            }
                        }
                    }
                  } catch (Exception e) {
                    throw stageFailure(partition.idx(), e);
                  }
                }
            }
            writer.finish();
            out.writeBatch();
            out.end();
            return buffer.toByteArray();
        }
    }

    // ---- write: JdbcRelationProvider.createRelation ----

    private static byte[] write(JsonNode config, byte[] arrowIpc) throws Throwable {
        JdbcOptionsInWrite options = new JdbcOptionsInWrite(options(config));
        boolean caseSensitive = config.path("caseSensitive").asBoolean(false);
        String mode = config.path("mode").asText("errorifexists");
        JdbcDialect dialect = JdbcDialects.get(options.url());
        // ponytail: all rows are held in memory and written as one partition.
        List<Row> rows = new ArrayList<>();
        StructType schema;
        try (BufferAllocator allocator =
                        ArrowUtils.rootAllocator().newChildAllocator("jdbc_write", 0, Long.MAX_VALUE);
                ArrowReader reader = new ArrowStreamReader(new ByteArrayInputStream(arrowIpc), allocator)) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            schema = ArrowUtils.fromArrowSchema(root.getSchema());
            Function1<Object, Object> toScala = CatalystTypeConverters.createToScalaConverter(schema);
            while (reader.loadNextBatch()) {
                List<FieldVector> vectors = root.getFieldVectors();
                ColumnVector[] columns = new ColumnVector[vectors.size()];
                for (int i = 0; i < columns.length; i++) {
                    columns[i] = new ArrowColumnVector(vectors.get(i));
                }
                ColumnarBatch batch = new ColumnarBatch(columns, root.getRowCount());
                Iterator<InternalRow> it = batch.rowIterator();
                while (it.hasNext()) {
                    rows.add((Row) toScala.apply(it.next()));
                }
            }
        }
        try (Connection conn = connect(dialect, options, -1)) {
            boolean exists = JdbcUtils.tableExists(conn, options);
            Option<StructType> tableSchema;
            if (exists) {
                switch (mode) {
                    case "overwrite":
                        if (options.isTruncate()
                                && JdbcUtils.isCascadingTruncateTable(options.url())
                                        .contains(Boolean.FALSE)) {
                            JdbcUtils.truncateTable(conn, options);
                            tableSchema = JdbcUtils.getSchemaOption(conn, options);
                        } else {
                            JdbcUtils.dropTable(conn, options.table(), options);
                            JdbcUtils.createTable(conn, options.table(), schema, caseSensitive, options);
                            tableSchema = Option.apply(schema);
                        }
                        break;
                    case "append":
                        tableSchema = JdbcUtils.getSchemaOption(conn, options);
                        break;
                    case "ignore":
                        return emptyResult();
                    default:
                        throw QueryCompilationErrors.tableOrViewAlreadyExistsError(options.table());
                }
            } else {
                JdbcUtils.createTable(conn, options.table(), schema, caseSensitive, options);
                tableSchema = Option.apply(schema);
            }
            String insert = JdbcUtils.getInsertStatement(
                    options.table(), schema, tableSchema, caseSensitive, dialect);
            try {
              JdbcUtils.savePartition(
                    options.table(),
                    CollectionConverters.asScala(rows.iterator()),
                    schema,
                    insert,
                    options.batchSize(),
                    dialect,
                    options.isolationLevel(),
                    options);
            } catch (Exception e) {
              throw stageFailure(0, e);
            }
        }
        return emptyResult();
    }

    private static byte[] emptyResult() throws Exception {
        try (BufferAllocator allocator =
                        ArrowUtils.rootAllocator().newChildAllocator("jdbc_empty", 0, Long.MAX_VALUE);
                VectorSchemaRoot root = VectorSchemaRoot.create(
                        new org.apache.arrow.vector.types.pojo.Schema(List.of()), allocator);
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
