package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * JDBC read/write provider for Spark Connect `jdbc` data sources.
 * Operations: {@code jdbc_read:} (aux = JSON config, Arrow IPC ignored,
 * returns the query result as one Arrow batch) and {@code jdbc_write:}
 * (aux = JSON config with mode, Arrow IPC = rows to insert).
 * Config keys: url, dbtable, user, password, driver, predicates (read),
 * mode (write: overwrite|append|errorifexists|ignore).
 */
public final class JdbcBridgeProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String operation() {
        return "jdbc_";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException(
                "jdbc operations require config in aux_payload");
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        String driver = text(config, "driver", null);
        if (driver != null && !driver.isBlank()) {
            Class.forName(driver, true, loader);
        }
        Properties props = new Properties();
        String user = text(config, "user", null);
        String password = text(config, "password", null);
        if (user != null) {
            props.setProperty("user", user);
        }
        if (password != null) {
            props.setProperty("password", password);
        }
        String url = text(config, "url", null);
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("jdbc config requires url");
        }
        String dbtable = text(config, "dbtable", null);
        if (dbtable == null || dbtable.isBlank()) {
            throw new IllegalArgumentException("jdbc config requires dbtable");
        }
        try (Connection conn = DriverManager.getConnection(url, props)) {
            if (operation.startsWith("jdbc_read:")) {
                return doRead(conn, config, dbtable);
            } else if (operation.startsWith("jdbc_write:")) {
                return doWrite(conn, config, dbtable, arrowIpc);
            }
            throw new IllegalArgumentException("unsupported jdbc operation: " + operation);
        }
    }

    private static String text(JsonNode config, String key, String fallback) {
        JsonNode node = config.get(key);
        return node == null || node.isNull() ? fallback : node.asText();
    }

    private static byte[] doRead(Connection conn, JsonNode config, String dbtable)
            throws Exception {
        String tableRef = dbtable.trim();
        String sql;
        JsonNode predicates = config.get("predicates");
        List<String> preds = new ArrayList<>();
        if (predicates != null && predicates.isArray()) {
            for (JsonNode p : predicates) {
                preds.add(p.asText());
            }
        }
        String base = tableRef.startsWith("(") ? tableRef : "SELECT * FROM " + tableRef;
        if (tableRef.startsWith("(")) {
            sql = base;
        } else {
            sql = base;
        }
        if (!preds.isEmpty()) {
            if (tableRef.startsWith("(")) {
                sql = "SELECT * FROM " + tableRef + " WHERE " + String.join(" AND ", preds);
            } else {
                sql = sql + " WHERE " + String.join(" AND ", preds);
            }
        }
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                java.sql.Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            ResultSetMetaData meta = rs.getMetaData();
            int cols = meta.getColumnCount();
            List<Field> fields = new ArrayList<>();
            for (int i = 1; i <= cols; i++) {
                fields.add(
                        new Field(
                                meta.getColumnLabel(i),
                                FieldType.nullable(arrowTypeForJdbc(meta.getColumnType(i), meta.getPrecision(i), meta.getScale(i))),
                                null));
            }
            Schema schema = new Schema(fields);
            try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    ArrowStreamWriter writer =
                            new ArrowStreamWriter(root, null, Channels.newChannel(buffer))) {
                int row = 0;
                while (rs.next()) {
                    for (int i = 1; i <= cols; i++) {
                        setVectorValue(
                                root.getVector(i - 1), row, rs, i, meta.getColumnType(i));
                    }
                    row++;
                }
                for (FieldVector v : root.getFieldVectors()) {
                    v.setValueCount(row);
                }
                root.setRowCount(row);
                writer.start();
                writer.writeBatch();
                writer.close();
                return buffer.toByteArray();
            }
        }
    }

    private static ArrowType arrowTypeForJdbc(int jdbcType, int precision, int scale) {
        switch (jdbcType) {
            case Types.BOOLEAN:
            case Types.BIT:
                return new ArrowType.Bool();
            case Types.TINYINT:
                return new ArrowType.Int(8, true);
            case Types.SMALLINT:
                return new ArrowType.Int(16, true);
            case Types.INTEGER:
                return new ArrowType.Int(32, true);
            case Types.BIGINT:
                return new ArrowType.Int(64, true);
            case Types.REAL:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case Types.FLOAT:
            case Types.DOUBLE:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case Types.DECIMAL:
            case Types.NUMERIC:
                return new ArrowType.Decimal(precision > 0 ? precision : 38, scale, 128);
            case Types.DATE:
                return new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY);
            case Types.TIMESTAMP:
                return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
                return new ArrowType.Binary();
            default:
                return new ArrowType.Utf8();
        }
    }

    private static void setVectorValue(
            FieldVector vector, int row, ResultSet rs, int col, int jdbcType)
            throws Exception {
        Object value = rs.getObject(col);
        if (value == null) {
            vector.setNull(row);
            return;
        }
        if (vector instanceof BitVector) {
            ((BitVector) vector).setSafe(row, rs.getBoolean(col) ? 1 : 0);
        } else if (vector instanceof TinyIntVector) {
            ((TinyIntVector) vector).setSafe(row, rs.getByte(col));
        } else if (vector instanceof SmallIntVector) {
            ((SmallIntVector) vector).setSafe(row, rs.getShort(col));
        } else if (vector instanceof IntVector) {
            ((IntVector) vector).setSafe(row, rs.getInt(col));
        } else if (vector instanceof org.apache.arrow.vector.BigIntVector) {
            ((org.apache.arrow.vector.BigIntVector) vector).setSafe(row, rs.getLong(col));
        } else if (vector instanceof Float4Vector) {
            ((Float4Vector) vector).setSafe(row, rs.getFloat(col));
        } else if (vector instanceof Float8Vector) {
            ((Float8Vector) vector).setSafe(row, rs.getDouble(col));
        } else if (vector instanceof DecimalVector) {
            BigDecimal bd = rs.getBigDecimal(col);
            if (bd == null) {
                vector.setNull(row);
            } else {
                ((DecimalVector) vector).setSafe(row, bd);
            }
        } else if (vector instanceof DateDayVector) {
            Date d = rs.getDate(col);
            ((DateDayVector) vector).setSafe(
                    row,
                    (int) (d.getTime() / 86_400_000L));
        } else if (vector instanceof TimeStampVector) {
            Timestamp ts = rs.getTimestamp(col);
            ((TimeStampVector) vector).setSafe(row, ts.getTime() * 1000L);
        } else if (vector instanceof VarBinaryVector) {
            ((VarBinaryVector) vector).setSafe(row, rs.getBytes(col));
        } else if (vector instanceof VarCharVector) {
            String s = rs.getString(col);
            ((VarCharVector) vector).setSafe(
                    row, s == null ? null : s.getBytes(StandardCharsets.UTF_8));
        } else {
            vector.setNull(row);
        }
    }

    private static byte[] doWrite(
            Connection conn, JsonNode config, String dbtable, byte[] arrowIpc) throws Exception {
        String mode = text(config, "mode", "errorifexists").toLowerCase();
        boolean exists = tableExists(conn, dbtable);
        if ("ignore".equals(mode) && exists) {
            return emptyResult();
        }
        if ("errorifexists".equals(mode) && exists) {
            throw new SQLException("table already exists: " + dbtable);
        }
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                ByteArrayInputStream input = new ByteArrayInputStream(arrowIpc);
                ArrowReader reader = new ArrowStreamReader(input, allocator)) {
            boolean created = exists;
            if ("overwrite".equals(mode) && exists) {
                try (java.sql.Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE " + dbtable);
                }
                created = false;
            }
            PreparedStatement ps = null;
            try {
                while (reader.loadNextBatch()) {
                    VectorSchemaRoot root = reader.getVectorSchemaRoot();
                    Schema schema = root.getSchema();
                    if (!created) {
                        StringBuilder ddl = new StringBuilder("CREATE TABLE ");
                        ddl.append(dbtable).append(" (");
                        for (int i = 0; i < schema.getFields().size(); i++) {
                            if (i > 0) {
                                ddl.append(", ");
                            }
                            Field f = schema.getFields().get(i);
                            ddl.append(f.getName()).append(" ");
                            ddl.append(jdbcTypeForArrow(f.getType()));
                        }
                        ddl.append(")");
                        try (java.sql.Statement stmt = conn.createStatement()) {
                            stmt.execute(ddl.toString());
                        }
                        created = true;
                    }
                    if (ps == null) {
                        StringBuilder insert = new StringBuilder("INSERT INTO ");
                        insert.append(dbtable).append(" VALUES (");
                        for (int i = 0; i < schema.getFields().size(); i++) {
                            if (i > 0) {
                                insert.append(", ");
                            }
                            insert.append("?");
                        }
                        insert.append(")");
                        ps = conn.prepareStatement(insert.toString());
                    }
                    int rows = root.getRowCount();
                    for (int r = 0; r < rows; r++) {
                        for (int c = 0; c < schema.getFields().size(); c++) {
                            bindValue(ps, c + 1, root.getVector(c), r);
                        }
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            } finally {
                if (ps != null) {
                    ps.close();
                }
            }
            return emptyResult();
        }
    }

    private static byte[] emptyResult() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(new Schema(List.of()), allocator);
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                ArrowStreamWriter writer =
                        new ArrowStreamWriter(root, null, Channels.newChannel(buffer))) {
            root.setRowCount(0);
            writer.start();
            writer.writeBatch();
            writer.close();
            return buffer.toByteArray();
        }
    }

    private static boolean tableExists(Connection conn, String dbtable) {
        try (java.sql.Statement stmt = conn.createStatement()) {
            stmt.executeQuery("SELECT 1 FROM " + dbtable + " WHERE 1 = 0");
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private static String jdbcTypeForArrow(ArrowType type) {
        if (type instanceof ArrowType.Bool) {
            return "BOOLEAN";
        }
        if (type instanceof ArrowType.Int) {
            int bits = ((ArrowType.Int) type).getBitWidth();
            if (bits <= 8) return "TINYINT";
            if (bits <= 16) return "SMALLINT";
            if (bits <= 32) return "INTEGER";
            return "BIGINT";
        }
        if (type instanceof ArrowType.FloatingPoint) {
            return ((ArrowType.FloatingPoint) type).getPrecision()
                            == FloatingPointPrecision.SINGLE
                    ? "REAL"
                    : "DOUBLE";
        }
        if (type instanceof ArrowType.Decimal) {
            ArrowType.Decimal d = (ArrowType.Decimal) type;
            return "DECIMAL(" + d.getPrecision() + "," + d.getScale() + ")";
        }
        if (type instanceof ArrowType.Date) {
            return "DATE";
        }
        if (type instanceof ArrowType.Timestamp) {
            return "TIMESTAMP";
        }
        if (type instanceof ArrowType.Binary) {
            return "VARBINARY(4096)";
        }
        return "VARCHAR(4096)";
    }

    private static void bindValue(
            PreparedStatement ps, int index, FieldVector vector, int row) throws Exception {
        if (vector.isNull(row)) {
            ps.setNull(index, Types.NULL);
            return;
        }
        if (vector instanceof BitVector) {
            ps.setBoolean(index, ((BitVector) vector).get(row) != 0);
        } else if (vector instanceof TinyIntVector) {
            ps.setByte(index, ((TinyIntVector) vector).get(row));
        } else if (vector instanceof SmallIntVector) {
            ps.setShort(index, ((SmallIntVector) vector).get(row));
        } else if (vector instanceof IntVector) {
            ps.setInt(index, ((IntVector) vector).get(row));
        } else if (vector instanceof org.apache.arrow.vector.BigIntVector) {
            ps.setLong(index, ((org.apache.arrow.vector.BigIntVector) vector).get(row));
        } else if (vector instanceof Float4Vector) {
            ps.setFloat(index, ((Float4Vector) vector).get(row));
        } else if (vector instanceof Float8Vector) {
            ps.setDouble(index, ((Float8Vector) vector).get(row));
        } else if (vector instanceof DecimalVector) {
            ps.setBigDecimal(index, ((DecimalVector) vector).getObject(row));
        } else if (vector instanceof DateDayVector) {
            int days = ((DateDayVector) vector).get(row);
            ps.setDate(index, new Date(days * 86_400_000L));
        } else if (vector instanceof TimeStampVector) {
            ps.setTimestamp(index, new Timestamp(((TimeStampVector) vector).get(row) / 1000L));
        } else if (vector instanceof VarBinaryVector) {
            ps.setBytes(index, ((VarBinaryVector) vector).get(row));
        } else if (vector instanceof VarCharVector) {
            Object v = ((VarCharVector) vector).getObject(row);
            if (v == null) {
                ps.setString(index, null);
            } else if (v instanceof byte[]) {
                ps.setString(index, new String((byte[]) v, StandardCharsets.UTF_8));
            } else {
                ps.setString(index, v.toString());
            }
        } else {
            ps.setObject(index, vector.getObject(row));
        }
    }
}
