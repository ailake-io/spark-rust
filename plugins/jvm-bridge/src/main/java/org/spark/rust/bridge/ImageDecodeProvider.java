package org.spark.rust.bridge;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.ml.image.ImageSchema$;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.util.ArrowUtils;

/**
 * The image data source's decoding, by Spark's own
 * {@code ImageSchema.decode} (Java ImageIO), for the images the engine's
 * native decoder does not reproduce exactly (CMYK/YCCK JPEGs, GIF, BMP,
 * TIFF, ...).
 *
 * <p>Operation {@code image_decode:}; Arrow IPC in = {@code origin} (string)
 * and {@code data} (binary); out = {@code valid} (boolean), {@code height},
 * {@code width}, {@code nChannels}, {@code mode} (int) and {@code data}
 * (binary), one row per input row.
 */
public final class ImageDecodeProvider implements OperationProvider {

    @Override
    public String operation() {
        return "image_decode:";
    }

    /**
     * Whether ImageIO's header says the decoded pixels fit a Java array
     * (4 bytes a pixel): larger images are invalid rows, never decoded.
     */
    /** TIFF and BMP compressions that hold no separate image stream. */
    private static final java.util.Set<String> PLAIN_COMPRESSIONS = java.util.Set.of(
            "None", "CCITT RLE", "CCITT T.4", "CCITT T.6", "LZW", "ZLib", "PackBits", "Deflate",
            "BI_RGB", "BI_RLE8", "BI_RLE4", "BI_BITFIELDS");

    /**
     * Whether a TIFF or BMP image's compression may embed another codec's
     * stream (JPEG, PNG, or anything unrecognised): fails closed.
     */
    private static boolean embeddedCodec(javax.imageio.ImageReader reader) throws java.io.IOException {
        String format = reader.getFormatName().toLowerCase(java.util.Locale.ROOT);
        if (!format.startsWith("tif") && !format.equals("bmp")) {
            return false;
        }
        javax.imageio.metadata.IIOMetadata meta = reader.getImageMetadata(0);
        if (meta == null || !meta.isStandardMetadataFormatSupported()) {
            return true;
        }
        String name = null;
        org.w3c.dom.Node node = meta.getAsTree(javax.imageio.metadata.IIOMetadataFormatImpl.standardMetadataFormatName)
                .getFirstChild();
        for (; node != null; node = node.getNextSibling()) {
            if (!"Compression".equals(node.getNodeName())) {
                continue;
            }
            for (org.w3c.dom.Node child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
                org.w3c.dom.Node value = child.getAttributes() == null ? null : child.getAttributes().getNamedItem("value");
                if ("CompressionTypeName".equals(child.getNodeName()) && value != null) {
                    name = value.getNodeValue();
                }
            }
        }
        return name == null || !PLAIN_COMPRESSIONS.contains(name);
    }

    private static boolean withinBudget(byte[] encoded) {
        // Every JPEG scan walks the whole frame: more than 100 (counted as
        // FF DA pairs, which entropy data cannot hold) is a scan bomb.
        if (encoded.length > 1 && (encoded[0] & 0xff) == 0xff && (encoded[1] & 0xff) == 0xd8) {
            int scans = 0;
            for (int i = 0; i + 1 < encoded.length; i++) {
                if ((encoded[i] & 0xff) == 0xff && (encoded[i + 1] & 0xff) == 0xda && ++scans > 100) {
                    return false;
                }
            }
        }
        try (javax.imageio.stream.ImageInputStream stream =
                javax.imageio.ImageIO.createImageInputStream(new ByteArrayInputStream(encoded))) {
            java.util.Iterator<javax.imageio.ImageReader> readers = javax.imageio.ImageIO.getImageReaders(stream);
            if (!readers.hasNext()) {
                return true; // not an image ImageIO knows: decode returns no row
            }
            javax.imageio.ImageReader reader = readers.next();
            try {
                reader.setInput(stream, true, true);
                // JPEG/PNG streams inside TIFF strips/tiles or BMP can alias
                // data and declare frames other than the container's, so
                // neither the scan cap nor this budget would bound them:
                // refused (an invalid row) instead of decoded.
                if (embeddedCodec(reader)) {
                    return false;
                }
                // ImageIO's raster plus Spark's BGR copy: about 8 bytes a pixel,
                // within half the heap and a Java array.
                long pixels = Math.multiplyExact((long) reader.getWidth(0), (long) reader.getHeight(0));
                long bytes = Math.multiplyExact(pixels, 8L);
                return bytes / 2 <= Integer.MAX_VALUE && bytes <= Runtime.getRuntime().maxMemory() / 2;
            } finally {
                reader.dispose();
            }
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        System.setProperty("java.awt.headless", "true");
        try (BufferAllocator allocator =
                        ArrowUtils.rootAllocator().newChildAllocator("image_decode", 0, Long.MAX_VALUE);
                ArrowReader reader = new ArrowStreamReader(new ByteArrayInputStream(arrowIpc), allocator)) {
            VectorSchemaRoot input = reader.getVectorSchemaRoot();
            Schema schema = new Schema(List.of(
                    new Field("valid", FieldType.nullable(new ArrowType.Bool()), null),
                    new Field("height", FieldType.nullable(new ArrowType.Int(32, true)), null),
                    new Field("width", FieldType.nullable(new ArrowType.Int(32, true)), null),
                    new Field("nChannels", FieldType.nullable(new ArrowType.Int(32, true)), null),
                    new Field("mode", FieldType.nullable(new ArrowType.Int(32, true)), null),
                    new Field("data", FieldType.nullable(new ArrowType.Binary()), null)));
            try (VectorSchemaRoot out = VectorSchemaRoot.create(schema, allocator);
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    ArrowStreamWriter writer = new ArrowStreamWriter(out, null, Channels.newChannel(bytes))) {
                writer.start();
                while (reader.loadNextBatch()) {
                    VarCharVector origins = (VarCharVector) input.getVector("origin");
                    VarBinaryVector data = (VarBinaryVector) input.getVector("data");
                    int rows = input.getRowCount();
                    out.allocateNew();
                    for (int i = 0; i < rows; i++) {
                        String origin = origins.isNull(i) ? null : new String(origins.get(i), java.nio.charset.StandardCharsets.UTF_8);
                        byte[] encoded = data.isNull(i) ? new byte[0] : data.get(i);
                        scala.Option<Row> decoded;
                        try {
                            decoded = withinBudget(encoded)
                                    ? ImageSchema$.MODULE$.decode(origin, encoded)
                                    : scala.Option.empty();
                        } catch (OutOfMemoryError e) {
                            decoded = scala.Option.empty(); // one huge image is an invalid row
                        }
                        boolean valid = decoded.isDefined();
                        ((BitVector) out.getVector(0)).setSafe(i, valid ? 1 : 0);
                        if (valid) {
                            Row image = decoded.get().getStruct(0);
                            ((IntVector) out.getVector(1)).setSafe(i, image.getInt(1));
                            ((IntVector) out.getVector(2)).setSafe(i, image.getInt(2));
                            ((IntVector) out.getVector(3)).setSafe(i, image.getInt(3));
                            ((IntVector) out.getVector(4)).setSafe(i, image.getInt(4));
                            ((VarBinaryVector) out.getVector(5)).setSafe(i, (byte[]) image.get(5));
                        } else {
                            for (int c = 1; c < 6; c++) {
                                out.getVector(c).setNull(i);
                            }
                        }
                    }
                    for (int c = 0; c < 6; c++) {
                        out.getVector(c).setValueCount(rows);
                    }
                    out.setRowCount(rows);
                    writer.writeBatch();
                }
                writer.end();
                return bytes.toByteArray();
            }
        }
    }
}
