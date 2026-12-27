package org.spark.rust.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.util.ArrowUtils;

/**
 * Spark Connect {@code ExecuteExternalCommand} ({@code ExternalCommandRunner}):
 * instantiates a Java/Scala {@code ExternalCommandRunner} by class name, invokes
 * {@code executeCommand(command, options)}, and returns the output lines as an
 * Arrow IPC stream with a single UTF-8 column {@code value}.
 *
 * <p>Operation {@code external_command:}; aux = JSON {@code {runner, command, options}}.
 */
public final class ExternalCommandProvider implements OperationProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String operation() {
        return "external_command:";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        throw new IllegalArgumentException("external_command requires config in aux_payload");
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        JsonNode config = MAPPER.readTree(auxPayload);
        String runnerClass = config.path("runner").asText("");
        String command = config.path("command").asText("");
        if (runnerClass.isEmpty()) {
            throw new IllegalArgumentException("runner cannot be empty");
        }
        if (command.isEmpty()) {
            throw new IllegalArgumentException("command cannot be empty");
        }
        Map<String, String> options = new HashMap<>();
        JsonNode optsNode = config.path("options");
        if (optsNode.isObject()) {
            Iterator<Map.Entry<String, JsonNode>> it = optsNode.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> entry = it.next();
                options.put(entry.getKey(), entry.getValue().asText(""));
            }
        }

        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        Class<?> cls = Class.forName(runnerClass, true, loader);
        Object instance = cls.getDeclaredConstructor().newInstance();

        List<String> lines = invokeRunner(cls, instance, command, options);

        try (BufferAllocator allocator =
                ArrowUtils.rootAllocator()
                        .newChildAllocator("external_command", 0, Long.MAX_VALUE)) {
            Field valueField =
                    new Field("value", FieldType.nullable(new ArrowType.Utf8()), Collections.emptyList());
            Schema schema = new Schema(Collections.singletonList(valueField));
            try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
                VarCharVector vec = (VarCharVector) root.getVector("value");
                vec.allocateNew(lines.size());
                for (int i = 0; i < lines.size(); i++) {
                    String s = lines.get(i);
                    if (s == null) {
                        vec.setNull(i);
                    } else {
                        vec.setSafe(i, s.getBytes(StandardCharsets.UTF_8));
                    }
                }
                vec.setValueCount(lines.size());
                root.setRowCount(lines.size());
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                try (ArrowStreamWriter writer =
                        new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
                    writer.start();
                    writer.writeBatch();
                    writer.end();
                }
                return out.toByteArray();
            }
        }
    }

    private static List<String> invokeRunner(
            Class<?> cls, Object instance, String command, Map<String, String> options)
            throws Exception {
        // 1. Try standard Java Map signature: executeCommand(String, java.util.Map)
        for (Method m : cls.getMethods()) {
            if (!m.getName().equals("executeCommand") || m.getParameterCount() != 2) {
                continue;
            }
            Class<?>[] params = m.getParameterTypes();
            if (params[0].isAssignableFrom(String.class)) {
                Object result;
                if (params[1].getName().equals("org.apache.spark.sql.util.CaseInsensitiveStringMap")) {
                    Object ciMap =
                            params[1].getConstructor(Map.class).newInstance(options);
                    result = m.invoke(instance, command, ciMap);
                } else if (Map.class.isAssignableFrom(params[1])) {
                    result = m.invoke(instance, command, options);
                } else if (params[1].getName().startsWith("scala.collection.")) {
                    Object scalaMap = toScalaImmutableMap(options);
                    result = m.invoke(instance, command, scalaMap);
                } else {
                    continue;
                }
                return extractStrings(result);
            }
        }
        throw new IllegalArgumentException(
                "Runner class " + cls.getName() + " does not implement executeCommand(String, Map)");
    }

    private static Object toScalaImmutableMap(Map<String, String> options) throws Exception {
        // Build scala.collection.immutable.Map via scala.jdk.CollectionConverters
        Class<?> conv = Class.forName("scala.jdk.javaapi.CollectionConverters");
        Method asScala = conv.getMethod("asScala", Map.class);
        Object mutableScalaMap = asScala.invoke(null, options);
        Class<?> predef = Class.forName("scala.Predef$");
        Object predefModule = predef.getField("MODULE$").get(null);
        Method conforms = predef.getMethod("$conforms");
        Object ev = conforms.invoke(predefModule);
        Class<?> lt = Class.forName("scala.$less$colon$less");
        Method toMap = mutableScalaMap.getClass().getMethod("toMap", lt);
        return toMap.invoke(mutableScalaMap, ev);
    }

    private static List<String> extractStrings(Object result) throws Exception {
        List<String> lines = new ArrayList<>();
        if (result == null) {
            return lines;
        }
        if (result instanceof Iterable<?> iterable) {
            for (Object item : iterable) {
                lines.add(item == null ? null : item.toString());
            }
            return lines;
        }
        if (result instanceof String[] array) {
            Collections.addAll(lines, array);
            return lines;
        }
        // Scala Seq / IterableOnce: call .iterator() then hasNext() / next()
        Method iterMethod = result.getClass().getMethod("iterator");
        Object it = iterMethod.invoke(result);
        Method hasNext = it.getClass().getMethod("hasNext");
        Method next = it.getClass().getMethod("next");
        while (Boolean.TRUE.equals(hasNext.invoke(it))) {
            Object item = next.invoke(it);
            lines.add(item == null ? null : item.toString());
        }
        return lines;
    }
}
