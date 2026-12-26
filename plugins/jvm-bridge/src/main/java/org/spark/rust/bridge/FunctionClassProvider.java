package org.spark.rust.bridge;

import java.nio.charset.StandardCharsets;

/**
 * What {@code CREATE FUNCTION ... AS 'class'} can do with a class, as Spark's
 * in-memory catalog decides it. The operation is
 * {@code function_class:<fully-qualified-class-name>}; the answer is UTF-8
 * text: {@code missing}, {@code udaf\t<result type SQL>} for a
 * {@code UserDefinedAggregateFunction}, or {@code other} (Spark's
 * NO_HANDLER_FOR_UDAF).
 */
public final class FunctionClassProvider implements OperationProvider {

    @Override
    public String operation() {
        return "function_class:";
    }

    @Override
    public byte[] invoke(String operation, byte[] arrowIpc) throws Exception {
        String className = operation.substring("function_class:".length());
        ClassLoader loader = JavaScalarUdfProvider.userClassLoader();
        Class<?> cls;
        try {
            cls = Class.forName(className, false, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            return "missing".getBytes(StandardCharsets.UTF_8);
        }
        Class<?> udaf;
        try {
            udaf = Class.forName(
                    "org.apache.spark.sql.expressions.UserDefinedAggregateFunction", false, loader);
        } catch (ClassNotFoundException e) {
            udaf = null;
        }
        if (udaf == null || !udaf.isAssignableFrom(cls)) {
            return "other".getBytes(StandardCharsets.UTF_8);
        }
        Object instance = Class.forName(className, true, loader).getDeclaredConstructor().newInstance();
        Object dataType = cls.getMethod("dataType").invoke(instance);
        String sql = (String) dataType.getClass().getMethod("sql").invoke(dataType);
        return ("udaf\t" + sql).getBytes(StandardCharsets.UTF_8);
    }
}
