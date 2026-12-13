package org.spark.rust.bridge.samples;

import org.apache.spark.sql.api.java.UDF2;

/** Sample Spark Java UDF used by bridge smoke tests: integer addition. */
public class AddUDF implements UDF2<Integer, Integer, Integer> {
    @Override
    public Integer call(Integer a, Integer b) {
        if (a == null || b == null) {
            return null;
        }
        return a + b;
    }
}
