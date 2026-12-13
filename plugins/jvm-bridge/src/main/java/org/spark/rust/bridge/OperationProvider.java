package org.spark.rust.bridge;

/** Implementado por extensões Java/Scala carregadas no processo bridge. */
public interface OperationProvider {
    String operation();

    byte[] invoke(String operation, byte[] arrowIpc) throws Exception;

    /** Variant carrying an auxiliary payload (e.g. serialized Scala UDF bytes). */
    default byte[] invoke(String operation, byte[] arrowIpc, byte[] auxPayload) throws Exception {
        return invoke(operation, arrowIpc);
    }
}
