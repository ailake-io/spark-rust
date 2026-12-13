package org.spark.rust.bridge;

/** Implementado por extensões Java/Scala carregadas no processo bridge. */
public interface OperationProvider {
    String operation();

    byte[] invoke(String operation, byte[] arrowIpc) throws Exception;
}
