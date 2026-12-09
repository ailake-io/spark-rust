package org.spark.rust.bridge;

/** Implementado por extensões Java/Scala carregadas no processo bridge. */
public interface OperationProvider {
    String operation();

    byte[] invoke(byte[] arrowIpc) throws Exception;
}
