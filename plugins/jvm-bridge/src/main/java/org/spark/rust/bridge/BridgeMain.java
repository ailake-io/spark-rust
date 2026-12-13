package org.spark.rust.bridge;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import java.io.IOException;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import spark.rust.plugin.v1.DescribeRequest;
import spark.rust.plugin.v1.DescribeResponse;
import spark.rust.plugin.v1.ExternalPluginGrpc;
import spark.rust.plugin.v1.InvokeRequest;
import spark.rust.plugin.v1.InvokeResponse;
import io.grpc.stub.StreamObserver;

public final class BridgeMain {
    private BridgeMain() {}

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = Integer.parseInt(System.getenv().getOrDefault("SPARK_RUST_PLUGIN_PORT", "15053"));
        Server server = ServerBuilder.forPort(port)
                .addService(new PluginService())
                .build()
                .start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
        System.out.println("JVM plugin bridge listening on port " + port);
        server.awaitTermination();
    }

    private static final class PluginService extends ExternalPluginGrpc.ExternalPluginImplBase {
        private final Map<String, OperationProvider> providers = new ConcurrentHashMap<>();

        PluginService() {
            ServiceLoader.load(OperationProvider.class)
                    .forEach(provider -> providers.put(provider.operation(), provider));
        }

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> response) {
            response.onNext(DescribeResponse.newBuilder()
                    .setName("jvm-bridge")
                    .setVersion("0.1.0")
                    .setProtocolMajor(1)
                    .setProtocolMinor(0)
                    .addAllCapabilities(providers.keySet().stream().sorted().toList())
                    .build());
            response.onCompleted();
        }

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> response) {
            String operation = request.getOperation();
            OperationProvider provider = providers.get(operation);
            if (provider == null) {
                // Longest-prefix routing lets parameterized operations such as
                // "scalar_udf:<class-name>" reach the generic UDF provider.
                int bestLength = -1;
                for (Map.Entry<String, OperationProvider> entry : providers.entrySet()) {
                    String prefix = entry.getKey();
                    if (operation.startsWith(prefix) && prefix.length() > bestLength) {
                        bestLength = prefix.length();
                        provider = entry.getValue();
                    }
                }
            }
            if (provider == null) {
                response.onNext(InvokeResponse.newBuilder()
                        .setError("unsupported operation: " + operation)
                        .build());
                response.onCompleted();
                return;
            }
            try {
                byte[] output =
                        provider.invoke(
                                operation,
                                request.getArrowIpc().toByteArray(),
                                request.getAuxPayload().toByteArray());
                response.onNext(InvokeResponse.newBuilder()
                        .setArrowIpc(com.google.protobuf.ByteString.copyFrom(output))
                        .build());
            } catch (Throwable error) {
                response.onNext(InvokeResponse.newBuilder()
                        .setError(error.getMessage() == null ? error.getClass().getName() : error.getMessage())
                        .build());
            }
            response.onCompleted();
        }
    }
}
