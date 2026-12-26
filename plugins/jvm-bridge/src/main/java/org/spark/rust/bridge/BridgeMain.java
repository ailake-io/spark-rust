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
        // The bridge runs user code (reflect, Java/Scala UDFs): loopback only
        // unless SPARK_RUST_PLUGIN_BIND says otherwise, and every call must
        // carry SPARK_RUST_PLUGIN_TOKEN when it is set (the engine sets it).
        String bind = System.getenv().getOrDefault("SPARK_RUST_PLUGIN_BIND", "127.0.0.1");
        String token = System.getenv("SPARK_RUST_PLUGIN_TOKEN");
        if (token == null || token.isEmpty()) {
            System.err.println("WARNING: SPARK_RUST_PLUGIN_TOKEN is not set; any local process can call this bridge");
        }
        Server server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
                .forAddress(new java.net.InetSocketAddress(bind, port))
                .addService(io.grpc.ServerInterceptors.intercept(new PluginService(), new TokenCheck(token)))
                .build()
                .start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
        // Started by an engine: go away with it (no orphan holding the port).
        String parent = System.getenv("SPARK_RUST_PLUGIN_PARENT_PID");
        if (parent != null && !parent.isBlank()) {
            ProcessHandle.of(Long.parseLong(parent.trim())).ifPresentOrElse(
                    handle -> handle.onExit().thenRun(() -> {
                        server.shutdownNow();
                        System.exit(0);
                    }),
                    () -> System.exit(0));
        }
        System.out.println("JVM plugin bridge listening on " + bind + ":" + port);
        server.awaitTermination();
    }

    /** Refuses calls without the engine's token (constant-time comparison). */
    private static final class TokenCheck implements io.grpc.ServerInterceptor {
        static final io.grpc.Metadata.Key<String> MAC =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-mac", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        /** Nonces already used by the engine: a captured MAC cannot be replayed. */
        private final java.util.Map<String, Boolean> seen = java.util.Collections.synchronizedMap(
                new java.util.LinkedHashMap<String, Boolean>() {
                    @Override
                    protected boolean removeEldestEntry(java.util.Map.Entry<String, Boolean> eldest) {
                        return size() > 100_000;
                    }
                });
        private final byte[] expected;

        TokenCheck(String token) {
            this.expected = token == null || token.isEmpty()
                    ? null
                    : token.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }

        static final io.grpc.Metadata.Key<String> NONCE =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-nonce", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        static final io.grpc.Metadata.Key<String> PROOF =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-proof", io.grpc.Metadata.ASCII_STRING_MARSHALLER);

        /** hex(HMAC-SHA256(token, text)). */
        private String proof(String nonce) {
            try {
                javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
                mac.init(new javax.crypto.spec.SecretKeySpec(expected, "HmacSHA256"));
                byte[] out = mac.doFinal(nonce.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                StringBuilder hex = new StringBuilder();
                for (byte b : out) {
                    hex.append(String.format("%02x", b));
                }
                return hex.toString();
            } catch (java.security.GeneralSecurityException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public <Q, R> io.grpc.ServerCall.Listener<Q> interceptCall(
                io.grpc.ServerCall<Q, R> call, io.grpc.Metadata headers, io.grpc.ServerCallHandler<Q, R> next) {
            // Describe needs no token: it answers the engine's nonce with a proof.
            if (call.getMethodDescriptor().getFullMethodName().endsWith("/Describe")) {
                String nonce = headers.get(NONCE);
                if (expected == null || nonce == null) {
                    return next.startCall(call, headers);
                }
                String answer = proof("bridge|" + nonce);
                return next.startCall(new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<Q, R>(call) {
                    @Override
                    public void sendHeaders(io.grpc.Metadata responseHeaders) {
                        responseHeaders.put(PROOF, answer);
                        super.sendHeaders(responseHeaders);
                    }
                }, headers);
            }
            if (expected != null) {
                // The engine proves it holds the token with a one-time MAC.
                String nonce = headers.get(NONCE);
                String given = headers.get(MAC);
                boolean fresh = nonce != null && nonce.length() >= 32 && seen.putIfAbsent(nonce, Boolean.TRUE) == null;
                byte[] actual = given == null ? new byte[0] : given.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                byte[] wanted = fresh
                        ? proof("engine|" + nonce).getBytes(java.nio.charset.StandardCharsets.UTF_8)
                        : new byte[] {1};
                if (!fresh || !java.security.MessageDigest.isEqual(wanted, actual)) {
                    call.close(io.grpc.Status.UNAUTHENTICATED.withDescription("bad plugin token"), new io.grpc.Metadata());
                    return new io.grpc.ServerCall.Listener<Q>() {};
                }
            }
            return next.startCall(call, headers);
        }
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
