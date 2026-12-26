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

    /**
     * The plugin token's checks. The token never crosses the wire: the
     * bridge answers the engine's Describe nonce with
     * HMAC(token, "bridge|" + nonce), and every Invoke carries a fresh
     * timestamped nonce with HMAC(token, "engine|" + nonce + "|" + operation
     * + "|" + sha256(arrow_ipc) + "|" + sha256(aux_payload)). A nonce is
     * recorded only once its MAC holds, is refused again within the time
     * window, and a full nonce cache refuses calls.
     */
    static final class Auth {
        static final io.grpc.Metadata.Key<String> NONCE =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-nonce", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        static final io.grpc.Metadata.Key<String> MAC =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-mac", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        static final io.grpc.Metadata.Key<String> PROOF =
                io.grpc.Metadata.Key.of("x-spark-rust-plugin-proof", io.grpc.Metadata.ASCII_STRING_MARSHALLER);
        static final io.grpc.Context.Key<String> CALL_NONCE = io.grpc.Context.key("plugin-nonce");
        static final io.grpc.Context.Key<String> CALL_MAC = io.grpc.Context.key("plugin-mac");
        static final long WINDOW_MILLIS = 120_000;
        static final int MAX_NONCES = 1_000_000;
        static byte[] token;
        private static final java.util.Map<String, Long> seen = new java.util.HashMap<>();

        static String hmac(String text) {
            try {
                javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
                mac.init(new javax.crypto.spec.SecretKeySpec(token, "HmacSHA256"));
                return hex(mac.doFinal(text.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            } catch (java.security.GeneralSecurityException e) {
                throw new IllegalStateException(e);
            }
        }

        static String sha256(byte[] data) {
            try {
                return hex(java.security.MessageDigest.getInstance("SHA-256").digest(data));
            } catch (java.security.GeneralSecurityException e) {
                throw new IllegalStateException(e);
            }
        }

        private static String hex(byte[] bytes) {
            StringBuilder out = new StringBuilder();
            for (byte b : bytes) {
                out.append(String.format("%02x", b));
            }
            return out.toString();
        }

        /** `millis-random`, within the window of now. */
        static boolean timely(String nonce) {
            if (nonce == null || nonce.length() < 40) {
                return false;
            }
            int dash = nonce.indexOf('-');
            try {
                long at = Long.parseLong(nonce.substring(0, dash));
                return Math.abs(System.currentTimeMillis() - at) <= WINDOW_MILLIS;
            } catch (RuntimeException e) {
                return false;
            }
        }

        /** Whether this Invoke's MAC holds; records its nonce once it does. */
        static boolean verify(String nonce, String given, String operation, byte[] ipc, byte[] aux) {
            if (token == null) {
                return true;
            }
            if (!timely(nonce) || given == null) {
                return false;
            }
            String wanted = hmac("engine|" + nonce + "|" + operation + "|" + sha256(ipc) + "|" + sha256(aux));
            if (!java.security.MessageDigest.isEqual(
                    wanted.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    given.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                return false;
            }
            synchronized (seen) {
                long now = System.currentTimeMillis();
                seen.values().removeIf(at -> now - at > 2 * WINDOW_MILLIS);
                if (seen.size() >= MAX_NONCES || seen.containsKey(nonce)) {
                    return false;
                }
                seen.put(nonce, now);
            }
            return true;
        }
    }

    /** Describe answers the nonce with the bridge's proof; Invoke's MAC is checked with its body. */
    private static final class TokenCheck implements io.grpc.ServerInterceptor {
        TokenCheck(String token) {
            Auth.token = token == null || token.isEmpty()
                    ? null
                    : token.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }

        @Override
        public <Q, R> io.grpc.ServerCall.Listener<Q> interceptCall(
                io.grpc.ServerCall<Q, R> call, io.grpc.Metadata headers, io.grpc.ServerCallHandler<Q, R> next) {
            if (Auth.token == null) {
                return next.startCall(call, headers);
            }
            if (call.getMethodDescriptor().getFullMethodName().endsWith("/Describe")) {
                String nonce = headers.get(Auth.NONCE);
                if (nonce == null || nonce.length() < 32) {
                    return next.startCall(call, headers);
                }
                String answer = Auth.hmac("bridge|" + nonce);
                return next.startCall(new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<Q, R>(call) {
                    @Override
                    public void sendHeaders(io.grpc.Metadata responseHeaders) {
                        responseHeaders.put(Auth.PROOF, answer);
                        super.sendHeaders(responseHeaders);
                    }
                }, headers);
            }
            String nonce = headers.get(Auth.NONCE);
            if (!Auth.timely(nonce) || headers.get(Auth.MAC) == null) {
                call.close(io.grpc.Status.UNAUTHENTICATED.withDescription("bad plugin token"), new io.grpc.Metadata());
                return new io.grpc.ServerCall.Listener<Q>() {};
            }
            io.grpc.Context context = io.grpc.Context.current()
                    .withValue(Auth.CALL_NONCE, nonce)
                    .withValue(Auth.CALL_MAC, headers.get(Auth.MAC));
            return io.grpc.Contexts.interceptCall(context, call, headers, next);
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
            if (!Auth.verify(
                    Auth.CALL_NONCE.get(),
                    Auth.CALL_MAC.get(),
                    operation,
                    request.getArrowIpc().toByteArray(),
                    request.getAuxPayload().toByteArray())) {
                response.onError(io.grpc.Status.UNAUTHENTICATED.withDescription("bad plugin token").asRuntimeException());
                return;
            }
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
