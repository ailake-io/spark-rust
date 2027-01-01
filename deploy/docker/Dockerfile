# Runtime image for spark-rust master / worker / connect (Linux amd64 / arm64).
# Binaries come from `deploy/docker/build.sh` (cargo build --release on the
# host or CI runner), so the image needs no Rust toolchain.
FROM ubuntu:24.04

ARG VERSION=1.0.1
# WITH_JVM=1 adds Java 21 and the JVM bridge for Java/Scala UDFs and JARs.
ARG WITH_JVM=0

LABEL org.opencontainers.image.title="spark-rust" \
      org.opencontainers.image.description="Apache Spark 4.3.0-compatible distributed SQL, DataFrame, Streaming, ML, GraphX and RDD engine in Rust" \
      org.opencontainers.image.url="https://github.com/ailake-io/spark-rust" \
      org.opencontainers.image.source="https://github.com/ailake-io/spark-rust" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates python3 tini \
      $( [ "$WITH_JVM" = 1 ] && echo openjdk-21-jre-headless ) \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /opt/spark-rust spark \
 && mkdir /data && chown spark /data

COPY deploy/docker/bin/ /usr/local/bin/
COPY deploy/docker/jvm/ /opt/jvm-bridge/

RUN if [ -x /usr/local/bin/spark-rust-bin ]; then \
      ln -sf /usr/local/bin/spark-rust-bin /usr/local/bin/master \
   && ln -sf /usr/local/bin/spark-rust-bin /usr/local/bin/worker \
   && ln -sf /usr/local/bin/spark-rust-bin /usr/local/bin/connect; \
    fi \
 && ln -sf /usr/local/bin/master /usr/local/bin/spark-rust-master \
 && ln -sf /usr/local/bin/worker /usr/local/bin/spark-rust-worker \
 && ln -sf /usr/local/bin/connect /usr/local/bin/spark-rust-connect

ENV SPARK_RUST_PLUGIN_HOME=/opt/jvm-bridge
USER spark
ENV TZ=UTC
WORKDIR /opt/spark-rust
EXPOSE 7077 8080 15002
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["master"]
