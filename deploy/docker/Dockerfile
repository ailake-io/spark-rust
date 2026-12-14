# Runtime image for spark-rust master / worker / connect.
# Binaries come from `deploy/docker/build.sh` (cargo build --release on the
# host), so the image needs no Rust toolchain.
FROM ubuntu:24.04
# WITH_JVM=1 adds Java 21 and the JVM bridge for Java/Scala UDFs and JARs.
ARG WITH_JVM=0
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates python3 tini \
      $( [ "$WITH_JVM" = 1 ] && echo openjdk-21-jre-headless ) \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /opt/spark-rust spark \
 && mkdir /data && chown spark /data
COPY deploy/docker/bin/ /usr/local/bin/
COPY deploy/docker/jvm/ /opt/jvm-bridge/
ENV SPARK_RUST_PLUGIN_HOME=/opt/jvm-bridge
USER spark
ENV TZ=UTC
WORKDIR /opt/spark-rust
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["master"]
