# Runtime image for spark-rust master / worker / connect.
# Binaries come from `deploy/docker/build.sh` (cargo build --release on the
# host), so the image needs no Rust toolchain.
FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates python3 tini \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /opt/spark-rust spark \
 && mkdir /data && chown spark /data
COPY deploy/docker/bin/ /usr/local/bin/
USER spark
WORKDIR /opt/spark-rust
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["master"]
