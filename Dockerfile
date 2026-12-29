FROM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build
# The repository's toolchain file asks for rustfmt and clippy, which a release
# build does not need and would download.
ENV RUSTUP_TOOLCHAIN=1.100.0
WORKDIR /src
COPY . .
# Only downloads are cached between builds. Compiled output is not: cargo
# decides what is up to date by file times, and a cache shared by builds of
# different checkouts would hand back objects compiled from other source.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --locked -p nightswatchdb

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
# The bucket clients (`--object-store az://...`, s3://, gs://) speak HTTPS and
# need the system's root certificates, which the slim image does not have.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /var/lib/nightswatchdb --shell /usr/sbin/nologin nwdb \
    && mkdir -p /var/lib/nightswatchdb \
    && chown nwdb /var/lib/nightswatchdb
COPY --from=build /src/target/release/nightswatchdb /usr/local/bin/nightswatchdb
USER nwdb
VOLUME /var/lib/nightswatchdb
EXPOSE 4317 4320 4322
# The server listens on every interface here, because a published port does not
# reach loopback inside a container. On such an address it does not start
# without credentials (exit code 2) unless it is told to serve everybody. Three
# ways to configure it, none of them set in this image:
#   NWDB_TOKEN         one token with every right
#   NWDB_AUTH_FILE     a mounted file of tokens with their rights, which the
#                      user 10001 can read
#   NWDB_NO_AUTH=1     no credentials: whoever reaches a port may use it
# NWDB_TLS_CERT and NWDB_TLS_KEY turn TLS on for all three ports; without them
# tokens and data can be read on the network. The API's Host check is on all
# the same: a client that reaches it by a name (a container name on a Docker
# network) needs NWDB_API_ALLOWED_HOSTS; an IP address or localhost always
# works. The SQL port (PostgreSQL protocol) has no such check; its password is
# a token with the `read` right, and with NWDB_NO_AUTH=1 it asks for none.
ENTRYPOINT ["nightswatchdb", \
    "--data-dir", "/var/lib/nightswatchdb", \
    "--otlp-grpc-addr", "0.0.0.0:4317", \
    "--api-addr", "0.0.0.0:4320", \
    "--pg-addr", "0.0.0.0:4322"]
