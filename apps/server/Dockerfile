# The tabula-server image. Build from the repository root, which holds the crates the app's
# path dependencies point at:
#
#   docker build -f apps/server/Dockerfile -t tabula-server .
#
# The tags are kept current by Renovate; pin digests in a deployment that needs reproducible
# images.
FROM rust:1.100.1-bookworm AS build
WORKDIR /src
COPY . .
ENV SQLX_OFFLINE=true
RUN cargo build --locked --release --manifest-path apps/server/Cargo.toml --bin tabula-server

# glibc and CA certificates only; runs as the image's non-root user.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/apps/server/target/release/tabula-server /usr/local/bin/tabula-server
EXPOSE 50051 8080
ENTRYPOINT ["/usr/local/bin/tabula-server"]
