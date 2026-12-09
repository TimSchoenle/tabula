# syntax=docker/dockerfile:1.29@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# The tabula-server image. Build from the repository root, which holds the crates the app's path
# dependencies point at:
#
#   docker build -f apps/server/Dockerfile -t tabula-server .
#
# Static musl binaries on `scratch`: the image holds the binaries, CA certificates and a passwd
# entry for the non-root user, nothing else. Base images are pinned by digest; Renovate bumps them.

# Global Build Args
ARG USER_ID=1001
ARG GROUP_ID=1001
ARG EXECUTION_DIRECTORY=/app

FROM lukemathwalker/cargo-chef:latest-rust-alpine@sha256:3dc65f92f830cadaa78d29ddcc8e23a22c5d6785f7758afdf50eba4e88238966 AS chef-base
ARG EXECUTION_DIRECTORY

# `build-base` for aws-lc-sys, which compiles C (rustls' provider and sqlx's TLS).
RUN apk add --no-cache \
    build-base \
    musl-dev \
    upx

WORKDIR ${EXECUTION_DIRECTORY}

# Per-architecture build parameters.
#
# Resolving them through stage names rather than a shell case makes an unsupported TARGETARCH
# fail the build immediately ("stage not found") instead of silently producing an artifact for
# the wrong target. The image is built natively on a runner of the matching architecture, so
# BUILD_TARGET is always the host triple and no cross toolchain is required.
#
# UPX_ENABLED is off on arm64: the UPX stub assumes a 4 KiB kernel page size, so packed arm64
# binaries fail to start on 64 KiB-page kernels (RHEL/CentOS arm64 and similar).
FROM chef-base AS chef-amd64
ENV BUILD_TARGET=x86_64-unknown-linux-musl \
    UPX_ENABLED=1

FROM chef-base AS chef-arm64
ENV BUILD_TARGET=aarch64-unknown-linux-musl \
    UPX_ENABLED=0

FROM chef-${TARGETARCH} AS chef

# The toolchain `rust-toolchain.toml` pins, installed once here so that every stage below
# compiles with it. Without this, `cargo chef cook` would compile the dependencies with the base
# image's Rust and the build after `COPY . .` would switch to the pinned one, discarding the
# cooked layer. The file does not list targets, so the musl target is added explicitly.
COPY rust-toolchain.toml ./
RUN rustup toolchain install && rustup target add "${BUILD_TARGET}"

# `apps/server` is a workspace of its own whose path dependencies point back into the root
# workspace's `crates/`. A recipe covers only the workspace it is prepared in, so there are two:
# the root one supplies the skeletons of the tabula crates, the app's one its dependency graph.
FROM chef AS planner
ARG EXECUTION_DIRECTORY
COPY . .
RUN cargo chef prepare --recipe-path recipe.json && \
    cd apps/server && \
    cargo chef prepare --recipe-path recipe.json

FROM chef AS builder

ARG EXECUTION_DIRECTORY
ARG TARGETARCH

# Every `query!` compiles against the committed `.sqlx` caches; there is no database here.
ENV SQLX_OFFLINE=true

COPY --from=planner ${EXECUTION_DIRECTORY}/recipe.json recipe.json
COPY --from=planner ${EXECUTION_DIRECTORY}/apps/server/recipe.json apps/server/recipe.json

# Cache mounts are scoped per architecture so that multi-platform builds sharing a single builder
# cannot overwrite each other's artifacts.
#
# The root recipe only lays out the tabula crates' skeletons (`--no-build`): the app's cook
# compiles them along with everything else it depends on. `-p` names the same package the build
# below names, so cook and build resolve the same feature set and nothing is compiled twice.
# No `--locked` on the cook: the skeletons carry masked versions of the tabula crates, which
# cargo writes into the lock file; external versions stay as locked. The build below is
# `--locked` against the real tree.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETARCH} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETARCH} \
    cargo chef cook --no-build --recipe-path recipe.json && \
    cd apps/server && \
    cargo chef cook --release --target "${BUILD_TARGET}" -p tabula-server-app --recipe-path recipe.json

COPY . .
WORKDIR ${EXECUTION_DIRECTORY}/apps/server

# Builds on the dependencies the cook step left in `target/`, so only the tabula crates compile
# here. `target/` must not be a cache mount: a mount hides what the cook layer put there.
#
# `target/` is removed in the same step, so this layer holds the binaries and nothing else.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETARCH} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETARCH} \
    cargo build --locked --release --target "${BUILD_TARGET}" -p tabula-server-app --bin tabula-server --bin tabula-admin && \
    mkdir -p /out && \
    cp "target/${BUILD_TARGET}/release/tabula-server" "target/${BUILD_TARGET}/release/tabula-admin" /out/ && \
    rm -rf target

RUN strip --strip-all /out/* && \
    if [ "${UPX_ENABLED}" = "1" ]; then \
      upx --best --lzma /out/* ; \
    else \
      echo "Skipping UPX compression for ${BUILD_TARGET}" ; \
    fi

# The configuration contract, and the labels that make it discoverable.
#
# `FROM chef` rather than `FROM builder`: the generator (`schema`) reads the same source tree with
# the same toolchain, but nothing it emits depends on the release binaries having linked, so it
# need not queue behind the release build. Both files come out of one stage, from one source
# tree, in one build: CI checks the `LABEL` block in `runtime` against `contract.labels` after
# the image exists, and a document generated at some other time could disagree with it.
FROM chef AS contract-builder

ARG EXECUTION_DIRECTORY
ARG TARGETARCH
ARG VERSION

ENV SQLX_OFFLINE=true
# A debug build whose only output is two text files: debug info would be dead weight.
ENV CARGO_PROFILE_DEV_DEBUG=0

COPY --from=planner ${EXECUTION_DIRECTORY}/recipe.json recipe.json
COPY --from=planner ${EXECUTION_DIRECTORY}/apps/server/recipe.json apps/server/recipe.json

# The generator's dependencies from the same recipes as `builder`'s, cached as a layer that
# changes only with the manifests and lock files. Caches of its own: this stage runs concurrently
# with `builder`, and two cargo processes sharing one `$CARGO_HOME/git` lock each other out.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-contract-${TARGETARCH} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-contract-${TARGETARCH} \
    cargo chef cook --no-build --recipe-path recipe.json && \
    cd apps/server && \
    cargo chef cook -p tabula-server-app --recipe-path recipe.json

COPY . .
WORKDIR ${EXECUTION_DIRECTORY}/apps/server

# `--version` only when the build was told a release. Absent, the document omits the field, which
# keeps it identical to the committed `docs/config.contract.json`.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-contract-${TARGETARCH} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-contract-${TARGETARCH} \
    sh -eu -c '\
      mkdir -p /out ; \
      if [ -n "${VERSION:-}" ] ; then set -- --version "${VERSION}" ; else set -- ; fi ; \
      cargo run --locked --quiet -p tabula-server-app --bin schema -- --format contract "$@" > /out/contract.json ; \
      cargo run --locked --quiet -p tabula-server-app --bin schema -- --format labels "$@" > /out/contract.labels ; \
      rm -rf target \
    '

# The two generated files and nothing else:
#
#   docker buildx build -f apps/server/Dockerfile --target contract-export \
#     --output type=local,dest=./contract-out .
FROM scratch AS contract-export
COPY --from=contract-builder /out/ /

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc AS env
ARG USER_ID

RUN apk add --no-cache ca-certificates && \
    update-ca-certificates && \
    adduser \
        --disabled-password \
        --gecos "" \
        --home "/nonexistent" \
        --shell "/sbin/nologin" \
        --no-create-home \
        --uid "${USER_ID}" \
        "appuser"

FROM scratch AS runtime

ARG USER_ID
ARG GROUP_ID
ARG EXECUTION_DIRECTORY

ARG version=unknown
ARG release=unreleased

LABEL version=${version} \
      release=${release}

# Emitted verbatim by `cargo run --bin schema -- --format dockerfile` (in apps/server), never
# hand-edited: a `LABEL` key cannot be interpolated, so CI compares this region with the
# generator (`Config Contract`) and the built image's labels with `contract.labels` from the same
# build. The markers are what that check cuts on.
# terrace-config:labels:begin
LABEL dev.terrace.config.contract.version="1" \
      dev.terrace.config.contract.path="/config/contract.json" \
      dev.terrace.config.prefix="TABULA_"
# terrace-config:labels:end

COPY --from=env /etc/passwd /etc/passwd
COPY --from=env /etc/group /etc/group
# Object stores, JWKS and Postgres over TLS verify against the system roots.
COPY --from=env /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# The offline copy of the contract, at the path `dev.terrace.config.contract.path` names, for
# anything holding the image without a registry. The release also attaches it to the pushed
# digest as an OCI referrer.
COPY --from=contract-builder /out/contract.json /config/contract.json

WORKDIR ${EXECUTION_DIRECTORY}
COPY --from=builder --chmod=555 /out/ ./

USER ${USER_ID}:${GROUP_ID}

# Documentation, not a rule: `tasks.listen` (gRPC task API), `requests.listen` (request API) and
# `metrics.listen` decide the real addresses and default to these ports.
EXPOSE 50051 8080 9090

# `tabula-admin` sits next to the server; on PATH so `kubectl exec <pod> -- tabula-admin ...` works.
ENV PATH=${EXECUTION_DIRECTORY}

ENTRYPOINT ["./tabula-server"]
