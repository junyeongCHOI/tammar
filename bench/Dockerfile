FROM golang:1.25 AS golang
WORKDIR /app/sdk
COPY sdk/go.mod sdk/go.sum ./
RUN go mod download
COPY sdk/go go
COPY sdk/internal internal
COPY bench/go/main.go ../bench/go/main.go
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -o /go-client ../bench/go/main.go

FROM rust:1-bookworm AS rust
WORKDIR /app
COPY sdk/Cargo.toml sdk/
COPY sdk/rust sdk/rust
COPY sdk/internal sdk/internal
COPY bench/rust bench/rust
# Reuse dependency builds. Refresh local source timestamps even when switching
# to an older checkout so Cargo cannot reuse the previous SDK or client binary.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/app/bench/rust/target,sharing=locked \
    find sdk bench/rust/src -type f -exec touch {} + && \
    cargo build --release --manifest-path bench/rust/Cargo.toml && \
    cp /app/bench/rust/target/release/tammar-bench /rust-client

FROM public.ecr.aws/docker/library/node:22-bookworm AS js
WORKDIR /app
COPY package*.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY native native
RUN npm run build:native
COPY tsconfig.json .
COPY scripts scripts
COPY src src
RUN npm run build && npm prune --omit=dev --ignore-scripts --no-audit --no-fund

FROM node:22.23.2-bookworm-slim AS libraries
WORKDIR /app/bench
COPY bench/package*.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund

FROM oven/bun:1.4.5-slim AS bun
FROM node:22.23.2-bookworm-slim AS node
FROM python:3.12-slim AS common
WORKDIR /app
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=js /app/node_modules node_modules
COPY --from=js /app/dist dist
COPY package.json .

FROM common AS js-runner
COPY bench/*.py bench/*.mjs bench/

FROM js-runner AS compare
COPY --from=libraries /app/bench/node_modules bench/node_modules

FROM python:3.12-slim AS python-sdk
WORKDIR /app
COPY sdk/pyproject.toml sdk/LICENSE sdk/
COPY sdk/python/README.md sdk/python/
COPY sdk/python/tammar sdk/python/tammar
COPY sdk/internal sdk/internal
RUN pip install --no-cache-dir ./sdk

FROM js-runner AS sdk-runner
COPY --from=python-sdk /usr/local/lib/python3.12/site-packages/ /usr/local/lib/python3.12/site-packages/
COPY --from=golang /go-client /usr/local/bin/go-client
COPY --from=rust /rust-client /usr/local/bin/rust-client

FROM sdk-runner AS check
COPY sdk/python/tests sdk/python/tests
COPY test test

FROM check AS runner
COPY --from=libraries /app/bench/node_modules bench/node_modules
