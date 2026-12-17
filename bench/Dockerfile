FROM golang:1.25 AS golang
WORKDIR /app/sdk
COPY sdk/go.mod sdk/go.sum ./
RUN go mod download
COPY sdk/go go
COPY sdk/internal internal
COPY bench/go/main.go ../bench/go/main.go
RUN CGO_ENABLED=0 go build -o /go-client ../bench/go/main.go

FROM rust:1-bookworm AS rust
WORKDIR /app
COPY sdk/Cargo.toml sdk/
COPY sdk/rust sdk/rust
COPY sdk/internal sdk/internal
COPY bench/rust bench/rust
RUN cargo build --release --manifest-path bench/rust/Cargo.toml

FROM public.ecr.aws/docker/library/node:22-bookworm AS js
WORKDIR /app
COPY package*.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY tsconfig.json .
COPY src src
COPY native native
RUN npm run build && npm run build:native && npm prune --omit=dev --ignore-scripts --no-audit --no-fund

FROM node:22.23.2-bookworm-slim AS libraries
WORKDIR /app/bench
COPY bench/package*.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund

FROM oven/bun:1.4.5-slim AS bun
FROM node:22.23.2-bookworm-slim AS node
FROM python:3.12-slim AS runner
WORKDIR /app
COPY sdk/pyproject.toml sdk/
COPY sdk/python sdk/python
COPY sdk/internal sdk/internal
RUN pip install --no-cache-dir ./sdk
COPY --from=golang /go-client /usr/local/bin/go-client
COPY --from=rust /app/bench/rust/target/release/tammar-bench /usr/local/bin/rust-client
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=js /app/node_modules node_modules
COPY --from=js /app/dist dist
COPY package.json .
COPY --from=libraries /app/bench/node_modules bench/node_modules
COPY bench/*.py bench/*.mjs bench/
COPY test test
