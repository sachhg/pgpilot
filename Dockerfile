# Build stage. cgo is required: pg_query compiles the real PostgreSQL parser from
# C, so the build needs a C toolchain. No --platform pinning: the image is built
# natively on each architecture (cross-compiling cgo is not worth the pain).
# Bookworm matches the glibc in the distroless runtime below.
ARG GO_VERSION=1.27
FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags "-s -w -X main.version=${VERSION} -X main.commit=${COMMIT}" \
    -o /pgpilot ./cmd/pgpilot

# Runtime stage. Distroless still carries glibc, which the cgo-linked binary
# needs; nonroot runs as an unprivileged user (uid 65532).
FROM gcr.io/distroless/base-debian12:nonroot
ARG VERSION=dev
ARG COMMIT=unknown
LABEL org.opencontainers.image.title="pgpilot" \
      org.opencontainers.image.description="A transparent PostgreSQL router with read-your-writes LSN fencing" \
      org.opencontainers.image.source="https://github.com/sachhg/pgpilot" \
      org.opencontainers.image.url="https://github.com/sachhg/pgpilot" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}"
COPY --from=build /pgpilot /usr/local/bin/pgpilot

# 6432: client listener (convention). 9090: metrics, when enabled.
EXPOSE 6432 9090
ENTRYPOINT ["pgpilot"]
CMD ["-config", "/etc/pgpilot/pgpilot.json"]
