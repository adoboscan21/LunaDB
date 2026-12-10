# ==============================================================================
# Stage 1: Builder
# ==============================================================================
FROM golang:1.24.4-alpine3.21 AS builder

WORKDIR /app

# Copy module manifests first to maximize Docker layer cache hits (P2-17).
COPY go.mod go.sum ./
RUN go mod download && go mod verify

# Copy source code (filtered by .dockerignore).
COPY . .

# Compile static server and CLI binaries without symbols/debug paths.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-server . && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-client ./cmd/client

# ==============================================================================
# Stage 2: Minimal Hardened Runtime (Non-Root, su-exec & Atomic TLS Provisioning)
# ==============================================================================
FROM alpine:3.21

RUN apk add --no-cache ca-certificates openssl su-exec && \
    addgroup -g 1000 lunadb && \
    adduser -D -u 1000 -G lunadb -h /data -s /sbin/nologin lunadb && \
    mkdir -p /data/certificates /data/data /data/backups /data/logs /data/json && \
    chown -R lunadb:lunadb /data && \
    chmod 0750 /data /data/certificates /data/data /data/backups /data/logs /data/json

# Entrypoint script:
# 1. If started as root (e.g., to fix ownership of Linux host bind-mounts), adjusts
#    ownership of /data subdirectories to 1000:1000 and immediately drops privileges
#    via `exec su-exec lunadb:lunadb` so PID 1 stays non-root and receives SIGTERM cleanly.
# 2. If already running as non-root (1000:1000), proceeds directly to TLS check and `exec "$@"`.
# 3. Generates instance-unique TLS certs atomically via temp files + chmod 0600 + mv without hiding openssl errors.
RUN printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    'CERT_DIR="/data/certificates"' \
    'CERT_FILE="${CERT_DIR}/server.crt"' \
    'KEY_FILE="${CERT_DIR}/server.key"' \
    'mkdir -p "${CERT_DIR}" /data/data /data/backups /data/logs /data/json' \
    'if [ "$(id -u)" = "0" ]; then' \
    '  chown -R 1000:1000 /data "${CERT_DIR}" /data/data /data/backups /data/logs /data/json' \
    '  exec su-exec lunadb:lunadb "$0" "$@"' \
    'fi' \
    'if [ ! -f "${CERT_FILE}" ] || [ ! -f "${KEY_FILE}" ]; then' \
    '  echo "[entrypoint] No TLS certificate pair mounted; generating instance-unique self-signed TLS keypair..."' \
    '  TMP_KEY="$(mktemp "${CERT_DIR}/.server.key.XXXXXX")"' \
    '  TMP_CRT="$(mktemp "${CERT_DIR}/.server.crt.XXXXXX")"' \
    '  trap '\''rm -f "${TMP_KEY}" "${TMP_CRT}"'\'' EXIT INT TERM' \
    '  OLD_UMASK="$(umask)"' \
    '  umask 077' \
    '  if ! OPENSSL_ERR="$(openssl req -x509 -newkey rsa:4096 -nodes \' \
    '    -keyout "${TMP_KEY}" -out "${TMP_CRT}" \' \
    '    -days 365 -subj "/CN=localhost" \' \
    '    -addext "subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1" 2>&1)"; then' \
    '    umask "${OLD_UMASK}"' \
    '    echo "[entrypoint] ERROR: openssl failed to generate TLS certificates:" >&2' \
    '    printf "%s\n" "${OPENSSL_ERR}" >&2' \
    '    exit 1' \
    '  fi' \
    '  umask "${OLD_UMASK}"' \
    '  chmod 0600 "${TMP_KEY}"' \
    '  chmod 0644 "${TMP_CRT}"' \
    '  mv -f "${TMP_KEY}" "${KEY_FILE}"' \
    '  mv -f "${TMP_CRT}" "${CERT_FILE}"' \
    '  trap - EXIT INT TERM' \
    'fi' \
    'exec "$@"' \
    > /usr/local/bin/docker-entrypoint.sh && \
    chmod 0755 /usr/local/bin/docker-entrypoint.sh

WORKDIR /data

COPY --from=builder /out/lunadb-server /usr/local/bin/lunadb-server
COPY --from=builder /out/lunadb-client /usr/local/bin/lunadb-client

USER lunadb:lunadb

EXPOSE 5876

# Exec-form ENTRYPOINT + CMD ensures lunadb-server runs as PID 1 and receives SIGTERM cleanly (P2-17).
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["lunadb-server"]
