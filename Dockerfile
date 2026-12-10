# ==============================================================================
# Stage 1: Static Builder (0 CGO — builds lunadb-server, lunadb-client, lunadb-api)
# ==============================================================================
FROM golang:1.24.4-alpine3.21 AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-server . && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-client ./cmd/client && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-api ./cmd/api

# ==============================================================================
# Stage 2: Standalone HTTP/2 Edge API Gateway Target (--target api)
# ==============================================================================
FROM alpine:3.21 AS api

RUN apk add --no-cache ca-certificates curl openssl su-exec && \
    addgroup -g 1000 lunadb && \
    adduser -D -u 1000 -G lunadb -h /app -s /sbin/nologin lunadb && \
    mkdir -p /app/certificates /app/logs && \
    chown -R lunadb:lunadb /app && \
    chmod 0750 /app /app/certificates /app/logs

RUN printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    'CERT_FILE="${LUNADB_API_TLS_CERT:-/app/certificates/server.crt}"' \
    'KEY_FILE="${LUNADB_API_TLS_KEY:-/app/certificates/server.key}"' \
    'if [ "$(id -u)" = "0" ]; then' \
    '  chown -R 1000:1000 /app /app/logs' \
    '  exec su-exec lunadb:lunadb "$0" "$@"' \
    'fi' \
    'if [ "${LUNADB_API_TLS_DISABLED:-false}" != "true" ] && { [ ! -f "${CERT_FILE}" ] || [ ! -f "${KEY_FILE}" ]; }; then' \
    '  CERT_DIR="$(dirname "${CERT_FILE}")"' \
    '  mkdir -p "${CERT_DIR}"' \
    '  echo "[api-entrypoint] Generating self-signed TLS keypair for lunadb-api..."' \
    '  TMP_KEY="$(mktemp "${CERT_DIR}/.api.key.XXXXXX")"' \
    '  TMP_CRT="$(mktemp "${CERT_DIR}/.api.crt.XXXXXX")"' \
    '  trap '\''rm -f "${TMP_KEY}" "${TMP_CRT}"'\'' EXIT INT TERM' \
    '  OLD_UMASK="$(umask)"' \
    '  umask 077' \
    '  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \' \
    '    -keyout "${TMP_KEY}" -out "${TMP_CRT}" \' \
    '    -days 365 -subj "/CN=lunadb-api" \' \
    '    -addext "subjectAltName = DNS:localhost,DNS:lunadb-api,IP:127.0.0.1,IP:::1" 2>/dev/null' \
    '  umask "${OLD_UMASK}"' \
    '  chmod 0600 "${TMP_KEY}"' \
    '  chmod 0644 "${TMP_CRT}"' \
    '  mv -f "${TMP_KEY}" "${KEY_FILE}"' \
    '  mv -f "${TMP_CRT}" "${CERT_FILE}"' \
    '  trap - EXIT INT TERM' \
    'fi' \
    'exec "$@"' \
    > /usr/local/bin/docker-api-entrypoint.sh && \
    chmod 0755 /usr/local/bin/docker-api-entrypoint.sh

WORKDIR /app

COPY --from=builder /out/lunadb-api /usr/local/bin/lunadb-api

USER lunadb:lunadb

EXPOSE 8443

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -fsSk https://127.0.0.1:8443/v1/health >/dev/null || exit 1

ENTRYPOINT ["docker-api-entrypoint.sh"]
CMD ["lunadb-api"]

# ==============================================================================
# Stage 3: Default Hardened Database Server Target (--target server)
# ==============================================================================
FROM alpine:3.21 AS server

RUN apk add --no-cache ca-certificates openssl su-exec && \
    addgroup -g 1000 lunadb && \
    adduser -D -u 1000 -G lunadb -h /data -s /sbin/nologin lunadb && \
    mkdir -p /data/certificates /data/data /data/backups /data/wal_archive /data/logs /data/json && \
    chown -R lunadb:lunadb /data && \
    chmod 0750 /data /data/certificates /data/data /data/backups /data/wal_archive /data/logs /data/json

# Entrypoint script:
# 1. If started as root (e.g., to fix ownership of Linux host bind-mounts), adjusts
#    ownership of /data subdirectories to 1000:1000 and immediately drops privileges
#    via `exec su-exec lunadb:lunadb` so PID 1 stays non-root and receives SIGTERM cleanly.
# 2. If already running as non-root (1000:1000), proceeds directly to TLS check and `exec "$@"`.
# 3. Generates instance-unique TLS certs atomically with Docker service SANs (localhost, lunadb, lunadb-api).
RUN printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    'CERT_DIR="/data/certificates"' \
    'CERT_FILE="${CERT_DIR}/server.crt"' \
    'KEY_FILE="${CERT_DIR}/server.key"' \
    'mkdir -p "${CERT_DIR}" /data/data /data/backups /data/wal_archive /data/logs /data/json' \
    'if [ "$(id -u)" = "0" ]; then' \
    '  chown -R 1000:1000 /data "${CERT_DIR}" /data/data /data/backups /data/wal_archive /data/logs /data/json' \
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
    '    -days 365 -subj "/CN=lunadb" \' \
    '    -addext "subjectAltName = DNS:localhost,DNS:lunadb,DNS:lunadb-api,IP:127.0.0.1,IP:::1" 2>&1)"; then' \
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

EXPOSE 5876 9100

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD nc -z 127.0.0.1 5876 || exit 1

ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["lunadb-server"]
