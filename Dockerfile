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
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb ./cmd/lunadb && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/lunadb-api ./cmd/api

# ==============================================================================
# Stage 2: Standalone HTTP/2 Edge API Gateway Target (--target api)
# ==============================================================================
FROM alpine:3.21 AS api

LABEL org.opencontainers.image.title="lunadb-api" \
      org.opencontainers.image.version="3.0.0" \
      org.opencontainers.image.licenses="LicenseRef-BSL-1.1"

RUN apk add --no-cache ca-certificates openssl su-exec && \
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
    'CERT_DIR="$(dirname "${CERT_FILE}")"' \
    'if [ "$(id -u)" = "0" ]; then' \
    '  [ -w /app ] && chown 1000:1000 /app 2>/dev/null || true' \
    '  for d in /app/logs "${CERT_DIR}"; do' \
    '    if [ -e "$d" ] && [ -w "$d" ]; then' \
    '      chown -R 1000:1000 "$d" 2>/dev/null || true' \
    '    fi' \
    '  done' \
    '  exec su-exec lunadb:lunadb "$0" "$@"' \
    'fi' \
    'if [ "${LUNADB_API_TLS_DISABLED:-false}" != "true" ] && { [ ! -f "${CERT_FILE}" ] || [ ! -f "${KEY_FILE}" ]; }; then' \
    '  [ -d "${CERT_DIR}" ] || mkdir -p "${CERT_DIR}"' \
    '  echo "[api-entrypoint] Generating instant ECDSA P-256 self-signed TLS keypair for lunadb-api..."' \
    '  TMP_KEY="$(mktemp "${CERT_DIR}/.api.key.XXXXXX")"' \
    '  TMP_CRT="$(mktemp "${CERT_DIR}/.api.crt.XXXXXX")"' \
    '  trap '\''rm -f "${TMP_KEY}" "${TMP_CRT}"'\'' EXIT INT TERM' \
    '  OLD_UMASK="$(umask)"' \
    '  umask 077' \
    '  if ! OPENSSL_ERR="$(openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \' \
    '    -keyout "${TMP_KEY}" -out "${TMP_CRT}" \' \
    '    -days 365 -subj "/CN=lunadb-api" \' \
    '    -addext "subjectAltName = DNS:localhost,DNS:lunadb-api,IP:127.0.0.1,IP:::1" 2>&1)"; then' \
    '    umask "${OLD_UMASK}"' \
    '    echo "[api-entrypoint] ERROR: openssl failed to generate TLS certificates:" >&2' \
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
    > /usr/local/bin/docker-api-entrypoint.sh && \
    chmod 0755 /usr/local/bin/docker-api-entrypoint.sh

WORKDIR /app

COPY --from=builder /out/lunadb-api /usr/local/bin/lunadb-api

USER lunadb:lunadb

EXPOSE 8443

HEALTHCHECK --interval=5s --timeout=2s --start-period=1s --retries=5 \
    CMD ["lunadb-api", "healthcheck"]

ENTRYPOINT ["docker-api-entrypoint.sh"]
CMD ["lunadb-api"]

# ==============================================================================
# Stage 3: Default Hardened Database Server Target (--target server)
# ==============================================================================
FROM alpine:3.21 AS server

LABEL org.opencontainers.image.title="lunadb-server" \
      org.opencontainers.image.version="3.0.0" \
      org.opencontainers.image.licenses="LicenseRef-BSL-1.1"

RUN apk add --no-cache ca-certificates openssl su-exec && \
    addgroup -g 1000 lunadb && \
    adduser -D -u 1000 -G lunadb -h /data -s /sbin/nologin lunadb && \
    mkdir -p /data/certificates /data/data /data/backups /data/wal_archive /data/logs /data/json /run/lunadb && \
    chown -R lunadb:lunadb /data /run/lunadb && \
    chmod 0750 /data /data/certificates /data/data /data/backups /data/wal_archive /data/logs /data/json /run/lunadb

# Entrypoint script:
# 1. If started as root (e.g., to fix ownership of host bind-mounts or volumes), adjusts
#    ownership of /data and /run/lunadb to 1000:1000 and immediately drops privileges
#    via `exec su-exec lunadb:lunadb` so PID 1 stays non-root and receives SIGTERM cleanly.
# 2. Generates instance-unique ECDSA P-256 TLS certs atomically (<15ms) ONLY when no certs are mounted.
RUN printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    'CERT_DIR="/data/certificates"' \
    'CERT_FILE="${CERT_DIR}/server.crt"' \
    'KEY_FILE="${CERT_DIR}/server.key"' \
    'for d in "${CERT_DIR}" /data/data /data/backups /data/wal_archive /data/logs /data/json /run/lunadb; do' \
    '  [ -d "$d" ] || mkdir -p "$d" 2>/dev/null || true' \
    'done' \
    'if [ "$(id -u)" = "0" ]; then' \
    '  [ -w /data ] && chown 1000:1000 /data 2>/dev/null || true' \
    '  for d in "${CERT_DIR}" /data/data /data/backups /data/wal_archive /data/logs /data/json /run/lunadb; do' \
    '    if [ -e "$d" ] && [ -w "$d" ]; then' \
    '      chown -R 1000:1000 "$d" 2>/dev/null || true' \
    '    fi' \
    '  done' \
    '  [ -w /run/lunadb ] && chmod 0750 /run/lunadb || true' \
    '  exec su-exec lunadb:lunadb "$0" "$@"' \
    'fi' \
    'if [ ! -f "${CERT_FILE}" ] || [ ! -f "${KEY_FILE}" ]; then' \
    '  echo "[entrypoint] No TLS certificate pair mounted; generating instant ECDSA P-256 self-signed TLS keypair..."' \
    '  TMP_KEY="$(mktemp "${CERT_DIR}/.server.key.XXXXXX")"' \
    '  TMP_CRT="$(mktemp "${CERT_DIR}/.server.crt.XXXXXX")"' \
    '  trap '\''rm -f "${TMP_KEY}" "${TMP_CRT}"'\'' EXIT INT TERM' \
    '  OLD_UMASK="$(umask)"' \
    '  umask 077' \
    '  if ! OPENSSL_ERR="$(openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \' \
    '    -keyout "${TMP_KEY}" -out "${TMP_CRT}" \' \
    '    -days 365 -subj "/CN=lunadb" \' \
    '    -addext "subjectAltName = DNS:localhost,DNS:lunadb,DNS:lunadb-replica,DNS:lunadb-api,IP:127.0.0.1,IP:::1" 2>&1)"; then' \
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
COPY --from=builder /out/lunadb /usr/local/bin/lunadb

USER lunadb:lunadb

EXPOSE 5876 9100

HEALTHCHECK --interval=5s --timeout=2s --start-period=1s --retries=5 \
    CMD ["lunadb-server", "healthcheck"]

ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["lunadb-server"]
