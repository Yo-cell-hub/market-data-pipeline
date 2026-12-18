# syntax=docker/dockerfile:1.7
# n8n 2.7.0 arm64 hardened base
FROM n8nio/n8n:2.7.0-arm64

USER root

# Patch OS packages and refresh trust store (handle varied base images)
RUN if command -v apk >/dev/null 2>&1; then \
      apk update && apk add --no-cache ca-certificates && update-ca-certificates && rm -rf /var/cache/apk/*; \
    elif command -v apt-get >/dev/null 2>&1; then \
      apt-get update && apt-get install -y --no-install-recommends ca-certificates && update-ca-certificates && rm -rf /var/lib/apt/lists/*; \
    else \
      echo "No package manager found; skipping CA bundle update"; \
    fi

# Note: LZ4 support is disabled here; z-score topic now uses gzip.

# Safer runtime defaults (no secrets in image)
ENV NODE_ENV=production \
    N8N_BLOCK_ENV_ACCESS_IN_NODE=true

# Drop privileges back to the default n8n user
USER node
