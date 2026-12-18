#!/bin/zsh

# ==============================================================================
# Docker Boot Wrapper for macOS Launchd
# Ensures Docker Desktop is fully ready before starting services.
# ==============================================================================

PROJECT_DIR="${PROJECT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
DOCKER_BIN="/usr/local/bin/docker"
MAX_RETRIES=30
RETRY_INTERVAL=5

echo "[$(date)] Starting Docker boot sequence..."

# 1. Wait for the Docker socket to appear
# For Docker Desktop on Mac, this is usually user-specific
DOCKER_SOCKET="${DOCKER_SOCKET:-$HOME/.docker/run/docker.sock}"

echo "[$(date)] Waiting for Docker socket: $DOCKER_SOCKET"
for ((i=1; i<=MAX_RETRIES; i++)); do
    if [ -S "$DOCKER_SOCKET" ]; then
        echo "[$(date)] Docker socket found."
        break
    fi
    if [ $i -eq $MAX_RETRIES ]; then
        echo "[$(date)] Error: Docker socket not found after $MAX_RETRIES attempts. Exiting." >&2
        exit 1
    fi
    sleep $RETRY_INTERVAL
done

# 2. Verify Docker daemon is actually responsive
echo "[$(date)] Verifying Docker daemon responsiveness..."
for ((i=1; i<=MAX_RETRIES; i++)); do
    if $DOCKER_BIN system info >/dev/null 2>&1; then
        echo "[$(date)] Docker daemon is ready."
        break
    fi
    if [ $i -eq $MAX_RETRIES ]; then
        echo "[$(date)] Error: Docker daemon not responsive after $MAX_RETRIES attempts. Exiting." >&2
        exit 1
    fi
    sleep $RETRY_INTERVAL
done

# 3. Start Docker Compose
echo "[$(date)] Navigating to $PROJECT_DIR"
cd "$PROJECT_DIR" || { echo "Error: Could not enter $PROJECT_DIR"; exit 1; }

echo "[$(date)] Running: docker compose up -d"
$DOCKER_BIN compose up -d

EXIT_CODE=$?
if [ $EXIT_CODE -eq 0 ]; then
    echo "[$(date)] Docker Compose started successfully."
else
    echo "[$(date)] Error: Docker Compose failed with exit code $EXIT_CODE" >&2
fi

exit $EXIT_CODE
