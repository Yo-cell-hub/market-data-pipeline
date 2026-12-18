# syntax=docker/dockerfile:1.7
# =========================================================
# market-data-pipeline — Lean Docker Image (Python 3.13)
# =========================================================
ARG PIP_PIN=25.3
ARG SETUPTOOLS_PIN=75.0.0
ARG WHEEL_PIN=0.44.0
ARG STRIP_PIP=0

# -----------------------
# Base
# -----------------------
FROM ubuntu:24.04 AS base
SHELL ["/bin/bash", "-euo", "pipefail", "-c"]

ARG PIP_PIN
ARG SETUPTOOLS_PIN
ARG WHEEL_PIN

ENV TZ=UTC \
    DEBIAN_FRONTEND=noninteractive \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_NO_COMPILE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    apt-get update \
 && apt-get install -y --no-install-recommends software-properties-common gpg-agent \
 && add-apt-repository -y ppa:deadsnakes/ppa \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
      python3.13 python3.13-venv python3.13-dev \
      tini ca-certificates tzdata curl procps netcat-openbsd bash coreutils \
 && rm -rf /var/lib/apt/lists/*

RUN ln -snf "/usr/share/zoneinfo/${TZ}" /etc/localtime \
 && echo "${TZ}" > /etc/timezone

ENV VIRTUAL_ENV=/opt/venv
RUN python3.13 -m venv "${VIRTUAL_ENV}"
ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"

RUN --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --no-cache-dir --no-compile -U \
      "pip==${PIP_PIN}" \
      "setuptools==${SETUPTOOLS_PIN}" \
      "wheel==${WHEEL_PIN}"

# -----------------------
# Builder
# -----------------------
FROM base AS builder
WORKDIR /build
COPY --link pyproject.toml ./
COPY --link src ./src

RUN --mount=type=cache,target=/root/.cache/pip <<EOF
set -eu
python -m pip install --no-compile .
EOF

# -----------------------
# Runtime
# -----------------------
FROM base AS runtime
WORKDIR /workspace
ARG STRIP_PIP

USER root
RUN userdel -r ubuntu 2>/dev/null || true \
 && addgroup --gid 1000 appuser \
 && adduser  --uid 1000 --gid 1000 --disabled-password --gecos "" appuser \
 && mkdir -p /tmp /workspace \
 && chown -R appuser:appuser /workspace \
 && chmod 1777 /tmp

COPY --link --from=builder --chown=1000:1000 ${VIRTUAL_ENV} ${VIRTUAL_ENV}
COPY --link --chown=1000:1000 scripts /workspace/scripts
COPY --link --chown=1000:1000 src /workspace/src

RUN if [ "${STRIP_PIP:-1}" = "1" ]; then \
        python -m pip uninstall -y pip >/dev/null 2>&1 || true; \
        rm -f "${VIRTUAL_ENV}/bin/pip"* || true; \
    fi; \
    chown -R appuser:appuser "${VIRTUAL_ENV}"

USER appuser

ENTRYPOINT ["tini","--"]
CMD ["sleep", "infinity"]
