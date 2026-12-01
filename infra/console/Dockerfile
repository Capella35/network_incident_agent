# Console image (milestone 4, step 6): the Streamlit incident console (src/console/app.py).
#
# Python 3.11 and the runtime dependencies plus the `console` group exactly as uv.lock pins them
# (no Spark, no Java), and this repo's packages. Guardrail S5: base images by exact tag.
#
#   make console          # builds this image and starts the console (Compose profile `console`)

FROM ghcr.io/astral-sh/uv:0.13.8 AS uv

FROM python:3.11.17-slim-bookworm

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1
ENV PATH=/opt/venv/bin:$PATH

COPY --from=uv /uv /usr/local/bin/uv

WORKDIR /app
# Dependencies first (cached until uv.lock changes), then the project itself, not editable.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-default-groups --group console --no-install-project
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-default-groups --group console --no-editable

RUN useradd --uid 1000 --create-home app
USER app
WORKDIR /home/app
EXPOSE 8501
# 0.0.0.0 inside the container only; Compose publishes the port on 127.0.0.1 (S1). No file
# watcher (nothing is edited in the image) and no usage statistics (local only, Rule 2). A
# manually set browser address: without it a headless Streamlit looks up the machine's public
# IP from an outside service at start (seen 2026-12-01), for a banner URL.
ENTRYPOINT ["streamlit", "run", "/opt/venv/lib/python3.11/site-packages/console/app.py", \
    "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", \
    "--server.fileWatcherType=none", "--browser.gatherUsageStats=false", \
    "--browser.serverAddress=127.0.0.1"]
