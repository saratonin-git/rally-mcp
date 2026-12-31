FROM python:3.15-slim AS builder

WORKDIR /build
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never

RUN pip install uv==0.14.0

COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src

# Install exactly the locked dependency versions.
RUN uv sync --frozen --no-dev --no-editable --no-cache

FROM python:3.15-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH"

RUN groupadd -g 10001 app && useradd -u 10001 -g 10001 -r -s /sbin/nologin app

COPY --from=builder /opt/venv /opt/venv

WORKDIR /app
USER 10001:10001

EXPOSE 8799

HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=6 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8799/health', timeout=4)"]

CMD ["rally-mcp", "serve", "--host", "0.0.0.0", "--port", "8799"]
