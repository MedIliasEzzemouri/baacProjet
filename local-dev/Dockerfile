FROM ghcr.io/astral-sh/uv:0.9.9@sha256:f6e3549ed287fee0ddde2460a2a74a2d74366f84b04aaa34c1f19fec40da8652 AS uv
FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless ca-certificates \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java-home \
    && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    JAVA_HOME=/opt/java-home \
    SPARK_LOCAL_IP=127.0.0.1 \
    TZ=UTC
COPY pyproject.toml uv.lock /opt/local-dev/
RUN uv sync --frozen --no-dev --no-install-project --project /opt/local-dev \
    && useradd --create-home --uid 1000 app
ENV PATH="/opt/venv/bin:$PATH"
WORKDIR /workspace
USER app
CMD ["python", "local-dev/src/check_environment.py"]
