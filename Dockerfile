FROM ghcr.io/astral-sh/uv:0.12.11 AS uv
FROM python:3.12-slim-bookworm AS runtime
COPY --from=uv /uv /uvx /bin/
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH" PORT=8501
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev --extra azure
COPY dbt ./dbt
COPY docs/discovery ./docs/discovery
COPY .streamlit ./.streamlit
COPY app.py parks.yml ./
COPY deploy ./deploy
RUN mkdir -p /data /app/.dagster
EXPOSE 8501 8502
HEALTHCHECK --interval=30s --timeout=5s --start-period=300s --retries=3 \
  CMD python -c "import urllib.request,os; dash=os.getenv('RQ_DASHBOARD_ENABLED','true').lower() not in ('0','false','no'); url=('http://127.0.0.1:'+os.getenv('PORT','8501')+'/_stcore/health') if dash else ('http://127.0.0.1:'+os.getenv('RQ_API_PORT','8502')+'/health'); urllib.request.urlopen(url,timeout=4)"
CMD ["python", "-m", "ridequeues.service"]

# Optional Spark image for the lakehouse commands; the normal dashboard has no Java
# dependency. By default it fetches and verifies Delta's jars and prints the Java and
# PySpark versions; it touches no dataset. Never built here (Docker is not installed).
FROM runtime AS spark
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /opt/java-home
RUN uv sync --frozen --no-dev --extra spark
ENV JAVA_HOME=/opt/java-home
CMD ["ridequeues", "lakehouse", "setup"]

FROM runtime AS app
