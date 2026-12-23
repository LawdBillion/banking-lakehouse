FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 DATA_DIR=/data

# Set --build-arg WITH_SPARK=true to add a JRE + PySpark (needed only for `lakehouse run --engine spark`)
ARG WITH_SPARK=false

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install . \
 && if [ "$WITH_SPARK" = "true" ]; then \
      apt-get update && apt-get install -y --no-install-recommends default-jre-headless \
      && rm -rf /var/lib/apt/lists/* && pip install ".[spark]"; \
    fi

# run as an unprivileged user; /data holds the lake, state and (local) source systems
RUN useradd --create-home --uid 10001 app && mkdir -p /data && chown app:app /data
USER app
VOLUME /data
EXPOSE 8000 8001

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3).status == 200 else 1)"

# default: the provisioning API (override the command for the pipeline / source API, see docker-compose.yml)
CMD ["lakehouse", "serve", "--host", "0.0.0.0", "--port", "8000"]
