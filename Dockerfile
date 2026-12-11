# GSB thin-volume migration platform — stdlib-only Python service image.
# One image is reused by all six Compose roles; each service overrides the
# command and environment (mq / olddb / newdb / gw1 / gw2 / client).
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Only the runtime packages are copied; there are no third-party dependencies.
COPY common ./common
COPY services ./services

RUN mkdir -p /data/mq /data/db /data/client

EXPOSE 8080 8101 8102 8200 9000

# Default command starts the gateway; docker-compose.yml overrides per role.
CMD ["python", "-m", "services.gateway.server"]
