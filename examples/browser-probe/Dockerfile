# Build from the repository root:
#   docker build -f examples/browser-probe/Dockerfile .
#
# Dependencies live in a root-owned venv at /opt/venv, readable by any uid:
# Daimyo runs agent containers as uid 65534 with a read-only root
# filesystem, so a per-user (`pip --user`) install would be invisible.
FROM docker.io/library/python:3.12-slim

COPY sdk/python/daimyo-agent-sdk /sdk/python/daimyo-agent-sdk
COPY examples/browser-probe /app
WORKDIR /app

RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir /sdk/python/daimyo-agent-sdk \
    && /opt/venv/bin/pip install --no-cache-dir --no-deps . \
    && /opt/venv/bin/python -c "import daimyo_agent_sdk" \
    && chmod -R a+rX /opt/venv /app

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
USER 65534:65534
EXPOSE 8080
CMD ["python", "agent.py"]
