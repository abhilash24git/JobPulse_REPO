FROM python:3.12-slim

WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:0.5 /uv /usr/local/bin/uv

COPY pyproject.toml README.md ./
COPY producers ./producers
RUN uv pip install --system --no-cache .

ENV PYTHONUNBUFFERED=1
ENTRYPOINT []
CMD ["jobpulse-produce", "--sink", "kafka", "--once"]
