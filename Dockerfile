# Multi-stage Dockerfile for Gene Variant Identifier
FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim AS builder

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv

COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src

RUN uv sync --frozen --no-dev --no-editable

FROM python:3.14-slim-bookworm AS runtime

RUN useradd --create-home --shell /bin/bash gviuser
WORKDIR /data

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

USER gviuser
ENTRYPOINT ["gvi"]
CMD ["--help"]
