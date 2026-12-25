FROM python:3.14-slim
COPY --from=ghcr.io/astral-sh/uv:0.9.0 /uv /uvx /bin/
WORKDIR /app
COPY --from=kit /pyproject.toml /aiip-kit/
COPY --from=kit /aiip_kit /aiip-kit/aiip_kit
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --no-editable
COPY src ./src
COPY alembic ./alembic
COPY alembic.ini ./alembic.ini
USER 1000:1000
EXPOSE 8007
CMD ["/app/.venv/bin/python", "-m", "src"]
