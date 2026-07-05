# uv-based build for the receiver service
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app

# Install dependencies first (cached layer) using only the lockfile/manifest
COPY pyproject.toml uv.lock* ./
RUN uv sync --no-install-project --no-dev

# Now copy the source and install the project itself
COPY . .
RUN uv sync --no-dev

CMD ["uv", "run", "receiver"]
