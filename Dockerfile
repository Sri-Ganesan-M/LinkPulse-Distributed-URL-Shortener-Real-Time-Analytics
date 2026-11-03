FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

WORKDIR /app

# Install uv
RUN pip install --no-cache-dir uv

# Copy dependency files
COPY pyproject.toml uv.lock README.md ./

# Copy application source before installing the project
COPY src/ ./src/

# Install dependencies and the application
RUN uv sync --frozen --no-dev

# Make source importable
ENV PYTHONPATH=/app/src

EXPOSE 8000

CMD ["uv", "run", "--no-sync", "uvicorn", "url_shorten_project.main:app", "--host", "0.0.0.0", "--port", "8000"]
