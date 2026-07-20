FROM python:3.11-slim

LABEL org.opencontainers.image.title="Analygen SmartCity API"
LABEL org.opencontainers.image.description="FastAPI serving analytics and ML inference"

WORKDIR /app

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl build-essential libpq-dev procps \
    && rm -rf /var/lib/apt/lists/*

# Python deps first (layer caching)
COPY api/requirements-api.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Application code
COPY api/       ./api/
COPY ml/        ./ml/
COPY genai/     ./genai/

# Non-root user
RUN useradd -m -u 1001 analygen && chown -R analygen:analygen /app
USER analygen

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", \
     "--workers", "2", "--log-level", "info"]
