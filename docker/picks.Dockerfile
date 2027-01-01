FROM python:3.12-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-picks.txt .
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements-picks.txt

FROM python:3.12-slim
ARG GIT_COMMIT=""
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    OPENBLAS_NUM_THREADS=1 \
    OMP_NUM_THREADS=1 \
    MKL_NUM_THREADS=1 \
    NUMBA_CACHE_DIR=/app/cache/numba \
    GIT_COMMIT=${GIT_COMMIT}
WORKDIR /app
COPY --from=build /wheels /wheels
COPY requirements-picks.txt .
RUN pip install --no-cache-dir --no-index --find-links=/wheels -r requirements-picks.txt \
    && rm -rf /wheels \
    && useradd --create-home picks \
    && install -d -m 0755 -o picks -g picks /app/cache /app/cache/numba
COPY backend /app/backend
USER picks
HEALTHCHECK --interval=60s --timeout=5s --start-period=480s --retries=3 \
    CMD ["python", "-m", "backend.library_match.main", "--check-health"]
CMD ["nice", "-n", "10", "python", "-m", "backend.library_match.main"]
