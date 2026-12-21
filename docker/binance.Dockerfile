FROM python:3.13-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-binance.txt .
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements-binance.txt

FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY --from=build /wheels /wheels
COPY requirements-binance.txt .
RUN pip install --no-cache-dir --no-index --find-links=/wheels -r requirements-binance.txt \
    && rm -rf /wheels && useradd --create-home collector
COPY backend /app/backend
USER collector
CMD ["python", "-m", "backend.binance.main"]
