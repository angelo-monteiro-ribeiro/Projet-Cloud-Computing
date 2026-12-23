FROM python:3.11-slim

WORKDIR /app
COPY docker/ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingestion/ ./ingestion/

ENV PYTHONUNBUFFERED=1