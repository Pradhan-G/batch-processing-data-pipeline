# ===========================================================
# Data Delivery Service - Dockerfile
# ===========================================================
# Exports ML-ready aggregated data from HDFS to local output
# directory in multiple formats (Parquet, CSV).
# ===========================================================
FROM python:3.11-slim

LABEL maintainer="Student69775"
LABEL description="Data delivery microservice for ML-ready output"

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY deliver.py .

CMD ["python", "deliver.py"]
