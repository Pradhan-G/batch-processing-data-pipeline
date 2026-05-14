# ===========================================================
# Kafka Producer/Consumer - Dockerfile
# ===========================================================
# Custom Python image for data ingestion microservice.
# Handles reading CSV data and publishing to Kafka topics,
# as well as consuming messages and writing to HDFS.
# ===========================================================
FROM python:3.11-slim

LABEL maintainer="Student69775"
LABEL description="Kafka ingestion microservice for batch processing pipeline"

WORKDIR /app

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY producer.py .
COPY consumer.py .

# Default command (overridden in docker-compose)
CMD ["python", "producer.py"]
