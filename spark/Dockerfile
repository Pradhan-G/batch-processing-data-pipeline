# ===========================================================
# Spark Batch Processing - Dockerfile
# ===========================================================
# Extends bitnami/spark with additional Python dependencies
# for data processing, transformation, and aggregation.
# ===========================================================
FROM bitnamilegacy/spark:3.5.0

LABEL maintainer="Student69775"
LABEL description="Spark batch processing microservice for data pipeline"

USER root

# Install additional Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy processing scripts
COPY batch_processor.py /opt/bitnami/spark/jobs/
COPY aggregator.py /opt/bitnami/spark/jobs/

USER 1001
