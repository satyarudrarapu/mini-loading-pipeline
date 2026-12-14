# Dockerfile — ECS Fargate ingest and sort worker
# Python 3.14 matches the local development environment (requirements.txt)

FROM python:3.14-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir \
    boto3==1.44.23 \
    requests==2.34.2 \
    pydantic==2.14.4

# Copy the entire pipeline package into the container.
COPY pipeline/ ./pipeline/

# Set Python path so from pipeline import settings works correctly.
ENV PYTHONPATH=/app

# Do not buffer stdout/stderr — logs appear in CloudWatch immediately.
ENV PYTHONUNBUFFERED=1

# ECS task definition overrides this command for the sort worker.
CMD ["python", "-m", "pipeline.ingest.worker"]
