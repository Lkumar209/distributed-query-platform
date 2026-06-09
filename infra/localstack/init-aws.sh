#!/bin/bash
set -e

echo "Initializing LocalStack AWS resources..."

aws --endpoint-url=http://localhost:4566 s3 mb s3://distributed-query-events --region us-east-1 || true
aws --endpoint-url=http://localhost:4566 s3api put-bucket-versioning \
    --bucket distributed-query-events \
    --versioning-configuration Status=Enabled || true

echo "S3 bucket created with versioning"

aws --endpoint-url=http://localhost:4566 dynamodb create-table \
    --table-name event-aggregates \
    --attribute-definitions \
        AttributeName=user_id,AttributeType=S \
        AttributeName=window_start,AttributeType=S \
    --key-schema \
        AttributeName=user_id,KeyType=HASH \
        AttributeName=window_start,KeyType=RANGE \
    --billing-mode PAY_PER_REQUEST \
    --region us-east-1 || true

echo "DynamoDB table created"

aws --endpoint-url=http://localhost:4566 kafka create-cluster \
    --cluster-name event-logs \
    --region us-east-1 2>/dev/null || true

# Kafka topic creation via kafka-topics if available
if command -v kafka-topics &>/dev/null; then
    kafka-topics --bootstrap-server localhost:9092 \
        --create --if-not-exists \
        --topic event-logs \
        --partitions 6 \
        --replication-factor 1 || true
fi

echo "LocalStack initialization complete"
