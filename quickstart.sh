#!/bin/bash

# Quick Start Script for Ecommerce Kafka Setup
# This script automates the setup process

echo ""
echo "====================================="
echo "Ecommerce Shop - Kafka Setup"
echo "====================================="
echo ""

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "✗ Docker is not installed"
    echo "Please install Docker first"
    exit 1
fi

echo "✓ Docker found"

# Check if Docker Compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "✗ Docker Compose is not available"
    echo "Please install Docker Compose"
    exit 1
fi

echo "✓ Docker Compose found"

echo ""
echo "Starting Kafka stack..."
docker-compose up -d

echo ""
echo "Waiting for Kafka to be ready..."
sleep 5

echo ""
echo "Creating 'ecommerce-orders' topic..."
docker-compose exec -T kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists 2>/dev/null

echo ""
echo "====================================="
echo "Setup Complete!"
echo "====================================="
echo ""
echo "Next steps:"
echo ""
echo "1. Open a terminal and start the producer:"
echo "   python3 producer.py"
echo ""
echo "2. Open another terminal and start the consumer:"
echo "   python3 consumer.py"
echo ""
echo "3. Or use Docker commands:"
echo ""
echo "   Producer:"
echo "   docker-compose exec kafka kafka-console-producer \\"
echo "     --broker-list localhost:9092 \\"
echo "     --topic ecommerce-orders"
echo ""
echo "   Consumer:"
echo "   docker-compose exec kafka kafka-console-consumer \\"
echo "     --bootstrap-server localhost:9092 \\"
echo "     --topic ecommerce-orders \\"
echo "     --from-beginning"
echo ""
echo "For more info, see README.md"
echo ""
