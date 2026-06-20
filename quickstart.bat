@echo off
REM Quick Start Script for Ecommerce Kafka Setup
REM This script automates the setup process

echo.
echo =====================================
echo Ecommerce Shop - Kafka Setup
echo =====================================
echo.

REM Check if Docker is installed
docker --version >nul 2>&1
if errorlevel 1 (
    echo ✗ Docker is not installed or not in PATH
    echo Please install Docker Desktop first
    pause
    exit /b 1
)

echo ✓ Docker found

REM Check if Docker Compose is available
docker-compose --version >nul 2>&1
if errorlevel 1 (
    echo ✗ Docker Compose is not available
    echo Please install Docker Desktop with Compose
    pause
    exit /b 1
)

echo ✓ Docker Compose found

echo.
echo Starting Kafka stack...
docker-compose up -d

echo.
echo Waiting for Kafka to be ready...
timeout /t 5 /nobreak

echo.
echo Creating 'ecommerce-orders' topic...
docker-compose exec -T kafka kafka-topics --create ^
  --bootstrap-server localhost:9092 ^
  --topic ecommerce-orders ^
  --partitions 1 ^
  --replication-factor 1 ^
  --if-not-exists 2>nul

echo.
echo =====================================
echo Setup Complete!
echo =====================================
echo.
echo Next steps:
echo.
echo 1. Open a terminal and start the producer:
echo    python producer.py
echo.
echo 2. Open another terminal and start the consumer:
echo    python consumer.py
echo.
echo 3. Or use Docker commands:
echo.
echo    Producer:
echo    docker-compose exec kafka kafka-console-producer ^
echo      --broker-list localhost:9092 ^
echo      --topic ecommerce-orders
echo.
echo    Consumer:
echo    docker-compose exec kafka kafka-console-consumer ^
echo      --bootstrap-server localhost:9092 ^
echo      --topic ecommerce-orders ^
echo      --from-beginning
echo.
echo For more info, see README.md
echo.
pause
