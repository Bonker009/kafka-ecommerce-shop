# Kafka Quickstart Guide for Ecommerce Shop

Based on [Apache Kafka Quickstart](https://kafka.apache.org/quickstart/)

## Prerequisites

- Docker Desktop (includes Docker and Docker Compose)
- Python 3.7+ (for Python producer/consumer examples)
- Basic terminal/command line knowledge

## Architecture: KRaft Mode 🚀

This setup uses **Kafka KRaft mode** (introduced in Kafka 3.3) instead of the legacy Zookeeper:

- ✅ **No Zookeeper required** - Kafka manages itself using Raft consensus
- ✅ **Simpler** - Single container instead of two
- ✅ **Better Performance** - Lower latency, reduced complexity
- ✅ **Modern Standard** - Recommended for all new deployments
- ℹ️ **Note**: Zookeeper is officially deprecated and will be removed in future Kafka versions

## Project Structure

```
ecommerce-shop/
├── docker-compose.yml       # Main Kafka + Zookeeper setup
├── producer.py              # Python producer example
├── consumer.py              # Python consumer example
├── quickstart.sh            # Quick setup script (Linux/macOS)
├── quickstart.bat           # Quick setup script (Windows)
├── requirements.txt         # Python dependencies
├── .env                     # Configuration file
└── README.md                # Full documentation
```

## Quick Start (3 Steps)

### Step 1: Start Kafka Stack

```bash
docker-compose up -d
```

Verify services are running:
```bash
docker-compose ps
```

Output should show:
```
NAME          STATUS
zookeeper     Up
kafka         Up
```

### Step 2: Create Topic (One Time)

```bash
docker-compose exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders \
  --partitions 1 \
  --replication-factor 1
```

### Step 3: Start Producer and Consumer

**Terminal 1 - Producer:**
```bash
docker-compose exec kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic ecommerce-orders
```

**Terminal 2 - Consumer:**
```bash
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders \
  --from-beginning
```

Type messages in Terminal 1, they appear in Terminal 2!

## Python Examples

### Setup Python Environment

```bash
# Install dependencies
pip install -r requirements.txt
```

### Run Producer

```bash
python producer.py
```

Sends sample orders to Kafka:
- ORD-001: Laptop order ($99.99)
- ORD-002: Accessories order ($249.99)
- ORD-003: Monitor order ($1299.99)

### Run Consumer

```bash
python consumer.py
```

Displays all incoming orders with details:
```
Order ID: ORD-001
Customer: CUST-123 (john@example.com)
Amount: 99.99 USD
Items: 1 item(s)
Status: pending
Timestamp: 2024-XX-XXTXX:XX:XX.XXXXXX
```

## Useful Commands

### Topic Management

```bash
# List topics
docker-compose exec kafka kafka-topics --list \
  --bootstrap-server localhost:9092

# Describe topic
docker-compose exec kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders

# Delete topic
docker-compose exec kafka kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders
```

### Consumer Groups

```bash
# List consumer groups
docker-compose exec kafka kafka-consumer-groups --list \
  --bootstrap-server localhost:9092

# Describe consumer group
docker-compose exec kafka kafka-consumer-groups --describe \
  --bootstrap-server localhost:9092 \
  --group ecommerce-consumer-group
```

### Monitoring

```bash
# View Kafka logs
docker-compose logs -f kafka

# View Zookeeper logs
docker-compose logs -f zookeeper
```

## Scaling and Configuration

### Add More Partitions

```bash
docker-compose exec kafka kafka-topics --alter \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders \
  --partitions 3
```

### View Configuration

```bash
docker-compose exec kafka kafka-broker-api-versions \
  --bootstrap-server localhost:9092
```

## Troubleshooting

### Kafka Won't Start

```bash
# Check logs
docker-compose logs kafka

# Restart services
docker-compose restart kafka
```

### Connection Refused

- Ensure Docker is running
- Wait 10 seconds after `docker-compose up`
- Check firewall settings

### Topic Already Exists

```bash
# Delete and recreate
docker-compose exec kafka kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic ecommerce-orders

# Then create again
```

### Reset Everything

```bash
# Stop services
docker-compose down

# Remove volumes
docker-compose down -v

# Start fresh
docker-compose up -d
```

## Performance Considerations

- **Partitions**: Increase for parallel processing
- **Replication Factor**: Increase for reliability
- **Batch Size**: Tune in producer for throughput vs latency
- **Consumer Lag**: Monitor to detect slow consumers

## Next Steps

1. **Integrate with Your App**: Connect producers/consumers to your service
2. **Add Schema Registry**: For structured message validation
3. **Setup Monitoring**: Add Kafka UI or Confluent Control Center
4. **Implement Retries**: Add error handling in producer/consumer
5. **Multi-Broker Setup**: Scale to production with multiple Kafka brokers

## Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Docker Images](https://hub.docker.com/r/confluentinc/cp-kafka)
- [Kafka Python Client](https://kafka-python.readthedocs.io/)
- [Kafka Best Practices](https://kafka.apache.org/documentation/#bestpractices)

## Cleanup

To stop and remove containers:

```bash
docker-compose down
```

To also remove volumes (WARNING: deletes data):

```bash
docker-compose down -v
```
