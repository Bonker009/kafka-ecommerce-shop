#!/usr/bin/env python3
"""
Simple Kafka Producer for Ecommerce Orders
Sends sample order events to the 'ecommerce-orders' topic
"""

from kafka import KafkaProducer
import json
import time
from datetime import datetime

# Initialize producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Sample orders
sample_orders = [
    {
        "orderId": "ORD-001",
        "customerId": "CUST-123",
        "email": "john@example.com",
        "amount": 99.99,
        "currency": "USD",
        "items": [
            {"productId": "PROD-001", "name": "Laptop", "quantity": 1, "price": 99.99}
        ],
        "status": "pending",
        "timestamp": datetime.now().isoformat()
    },
    {
        "orderId": "ORD-002",
        "customerId": "CUST-456",
        "email": "jane@example.com",
        "amount": 249.99,
        "currency": "USD",
        "items": [
            {"productId": "PROD-002", "name": "Wireless Mouse", "quantity": 2, "price": 24.99},
            {"productId": "PROD-003", "name": "USB-C Cable", "quantity": 5, "price": 50.00}
        ],
        "status": "confirmed",
        "timestamp": datetime.now().isoformat()
    },
    {
        "orderId": "ORD-003",
        "customerId": "CUST-789",
        "email": "bob@example.com",
        "amount": 1299.99,
        "currency": "USD",
        "items": [
            {"productId": "PROD-004", "name": "Monitor 4K", "quantity": 1, "price": 1299.99}
        ],
        "status": "shipped",
        "timestamp": datetime.now().isoformat()
    }
]

print("Kafka Producer - Ecommerce Orders")
print("=" * 50)

for order in sample_orders:
    try:
        # Send message to Kafka
        producer.send('ecommerce-orders', value=order)
        print(f"✓ Sent order: {order['orderId']} - {order['amount']} {order['currency']}")
        time.sleep(1)
    except Exception as e:
        print(f"✗ Error sending order {order['orderId']}: {e}")

# Flush any remaining messages
producer.flush()
producer.close()

print("=" * 50)
print("All orders sent successfully!")
