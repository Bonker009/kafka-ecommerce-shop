#!/usr/bin/env python3
"""
Simple Kafka Consumer for Ecommerce Orders
Consumes order events from the 'ecommerce-orders' topic
"""

from kafka import KafkaConsumer
import json
import sys

# Initialize consumer
consumer = KafkaConsumer(
    'ecommerce-orders',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='ecommerce-consumer-group',
    auto_offset_reset='earliest'
)

print("Kafka Consumer - Ecommerce Orders")
print("=" * 70)
print("Waiting for messages... (Press Ctrl+C to exit)")
print("=" * 70)

try:
    for message in consumer:
        order = message.value
        print(f"\nOrder ID: {order.get('orderId')}")
        print(f"Customer: {order.get('customerId')} ({order.get('email')})")
        print(f"Amount: {order.get('amount')} {order.get('currency')}")
        print(f"Items: {len(order.get('items', []))} item(s)")
        print(f"Status: {order.get('status')}")
        print(f"Timestamp: {order.get('timestamp')}")
        print("-" * 70)
except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    consumer.close()
