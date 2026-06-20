"""
INVENTORY SERVICE — Kafka Consumer
Listens on: shop.inventory

Kafka concept: Independent microservice — decoupled from payment logic.
Each consumer group maintains its own offset, so this service
processes every inventory event exactly once regardless of other services.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
import time
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import KafkaConnectionError
from database import get_db, init_db, log_kafka_event
from kafka_config import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS


def process_inventory(event, message):
    print(f"\n[INVENTORY SERVICE] Updating stock for order: {event['order_id']}")

    conn = get_db()
    for item in event.get('items', []):
        conn.execute(
            "UPDATE inventory SET stock = MAX(0, stock - ?) WHERE product_id=?",
            (item['quantity'], item['product_id'])
        )
        row = conn.execute("SELECT stock FROM inventory WHERE product_id=?", (item['product_id'],)).fetchone()
        print(f"[INVENTORY SERVICE]   {item['product_id']}: -{item['quantity']} units (remaining: {row['stock'] if row else '?'})")
    conn.commit()
    conn.close()

    log_kafka_event(
        topic=message.topic,
        event_type='inventory.updated',
        payload=json.dumps(event),
        partition=message.partition,
        offset_num=message.offset,
        consumer_group=CONSUMER_GROUPS['inventory_service']
    )


def run():
    init_db()
    print(f"[INVENTORY SERVICE] Starting... consuming from '{TOPICS['inventory']}'")

    while True:
        try:
            consumer = KafkaConsumer(
                TOPICS['inventory'],
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=CONSUMER_GROUPS['inventory_service'],
                auto_offset_reset='earliest',
            )
            print("[INVENTORY SERVICE] Connected. Waiting for inventory events...")
            for message in consumer:
                process_inventory(message.value, message)
        except KafkaConnectionError:
            print("[INVENTORY SERVICE] Kafka not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[INVENTORY SERVICE] Error: {e}, retrying in 5s...")
            time.sleep(5)


if __name__ == '__main__':
    run()
