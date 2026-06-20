"""
NOTIFICATION SERVICE — Kafka Consumer
Listens on: shop.notifications

Kafka concept: Multiple consumer groups = same message, different processing.
Both the inventory service AND this notification service receive events
produced by the payment service — each gets an independent copy.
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


def send_notification(event, message):
    print(f"\n[NOTIFICATION SERVICE] Sending notification to: {event['customer_email']}")
    print(f"[NOTIFICATION SERVICE]   Message: {event['message']}")

    notif_type = 'success' if event.get('status') == 'confirmed' else 'error'

    conn = get_db()
    conn.execute(
        "INSERT INTO notifications (customer_email, message, type, created_at) VALUES (?,?,?,?)",
        (event['customer_email'], event['message'], notif_type, datetime.now().isoformat())
    )
    conn.commit()
    conn.close()

    log_kafka_event(
        topic=message.topic,
        event_type='notification.sent',
        payload=json.dumps(event),
        partition=message.partition,
        offset_num=message.offset,
        consumer_group=CONSUMER_GROUPS['notification_service']
    )


def run():
    init_db()
    print(f"[NOTIFICATION SERVICE] Starting... consuming from '{TOPICS['notifications']}'")

    while True:
        try:
            consumer = KafkaConsumer(
                TOPICS['notifications'],
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=CONSUMER_GROUPS['notification_service'],
                auto_offset_reset='earliest',
            )
            print("[NOTIFICATION SERVICE] Connected. Waiting for notifications...")
            for message in consumer:
                send_notification(message.value, message)
        except KafkaConnectionError:
            print("[NOTIFICATION SERVICE] Kafka not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[NOTIFICATION SERVICE] Error: {e}, retrying in 5s...")
            time.sleep(5)


if __name__ == '__main__':
    run()
