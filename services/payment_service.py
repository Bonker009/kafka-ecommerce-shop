"""
PAYMENT SERVICE — Kafka Consumer + Producer
Listens on: shop.payments
Produces to: shop.inventory, shop.notifications

Kafka concept: One consumer can produce to multiple topics (fan-out pattern).
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
import time
import random
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaConnectionError
from database import get_db, init_db, log_kafka_event
from kafka_config import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS


def process_payment(payment, producer, message):
    print(f"\n[PAYMENT SERVICE] Processing: {payment['payment_id']} amount=${payment['amount']}")

    time.sleep(1)  # Simulate payment gateway call
    success = random.random() > 0.1  # 90% success rate

    status = 'completed' if success else 'failed'
    now = datetime.now().isoformat()

    conn = get_db()
    conn.execute(
        "UPDATE payments SET status=?, processed_at=? WHERE id=?",
        (status, now, payment['payment_id'])
    )
    order_status = 'confirmed' if success else 'payment_failed'
    conn.execute(
        "UPDATE orders SET status=?, updated_at=? WHERE id=?",
        (order_status, now, payment['order_id'])
    )
    conn.commit()
    conn.close()

    log_kafka_event(
        topic=message.topic,
        event_type=f'payment.{status}',
        payload=json.dumps(payment),
        partition=message.partition,
        offset_num=message.offset,
        consumer_group=CONSUMER_GROUPS['payment_service']
    )

    if success:
        conn = get_db()
        items = conn.execute(
            "SELECT product_id, quantity FROM order_items WHERE order_id=?",
            (payment['order_id'],)
        ).fetchall()
        conn.close()

        inventory_event = {
            'order_id': payment['order_id'],
            'items': [{'product_id': r['product_id'], 'quantity': r['quantity']} for r in items],
            'timestamp': now,
        }
        producer.send(TOPICS['inventory'], value=inventory_event)

        notification_event = {
            'customer_email': payment['customer_email'],
            'customer_name': payment['customer_name'],
            'order_id': payment['order_id'],
            'amount': payment['amount'],
            'status': 'confirmed',
            'message': f"Your order {payment['order_id']} is confirmed! Payment of ${payment['amount']:.2f} received.",
            'timestamp': now,
        }
        producer.send(TOPICS['notifications'], value=notification_event)
        producer.flush()
        print(f"[PAYMENT SERVICE] Payment {status} → sent inventory + notification events")
    else:
        notification_event = {
            'customer_email': payment['customer_email'],
            'customer_name': payment['customer_name'],
            'order_id': payment['order_id'],
            'amount': payment['amount'],
            'status': 'failed',
            'message': f"Payment for order {payment['order_id']} failed. Please try again.",
            'timestamp': now,
        }
        producer.send(TOPICS['notifications'], value=notification_event)
        producer.flush()
        print(f"[PAYMENT SERVICE] Payment {status} → sent failure notification")


def run():
    init_db()
    print(f"[PAYMENT SERVICE] Starting... consuming from '{TOPICS['payments']}'")

    while True:
        try:
            consumer = KafkaConsumer(
                TOPICS['payments'],
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=CONSUMER_GROUPS['payment_service'],
                auto_offset_reset='earliest',
            )
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            )
            print("[PAYMENT SERVICE] Connected. Waiting for payments...")
            for message in consumer:
                process_payment(message.value, producer, message)
        except KafkaConnectionError:
            print("[PAYMENT SERVICE] Kafka not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[PAYMENT SERVICE] Error: {e}, retrying in 5s...")
            time.sleep(5)


if __name__ == '__main__':
    run()
