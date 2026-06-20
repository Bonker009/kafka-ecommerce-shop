"""
ORDER SERVICE — Kafka Consumer + Producer
Listens on: shop.orders
Produces to: shop.payments

Kafka concept: A consumer group processes each message once.
This service receives order events and triggers payment processing.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
import time
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaConnectionError
from database import get_db, init_db, log_kafka_event
from kafka_config import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS


def process_order(order, producer, message):
    print(f"\n[ORDER SERVICE] Received: {order['order_id']} from topic={message.topic} partition={message.partition} offset={message.offset}")

    conn = get_db()
    conn.execute(
        "UPDATE orders SET status='processing', updated_at=? WHERE id=?",
        (datetime.now().isoformat(), order['order_id'])
    )
    conn.commit()
    conn.close()

    log_kafka_event(
        topic=message.topic,
        event_type='order.placed',
        payload=json.dumps(order),
        partition=message.partition,
        offset_num=message.offset,
        consumer_group=CONSUMER_GROUPS['order_service']
    )

    payment_event = {
        'payment_id': f"PAY-{order['order_id'][4:]}",
        'order_id': order['order_id'],
        'customer_email': order['customer_email'],
        'customer_name': order['customer_name'],
        'amount': order['total'],
        'method': 'credit_card',
        'timestamp': datetime.now().isoformat(),
    }

    conn = get_db()
    conn.execute(
        "INSERT OR IGNORE INTO payments (id, order_id, amount, status, method) VALUES (?,?,?,?,?)",
        (payment_event['payment_id'], order['order_id'], order['total'], 'pending', 'credit_card')
    )
    conn.commit()
    conn.close()

    producer.send(TOPICS['payments'], value=payment_event)
    producer.flush()
    print(f"[ORDER SERVICE] Sent payment request → {TOPICS['payments']}: {payment_event['payment_id']}")


def run():
    init_db()
    print(f"[ORDER SERVICE] Starting... consuming from '{TOPICS['orders']}'")
    print(f"[ORDER SERVICE] Consumer group: {CONSUMER_GROUPS['order_service']}")

    while True:
        try:
            consumer = KafkaConsumer(
                TOPICS['orders'],
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=CONSUMER_GROUPS['order_service'],
                auto_offset_reset='earliest',
            )
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            )
            print("[ORDER SERVICE] Connected to Kafka. Waiting for orders...")
            for message in consumer:
                process_order(message.value, producer, message)
        except KafkaConnectionError:
            print("[ORDER SERVICE] Kafka not available, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"[ORDER SERVICE] Error: {e}, retrying in 5s...")
            time.sleep(5)


if __name__ == '__main__':
    run()
