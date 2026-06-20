# 🛍️ Kafka E-Commerce Shop

> An interactive, event-driven e-commerce application built with **Apache Kafka**, **Streamlit**, and **Python** — designed to teach Kafka fundamentals through a real working shop.

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.x-black?logo=apachekafka)
![Streamlit](https://img.shields.io/badge/Streamlit-1.58-red?logo=streamlit)
![Docker](https://img.shields.io/badge/Docker-required-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

---

## ✨ What Is This?

This app lets you **shop, buy, and track orders** while watching **Apache Kafka** route every event through a chain of microservices in real time. It's both a functional e-commerce storefront and an interactive Kafka learning platform.

Every order you place flows through **4 Kafka topics** and **4 independent consumer services** — you can watch the full event chain unfold across the UI in near real time.

---

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                          Streamlit UI                            │
│  🛒 Shop │ 📦 Orders │ 💳 Payments │ 📊 Inventory │ 🔔 Notifs  │
└──────────────────────────────────────────────────────────────────┘
       │ KafkaProducer
       ▼
┌─────────────┐
│ shop.orders │ ──────────► Order Service  (group: order-service)
└─────────────┘                   │ produces
                                  ▼
                          ┌───────────────┐
                          │ shop.payments │ ──► Payment Service (payment-service)
                          └───────────────┘          │ fan-out
                                          ┌──────────┴──────────┐
                                          ▼                     ▼
                                 ┌────────────────┐  ┌──────────────────────┐
                                 │ shop.inventory │  │ shop.notifications   │
                                 └────────────────┘  └──────────────────────┘
                                          │                     │
                                          ▼                     ▼
                                 Inventory Service    Notification Service
                                 (inventory-service)  (notification-service)
```

### Kafka Concepts Demonstrated

| Concept | Where to See It |
|---|---|
| **Topics** | 4 topics: `shop.orders`, `shop.payments`, `shop.inventory`, `shop.notifications` |
| **Producers** | Shop UI publishes orders; Order/Payment services publish downstream events |
| **Consumers** | Each microservice is an independent Kafka consumer |
| **Consumer Groups** | 4 independent groups — each tracks its own offset |
| **Fan-out** | Payment Service produces to 2 topics simultaneously |
| **Event Chain / Saga** | Order → Payment → Inventory + Notification |
| **Offsets** | Every message tracked with partition + offset in Kafka Monitor |
| **At-least-once delivery** | Producer retries + idempotent `INSERT OR IGNORE` guard |

---

## 🗂️ Project Structure

```
ecommerce-shop/
├── app.py                      # Main dashboard (home page)
├── database.py                 # SQLite schema + seed data (12 products)
├── kafka_config.py             # Kafka bootstrap servers + topic/group names
├── start_services.py           # Launch all 4 services + Streamlit
├── docker-compose.yml          # Kafka broker (KRaft mode, no Zookeeper)
├── requirements.txt
│
├── pages/
│   ├── 1_Shop.py               # 🛒 Storefront — category filter, cart, checkout
│   ├── 2_Orders.py             # 📦 Order dashboard — filter, sort, CSV export
│   ├── 3_Payments.py           # 💳 Payments — revenue chart, fan-out demo
│   ├── 4_Inventory.py          # 📊 Inventory — stock levels, low-stock alerts
│   ├── 5_Notifications.py      # 🔔 Customer notifications from event pipeline
│   ├── 6_Kafka_Monitor.py      # 📡 Topics, offsets, consumer groups, event log
│   └── 7_Learn_Kafka.py        # 🎓 Interactive Kafka tutorial (9 modules + quizzes)
│
└── services/
    ├── order_service.py         # Consumer: shop.orders → publishes to shop.payments
    ├── payment_service.py       # Consumer+Producer: fan-out to inventory + notifications
    ├── inventory_service.py     # Consumer: shop.inventory → deducts stock
    └── notification_service.py  # Consumer: shop.notifications → stores alerts
```

---

## 🚀 Quick Start

### Prerequisites

- **Python 3.10+**
- **Docker Desktop** (for Kafka)

### 1. Clone the Repository

```bash
git clone https://github.com/Bonker009/kafka-ecommerce-shop.git
cd kafka-ecommerce-shop
```

### 2. Create & Activate Virtual Environment

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# macOS / Linux
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Kafka

```bash
docker-compose up -d
```

> Runs Kafka in **KRaft mode** (no Zookeeper) on `localhost:9092`. Topics are auto-created on first publish.

### 5. Launch Everything

```bash
python start_services.py
```

This starts all 4 consumer microservices and the Streamlit UI simultaneously.

Open **http://localhost:8501** in your browser.

---

## 🖥️ Pages Overview

| Page | Role | Kafka Concept |
|---|---|---|
| 🏠 **Dashboard** | Live metrics, revenue chart, order status | Overview |
| 🛒 **Shop** | Browse products, filter by category, checkout | **Producer** |
| 📦 **Orders** | Order lifecycle, Kafka event trail, CSV export | **Consumer** |
| 💳 **Payments** | Payment processing, revenue chart | **Consumer + Producer (fan-out)** |
| 📊 **Inventory** | Real-time stock, low-stock alerts | **Independent Consumer** |
| 🔔 **Notifications** | Customer alerts from payment events | **Fan-out Consumer** |
| 📡 **Kafka Monitor** | Raw topics, offsets, consumer groups, event log | **Observability** |
| 🎓 **Learn Kafka** | 9 interactive modules with live demos + quizzes | **Education** |

---

## 🛒 Product Catalog

12 products across 4 categories, each with ratings and badges (HOT / NEW / POPULAR / SALE):

| Category | Products |
|---|---|
| **Electronics** | Gaming Laptop Pro, Wireless Headphones, Mechanical Keyboard, Webcam 4K, Gaming Mouse, Monitor 27" 4K |
| **Accessories** | USB-C Hub 7-in-1, XL Mouse Pad, LED Desk Lamp, Laptop Stand |
| **Wearables** | Smart Watch |
| **Storage** | Portable SSD 2TB |

---

## 🎓 Interactive Kafka Learning

A complete self-paced Kafka course built into the app — 9 modules with live demos, interactive exercises, and quizzes:

| Module | Topic | Key Demo |
|---|---|---|
| 1 | What is a Message Broker? | Live event count, REST vs Kafka comparison |
| 2 | Topics & Partitions | Partition calculator (hash your own key) |
| 3 | Producers | **Send real JSON to any topic**, see partition + offset |
| 4 | Consumers & Offsets | **Replay messages from any offset** |
| 5 | Consumer Groups | Live group activity dashboard |
| 6 | Fan-out Pattern | Live fan-out counters + code walkthrough |
| 7 | Event Chain / Saga | **Order tracer**: follow one order through the full chain |
| 8 | Delivery Guarantees | ACK timeout simulator, idempotency demo |
| 9 | Kafka vs Queues | Scenario chooser: REST vs RabbitMQ vs Kafka |

Progress is tracked in the sidebar with a quiz score and completion checkmarks. Completing all 9 modules triggers `st.balloons()` 🎈.

---

## 🔄 Event Flow (Step by Step)

```
1. User places order in 🛒 Shop
      → KafkaProducer publishes order.placed to shop.orders

2. Order Service consumes shop.orders
      → Updates order status: pending → processing
      → Publishes payment.requested to shop.payments

3. Payment Service consumes shop.payments (90% success rate)
      → If SUCCESS: publishes to shop.inventory AND shop.notifications (fan-out)
      → If FAILED:  publishes failure notification to shop.notifications only

4. Inventory Service consumes shop.inventory
      → Deducts stock quantities in SQLite

5. Notification Service consumes shop.notifications
      → Stores customer alert (confirmed or payment_failed) in SQLite

All steps are logged to kafka_events table → visible in 📡 Kafka Monitor
```

---

## ⚙️ Configuration

**`kafka_config.py`**

```python
BOOTSTRAP_SERVERS = ['localhost:9092']

TOPICS = {
    'orders':        'shop.orders',
    'payments':      'shop.payments',
    'inventory':     'shop.inventory',
    'notifications': 'shop.notifications',
}

CONSUMER_GROUPS = {
    'order_service':        'order-service',
    'payment_service':      'payment-service',
    'inventory_service':    'inventory-service',
    'notification_service': 'notification-service',
}
```

**`docker-compose.yml`** — Single-node Kafka, KRaft mode (no Zookeeper), port `9092`.

---

## 📦 Dependencies

```
kafka-python>=2.0.3    # Kafka producer/consumer client
streamlit>=1.28.0      # Web UI framework
pandas>=2.0.0          # DataFrames and CSV export
```

```bash
pip install -r requirements.txt
```

---

## 🛠️ Reset the Database

To start fresh (clears all orders, payments, events, resets stock to 50):

```bash
# Stop services first, then:
rm ecommerce.db          # Windows: del ecommerce.db
python -c "from database import init_db; init_db()"
```

---

## 📄 License

MIT — free to use for learning, teaching, and demos.

---

## 🙏 Built With

- [Apache Kafka](https://kafka.apache.org/) — distributed event streaming platform
- [Confluent Platform](https://www.confluent.io/) — Docker image (`confluentinc/cp-kafka`)
- [Streamlit](https://streamlit.io/) — Python web UI framework
- [kafka-python](https://kafka-python.readthedocs.io/) — Python Kafka client
- [SQLite](https://www.sqlite.org/) — lightweight embedded database
