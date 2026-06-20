import sqlite3
import os
from datetime import datetime

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ecommerce.db')


def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS products (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            description TEXT,
            price REAL NOT NULL,
            emoji TEXT DEFAULT '📦',
            category TEXT,
            rating REAL DEFAULT 4.5,
            badge TEXT
        );

        CREATE TABLE IF NOT EXISTS inventory (
            product_id TEXT PRIMARY KEY,
            stock INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS orders (
            id TEXT PRIMARY KEY,
            customer_name TEXT NOT NULL,
            customer_email TEXT NOT NULL,
            total REAL NOT NULL,
            status TEXT DEFAULT 'pending',
            created_at TEXT NOT NULL,
            updated_at TEXT,
            shipping_address TEXT,
            payment_method TEXT DEFAULT 'credit_card'
        );

        CREATE TABLE IF NOT EXISTS order_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id TEXT NOT NULL,
            product_id TEXT NOT NULL,
            product_name TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            unit_price REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS payments (
            id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL UNIQUE,
            amount REAL NOT NULL,
            status TEXT DEFAULT 'pending',
            method TEXT DEFAULT 'credit_card',
            processed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_email TEXT NOT NULL,
            message TEXT NOT NULL,
            type TEXT DEFAULT 'info',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS kafka_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT NOT NULL,
            event_type TEXT,
            partition INTEGER DEFAULT 0,
            offset_num INTEGER DEFAULT 0,
            payload TEXT,
            consumer_group TEXT,
            received_at TEXT NOT NULL
        );
    """)

    # Safe schema migrations for existing databases
    for sql in [
        "ALTER TABLE products ADD COLUMN rating REAL DEFAULT 4.5",
        "ALTER TABLE products ADD COLUMN badge TEXT",
        "ALTER TABLE orders ADD COLUMN shipping_address TEXT",
        "ALTER TABLE orders ADD COLUMN payment_method TEXT DEFAULT 'credit_card'",
    ]:
        try:
            conn.execute(sql)
        except Exception:
            pass  # column already exists

    count = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
    if count == 0:
        products = [
            ('PROD-001', 'Gaming Laptop Pro', 'RTX 4080, 32GB RAM, 1TB NVMe SSD, 16" QHD 240Hz', 1299.99, '💻', 'Electronics', 4.8, 'HOT'),
            ('PROD-002', 'Wireless Headphones', 'ANC noise-cancelling, 40hr battery, Hi-Res Audio', 249.99, '🎧', 'Electronics', 4.7, 'POPULAR'),
            ('PROD-003', 'Mechanical Keyboard', 'TKL RGB, Cherry MX Blue, aluminium frame', 129.99, '⌨️', 'Electronics', 4.6, None),
            ('PROD-004', 'USB-C Hub 7-in-1', 'HDMI 4K, 3x USB 3.0, SD/microSD, PD 100W', 49.99, '🔌', 'Accessories', 4.5, 'SALE'),
            ('PROD-005', 'Webcam 4K', '4K 30fps, auto-focus, HDR, built-in stereo mic', 89.99, '📷', 'Electronics', 4.4, None),
            ('PROD-006', 'XL Mouse Pad', '900x400mm, stitched edges, water-resistant', 29.99, '🖱️', 'Accessories', 4.8, 'POPULAR'),
            ('PROD-007', 'Gaming Mouse', '25600 DPI, 7 programmable buttons, 80hr battery', 79.99, '🖱️', 'Electronics', 4.7, 'NEW'),
            ('PROD-008', 'Smart Watch', 'AMOLED, GPS, heart rate, SpO2, 7-day battery', 299.99, '⌚', 'Wearables', 4.5, 'NEW'),
            ('PROD-009', 'Portable SSD 2TB', 'USB 3.2 Gen2, 1050 MB/s read, drop-proof', 149.99, '💾', 'Storage', 4.9, 'POPULAR'),
            ('PROD-010', 'Monitor 27" 4K', 'IPS, 144Hz, 1ms GtG, HDR400, USB-C 65W', 399.99, '🖥️', 'Electronics', 4.6, None),
            ('PROD-011', 'LED Desk Lamp', 'USB-C charging, adjustable CCT & brightness, wireless charging base', 59.99, '💡', 'Accessories', 4.3, 'SALE'),
            ('PROD-012', 'Laptop Stand', 'Aluminium, 6 height levels, foldable, cable management', 39.99, '📐', 'Accessories', 4.7, 'NEW'),
        ]
        conn.executemany(
            "INSERT INTO products (id, name, description, price, emoji, category, rating, badge) VALUES (?,?,?,?,?,?,?,?)",
            products
        )
        conn.executemany(
            "INSERT OR IGNORE INTO inventory VALUES (?,?)",
            [(p[0], 50) for p in products]
        )
    else:
        # Backfill rating/badge for existing products that were seeded without those columns
        backfill = [
            ('PROD-001', 4.8, 'HOT'),
            ('PROD-002', 4.7, 'POPULAR'),
            ('PROD-003', 4.6, None),
            ('PROD-004', 4.5, 'SALE'),
            ('PROD-005', 4.4, None),
            ('PROD-006', 4.8, 'POPULAR'),
        ]
        for pid, rating, badge in backfill:
            conn.execute(
                "UPDATE products SET rating=?, badge=? WHERE id=? AND rating IS NULL",
                (rating, badge, pid)
            )

    conn.commit()
    conn.close()


def log_kafka_event(topic, event_type, payload, partition=0, offset_num=0, consumer_group=None):
    conn = get_db()
    conn.execute(
        """INSERT INTO kafka_events
           (topic, event_type, partition, offset_num, payload, consumer_group, received_at)
           VALUES (?,?,?,?,?,?,?)""",
        (topic, event_type, partition, offset_num, payload, consumer_group, datetime.now().isoformat())
    )
    conn.commit()
    conn.close()
