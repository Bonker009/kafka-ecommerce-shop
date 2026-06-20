"""
Start all Kafka consumer services + Streamlit UI.
Run: python start_services.py
"""

import subprocess
import sys
import os
import time
import signal

BASE = os.path.dirname(os.path.abspath(__file__))
PYTHON = sys.executable

services = [
    ('Order Service',        os.path.join(BASE, 'services', 'order_service.py')),
    ('Payment Service',      os.path.join(BASE, 'services', 'payment_service.py')),
    ('Inventory Service',    os.path.join(BASE, 'services', 'inventory_service.py')),
    ('Notification Service', os.path.join(BASE, 'services', 'notification_service.py')),
]

processes = []


def shutdown(sig=None, frame=None):
    print("\nShutting down all services...")
    for name, p in processes:
        p.terminate()
        print(f"  Stopped {name}")
    sys.exit(0)


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

print("=" * 60)
print("  Kafka E-Commerce Shop — Starting Services")
print("=" * 60)

for name, path in services:
    p = subprocess.Popen([PYTHON, path])
    processes.append((name, p))
    print(f"  Started {name} (PID {p.pid})")
    time.sleep(0.5)

print()
print("  Starting Streamlit UI...")
print("  Open http://localhost:8501 in your browser")
print("=" * 60)

try:
    streamlit = subprocess.run(
        [PYTHON, '-m', 'streamlit', 'run', os.path.join(BASE, 'app.py'), '--server.port', '8501'],
    )
except KeyboardInterrupt:
    pass
finally:
    shutdown()
