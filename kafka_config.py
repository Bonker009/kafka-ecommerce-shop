BOOTSTRAP_SERVERS = ['localhost:9092']

TOPICS = {
    'orders': 'shop.orders',
    'payments': 'shop.payments',
    'inventory': 'shop.inventory',
    'notifications': 'shop.notifications',
}

CONSUMER_GROUPS = {
    'order_service': 'order-service',
    'payment_service': 'payment-service',
    'inventory_service': 'inventory-service',
    'notification_service': 'notification-service',
}
