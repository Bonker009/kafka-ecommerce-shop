import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import pandas as pd
import io
from database import get_db, init_db

st.set_page_config(page_title="Orders", page_icon="📦", layout="wide")
init_db()

st.markdown("""
<style>
.badge {
    display: inline-block; padding: 3px 10px; border-radius: 20px;
    font-size: 11px; font-weight: 700; letter-spacing: 0.4px; white-space: nowrap;
}
.badge-pending       { background:#fef3c7; color:#92400e; }
.badge-processing    { background:#dbeafe; color:#1e40af; }
.badge-confirmed     { background:#dcfce7; color:#166534; }
.badge-payment_failed{ background:#fee2e2; color:#991b1b; }
.badge-shipped       { background:#ede9fe; color:#5b21b6; }
.badge-delivered     { background:#d1fae5; color:#065f46; }
.order-row {
    display: flex; align-items: center; justify-content: space-between;
    padding: 14px 16px; border: 1px solid #e2e8f0; border-radius: 10px;
    margin-bottom: 8px; background: #fff;
}
.event-pill {
    display: inline-flex; align-items: center; gap: 6px;
    background: #f8fafc; border: 1px solid #e2e8f0;
    border-radius: 6px; padding: 6px 10px; margin: 3px 0;
    font-size: 12px; color: #334155;
}
</style>
""", unsafe_allow_html=True)

BADGE_CLASS = {
    'pending': 'badge-pending', 'processing': 'badge-processing',
    'confirmed': 'badge-confirmed', 'payment_failed': 'badge-payment_failed',
    'shipped': 'badge-shipped', 'delivered': 'badge-delivered',
}
STATUS_ICON = {
    'pending':'🟡','processing':'🔵','confirmed':'🟢',
    'payment_failed':'🔴','shipped':'📦','delivered':'✅',
}
TOPIC_COLOR = {
    'shop.orders': '#3b82f6', 'shop.payments': '#8b5cf6',
    'shop.inventory': '#10b981', 'shop.notifications': '#f59e0b',
}

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### ⚙️ Filters & Actions")
    status_filter = st.multiselect(
        "Status",
        ['pending', 'processing', 'confirmed', 'payment_failed', 'shipped', 'delivered'],
        default=[],
        placeholder="All statuses"
    )
    sort_by = st.selectbox("Sort by", ["Newest first", "Oldest first", "Highest total", "Lowest total"])
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("### 🎓 Kafka Concept")
    st.markdown("""
**Order Service** consumes `shop.orders` (group: `order-service`) and:
1. Updates status → `processing`
2. Publishes to `shop.payments`

Each consumer group has its own **offset** — independent position in the topic log.
""")

# ── Load data ─────────────────────────────────────────────────────────────────
conn = get_db()
orders = conn.execute("""
    SELECT o.*, COUNT(oi.id) as item_count
    FROM orders o
    LEFT JOIN order_items oi ON o.id = oi.order_id
    GROUP BY o.id
    ORDER BY o.created_at DESC
""").fetchall()
conn.close()

orders = list(orders)

# Apply filters
if status_filter:
    orders = [o for o in orders if o['status'] in status_filter]

# Apply sort
if sort_by == "Oldest first":
    orders = sorted(orders, key=lambda o: o['created_at'])
elif sort_by == "Highest total":
    orders = sorted(orders, key=lambda o: o['total'], reverse=True)
elif sort_by == "Lowest total":
    orders = sorted(orders, key=lambda o: o['total'])

# ── Header ────────────────────────────────────────────────────────────────────
h1, h2 = st.columns([4, 1])
with h1:
    st.markdown(
        '<div style="font-size:26px;font-weight:800;color:#0f172a">📦 Orders</div>'
        '<div style="color:#64748b;font-size:13px">Kafka concept: Consumer — Order Service tracks every order\'s lifecycle</div>',
        unsafe_allow_html=True
    )
with h2:
    if orders:
        df_export = pd.DataFrame([{
            'Order ID': o['id'], 'Customer': o['customer_name'],
            'Email': o['customer_email'], 'Total': o['total'],
            'Status': o['status'], 'Items': o['item_count'],
            'Created': o['created_at'][:19].replace('T', ' '),
        } for o in orders])
        buf = io.BytesIO()
        df_export.to_csv(buf, index=False)
        st.download_button(
            "⬇️ Export CSV", buf.getvalue(), "orders.csv", "text/csv",
            use_container_width=True
        )

# ── Empty state ───────────────────────────────────────────────────────────────
conn = get_db()
all_orders_count = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
conn.close()

if all_orders_count == 0:
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<div style="text-align:center;padding:60px 20px;color:#64748b">'
        '<div style="font-size:48px">📭</div>'
        '<div style="font-size:18px;font-weight:600;margin:12px 0 6px">No orders yet</div>'
        '<div>Go to 🛒 Shop, add products to your cart, and place your first order.</div>'
        '</div>',
        unsafe_allow_html=True
    )
else:
    # ── Status metrics ────────────────────────────────────────────────────────
    conn = get_db()
    all_orders = conn.execute("SELECT status FROM orders").fetchall()
    conn.close()
    status_counts = {}
    for o in all_orders:
        status_counts[o['status']] = status_counts.get(o['status'], 0) + 1

    metric_cols = st.columns(min(len(status_counts), 6))
    for i, (status, count) in enumerate(status_counts.items()):
        bc = BADGE_CLASS.get(status, 'badge-pending')
        with metric_cols[i % 6]:
            st.markdown(
                f'<div style="text-align:center;padding:12px;border:1px solid #e2e8f0;border-radius:10px">'
                f'<div style="font-size:24px;font-weight:800;color:#0f172a">{count}</div>'
                f'<span class="badge {bc}">{status.replace("_"," ").upper()}</span>'
                f'</div>',
                unsafe_allow_html=True
            )

    st.markdown(f"<div style='color:#64748b;font-size:13px;margin:12px 0 4px'>"
                f"Showing <b>{len(orders)}</b> of <b>{all_orders_count}</b> orders</div>",
                unsafe_allow_html=True)

    if not orders:
        st.info("No orders match the selected filters.")
    else:
        # ── Order list ────────────────────────────────────────────────────────
        for order in orders:
            bc = BADGE_CLASS.get(order['status'], 'badge-pending')
            ts = order['created_at'][:16].replace('T', ' ')
            label = (
                f"{order['id']} — {order['customer_name']} — "
                f"${order['total']:.2f} — {order['item_count']} item(s) — {ts}"
            )

            with st.expander(label, expanded=False):
                info_col, meta_col = st.columns(2)
                with info_col:
                    st.markdown(f"""
<div style="font-size:13px;line-height:2">
<b>Customer:</b> {order['customer_name']}<br>
<b>Email:</b> {order['customer_email']}<br>
<b>Total:</b> <b style="color:#0f172a">${order['total']:.2f}</b><br>
<b>Items:</b> {order['item_count']}
</div>""", unsafe_allow_html=True)
                    if order['shipping_address']:
                        st.markdown(f"<b>Shipping:</b> {order['shipping_address']}", unsafe_allow_html=True)

                with meta_col:
                    pay_method = (order['payment_method'] or 'credit_card').replace('_', ' ').title()
                    updated_html = (
                        f'<b>Updated:</b> {order["updated_at"][:19].replace("T"," ")}<br>'
                        if order['updated_at'] else ''
                    )
                    st.markdown(
                        f'<div style="font-size:13px;line-height:2">'
                        f'<b>Status:</b> <span class="badge {bc}">{order["status"].replace("_"," ").upper()}</span><br>'
                        f'<b>Placed:</b> {order["created_at"][:19].replace("T"," ")}<br>'
                        + updated_html
                        + f'<b>Payment:</b> {pay_method}'
                        + '</div>',
                        unsafe_allow_html=True
                    )

                # Items table
                conn = get_db()
                items = conn.execute(
                    "SELECT product_name, quantity, unit_price FROM order_items WHERE order_id=?",
                    (order['id'],)
                ).fetchall()
                conn.close()

                if items:
                    df = pd.DataFrame([dict(i) for i in items])
                    df.columns = ['Product', 'Qty', 'Unit Price']
                    df['Subtotal'] = df.apply(lambda r: f"${r['Qty'] * r['Unit Price']:.2f}", axis=1)
                    df['Unit Price'] = df['Unit Price'].apply(lambda x: f"${x:.2f}")
                    st.dataframe(df, hide_index=True, use_container_width=True)

                # Kafka event trail
                conn = get_db()
                events = conn.execute(
                    "SELECT * FROM kafka_events WHERE payload LIKE ? ORDER BY received_at",
                    (f'%{order["id"]}%',)
                ).fetchall()
                conn.close()

                if events:
                    st.markdown("**📨 Kafka Event Trail:**")
                    for ev in events:
                        color = TOPIC_COLOR.get(ev['topic'], '#6b7280')
                        st.markdown(
                            f'<div class="event-pill">'
                            f'<span style="width:8px;height:8px;background:{color};border-radius:50%;display:inline-block"></span>'
                            f'<code>{ev["received_at"][:19].replace("T"," ")}</code>'
                            f'<b>{ev["event_type"]}</b> → '
                            f'<code>{ev["topic"]}</code>'
                            f'<span style="color:#94a3b8">p={ev["partition"]} off={ev["offset_num"]}'
                            f'{" · " + ev["consumer_group"] if ev["consumer_group"] else ""}</span>'
                            f'</div>',
                            unsafe_allow_html=True
                        )
