import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import pandas as pd
import json
from database import get_db, init_db

st.set_page_config(page_title="Inventory", page_icon="📊", layout="wide")
init_db()

st.markdown("""
<style>
.stock-bar-wrap { background: #f1f5f9; border-radius: 6px; height: 10px; margin: 6px 0; overflow: hidden; }
.stock-bar { height: 10px; border-radius: 6px; transition: width 0.3s; }
.badge {
    display: inline-block; padding: 2px 8px; border-radius: 20px;
    font-size: 10px; font-weight: 700; letter-spacing: 0.4px;
}
.badge-ok       { background:#dcfce7; color:#166534; }
.badge-low      { background:#fef3c7; color:#92400e; }
.badge-critical { background:#fee2e2; color:#991b1b; }
.badge-out      { background:#f1f5f9; color:#64748b; }
.event-row {
    display: flex; align-items: flex-start; gap: 12px;
    padding: 10px 0; border-bottom: 1px solid #f1f5f9;
    font-size: 13px;
}
</style>
""", unsafe_allow_html=True)

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### ⚙️ View Options")
    cat_filter = st.selectbox("Category", ["All", "Electronics", "Accessories", "Wearables", "Storage"])
    show_low_only = st.checkbox("Show low stock only (< 15 units)")
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("### 🎓 Kafka Concept")
    st.markdown("""
**Inventory Service** consumes `shop.inventory` (group: `inventory-service`).

**Key concept: Independent consumer groups**

Even though Payment Service and Inventory Service both run as Kafka consumers, they are in *different* groups:
- Each group tracks its own offset independently
- Restarting Inventory Service resumes from *its own* last position
- Payment Service progress is unaffected
""")

# ── Data ──────────────────────────────────────────────────────────────────────
conn = get_db()
inventory = conn.execute("""
    SELECT p.*, i.stock
    FROM products p JOIN inventory i ON p.id = i.product_id
    ORDER BY p.category, p.name
""").fetchall()
events = conn.execute("""
    SELECT * FROM kafka_events
    WHERE topic='shop.inventory'
    ORDER BY received_at DESC LIMIT 30
""").fetchall()
conn.close()

inventory = list(inventory)

# Alerts
low_stock_items  = [i for i in inventory if 0 < i['stock'] < 10]
critical_items   = [i for i in inventory if i['stock'] == 0]

if critical_items:
    st.error(f"🚨 **Out of stock:** {', '.join(i['name'] for i in critical_items)}")
if low_stock_items:
    low_msg = ', '.join(f"{i['name']} ({i['stock']} left)" for i in low_stock_items)
    st.warning(f"⚠️ **Low stock:** {low_msg}")

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown(
    '<div style="font-size:26px;font-weight:800;color:#0f172a">📊 Inventory</div>'
    '<div style="color:#64748b;font-size:13px">Kafka: Independent Consumer — tracks stock across all Kafka-driven orders</div>',
    unsafe_allow_html=True
)

# ── Summary metrics ───────────────────────────────────────────────────────────
total_units = sum(i['stock'] for i in inventory)
m1, m2, m3, m4 = st.columns(4)
m1.metric("Total SKUs", len(inventory))
m2.metric("Total Units", total_units)
m3.metric("Low Stock", len(low_stock_items), delta_color="inverse")
m4.metric("Out of Stock", len(critical_items), delta_color="inverse")

# ── Stock chart (bar) ─────────────────────────────────────────────────────────
st.markdown('<div style="font-size:16px;font-weight:700;color:#0f172a;margin:16px 0 4px">Stock Levels</div>', unsafe_allow_html=True)
df_chart = pd.DataFrame(
    [(i['name'], i['stock']) for i in inventory],
    columns=["Product", "Stock"]
).set_index("Product")
st.bar_chart(df_chart, height=180)

# ── Filter ────────────────────────────────────────────────────────────────────
filtered_inv = inventory
if cat_filter != "All":
    filtered_inv = [i for i in filtered_inv if i['category'] == cat_filter]
if show_low_only:
    filtered_inv = [i for i in filtered_inv if i['stock'] < 15]

# ── Product cards ─────────────────────────────────────────────────────────────
cols = st.columns(3)
for idx, item in enumerate(filtered_inv):
    stock = item['stock']
    capacity = 50  # initial seed stock

    if stock == 0:
        bar_color, badge_cls, badge_txt = '#dc2626', 'badge-out', 'OUT OF STOCK'
    elif stock < 10:
        bar_color, badge_cls, badge_txt = '#dc2626', 'badge-critical', 'CRITICAL'
    elif stock < 20:
        bar_color, badge_cls, badge_txt = '#d97706', 'badge-low', 'LOW'
    else:
        bar_color, badge_cls, badge_txt = '#16a34a', 'badge-ok', 'IN STOCK'

    pct = min(stock / capacity * 100, 100)

    with cols[idx % 3]:
        with st.container(border=True):
            st.markdown(
                f'<div style="display:flex;justify-content:space-between;align-items:center">'
                f'<span style="font-size:28px">{item["emoji"]}</span>'
                f'<span class="badge {badge_cls}">{badge_txt}</span>'
                f'</div>'
                f'<div style="font-size:14px;font-weight:700;color:#0f172a;margin:4px 0 2px">{item["name"]}</div>'
                f'<div style="font-size:11px;color:#94a3b8;margin-bottom:8px">{item["category"] or ""}</div>'
                f'<div style="display:flex;justify-content:space-between;margin-bottom:4px">'
                f'<span style="font-size:12px;color:#475569">Stock</span>'
                f'<span style="font-size:14px;font-weight:700;color:#0f172a">{stock} <span style="color:#94a3b8;font-weight:400;font-size:11px">/ {capacity}</span></span>'
                f'</div>'
                f'<div class="stock-bar-wrap">'
                f'<div class="stock-bar" style="background:{bar_color};width:{pct:.0f}%"></div>'
                f'</div>',
                unsafe_allow_html=True
            )

if not filtered_inv:
    st.info("No products match the selected filters.")

# ── Event log ─────────────────────────────────────────────────────────────────
st.divider()
st.markdown('<div style="font-size:20px;font-weight:700;color:#0f172a;margin-bottom:12px">📨 Recent Inventory Events</div>', unsafe_allow_html=True)

if not events:
    st.markdown(
        '<div style="text-align:center;padding:30px;color:#64748b">'
        '<div style="font-size:32px">📭</div>'
        '<div>No inventory events yet. Complete an order to see stock deductions.</div>'
        '</div>',
        unsafe_allow_html=True
    )
else:
    for ev in events:
        try:
            payload = json.loads(ev['payload'])
            order_id = payload.get('order_id', '—')
            items_list = payload.get('items', [])
            items_str = ' · '.join(f"<code>{i.get('product_id','?')}</code> ×{i.get('quantity','?')}" for i in items_list)
            ts = ev['received_at'][:16].replace('T', ' ')
            st.markdown(
                f'<div class="event-row">'
                f'<span style="background:#dcfce7;border-radius:6px;padding:4px 8px;font-size:11px;font-weight:600;color:#166534;white-space:nowrap">−{sum(i.get("quantity",0) for i in items_list)} units</span>'
                f'<div>'
                f'<div style="color:#0f172a;font-weight:600">Order <code>{order_id}</code></div>'
                f'<div style="color:#64748b;margin-top:2px">{items_str}</div>'
                f'<div style="color:#94a3b8;font-size:11px;margin-top:2px">{ts}</div>'
                f'</div>'
                f'</div>',
                unsafe_allow_html=True
            )
        except Exception:
            st.markdown(f'<div style="font-size:12px;color:#64748b;padding:8px 0">{ev["received_at"][:16]} — {ev["payload"][:100]}</div>', unsafe_allow_html=True)
