import streamlit as st
import pandas as pd
from database import init_db, get_db

st.set_page_config(
    page_title="Kafka E-Commerce Shop",
    page_icon="🛍️",
    layout="wide",
)

init_db()

# ── Global CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
.metric-card {
    background: #f8fafc;
    border: 1px solid #e2e8f0;
    border-radius: 12px;
    padding: 20px 24px;
    text-align: center;
}
.metric-label { color: #64748b; font-size: 13px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; }
.metric-value { color: #0f172a; font-size: 32px; font-weight: 700; margin: 4px 0; }
.metric-sub   { color: #94a3b8; font-size: 12px; }
.section-header { font-size: 20px; font-weight: 700; color: #0f172a; margin: 0 0 4px; }
.badge {
    display: inline-block; padding: 2px 10px;
    border-radius: 20px; font-size: 11px; font-weight: 700;
    letter-spacing: 0.4px; white-space: nowrap;
}
.badge-confirmed   { background:#dcfce7; color:#166534; }
.badge-pending     { background:#fef3c7; color:#92400e; }
.badge-processing  { background:#dbeafe; color:#1e40af; }
.badge-failed      { background:#fee2e2; color:#991b1b; }
.badge-shipped     { background:#ede9fe; color:#5b21b6; }
.badge-delivered   { background:#d1fae5; color:#065f46; }
</style>
""", unsafe_allow_html=True)

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="display:flex;align-items:center;gap:12px;margin-bottom:4px">
  <span style="font-size:36px">🛍️</span>
  <div>
    <div style="font-size:28px;font-weight:800;color:#0f172a;line-height:1.1">Kafka E-Commerce Shop</div>
    <div style="color:#64748b;font-size:14px">Learn Apache Kafka through a real event-driven shopping experience</div>
  </div>
</div>
""", unsafe_allow_html=True)

st.divider()

# ── Live Metrics ──────────────────────────────────────────────────────────────
conn = get_db()
total_orders   = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
total_revenue  = conn.execute("SELECT COALESCE(SUM(total),0) FROM orders WHERE status='confirmed'").fetchone()[0]
total_events   = conn.execute("SELECT COUNT(*) FROM kafka_events").fetchone()[0]
in_progress    = conn.execute("SELECT COUNT(*) FROM orders WHERE status IN ('pending','processing')").fetchone()[0]
confirmed      = conn.execute("SELECT COUNT(*) FROM orders WHERE status='confirmed'").fetchone()[0]
success_pays   = conn.execute("SELECT COUNT(*) FROM payments WHERE status='completed'").fetchone()[0]
total_pays     = conn.execute("SELECT COUNT(*) FROM payments").fetchone()[0]
low_stock      = conn.execute("SELECT COUNT(*) FROM inventory WHERE stock < 10").fetchone()[0]

# Order status breakdown
status_rows = conn.execute(
    "SELECT status, COUNT(*) as c FROM orders GROUP BY status"
).fetchall()

# Revenue trend (last 7 days by date)
revenue_trend = conn.execute("""
    SELECT substr(created_at,1,10) as day, COALESCE(SUM(total),0) as rev
    FROM orders WHERE status='confirmed'
    AND created_at >= date('now','-7 days')
    GROUP BY day ORDER BY day
""").fetchall()

# Kafka events by topic (for bar chart)
topic_events = conn.execute(
    "SELECT topic, COUNT(*) as c FROM kafka_events GROUP BY topic ORDER BY c DESC"
).fetchall()

# Recent orders
recent_orders = conn.execute("""
    SELECT id, customer_name, total, status, created_at
    FROM orders ORDER BY created_at DESC LIMIT 8
""").fetchall()

conn.close()

success_rate = round(success_pays / total_pays * 100) if total_pays else 0

m1, m2, m3, m4 = st.columns(4)
m1.metric("Total Orders", total_orders, delta=f"{in_progress} in progress")
m2.metric("Revenue", f"${total_revenue:,.2f}", delta=f"{confirmed} confirmed")
m3.metric("Kafka Events", total_events)
m4.metric("Payment Success", f"{success_rate}%", delta=f"{success_pays}/{total_pays} payments")

if low_stock:
    st.warning(f"⚠️ {low_stock} product(s) are running low on stock. Check the Inventory page.")

st.divider()

# ── Charts ────────────────────────────────────────────────────────────────────
ch1, ch2 = st.columns(2)

with ch1:
    st.markdown('<div class="section-header">📈 Revenue Trend (Last 7 Days)</div>', unsafe_allow_html=True)
    if revenue_trend:
        df_rev = pd.DataFrame(revenue_trend, columns=["Date", "Revenue"])
        df_rev = df_rev.set_index("Date")
        st.area_chart(df_rev, height=200)
    else:
        st.info("Place confirmed orders to see revenue trend.")

with ch2:
    st.markdown('<div class="section-header">📦 Orders by Status</div>', unsafe_allow_html=True)
    if status_rows:
        STATUS_ICON = {'pending':'🟡','processing':'🔵','confirmed':'🟢','payment_failed':'🔴','shipped':'📦','delivered':'✅'}
        df_status = pd.DataFrame(status_rows, columns=["Status", "Count"])
        df_status["Status"] = df_status["Status"].apply(lambda s: f"{STATUS_ICON.get(s,'⚪')} {s.replace('_',' ').title()}")
        df_status = df_status.set_index("Status")
        st.bar_chart(df_status, height=200)
    else:
        st.info("Place orders to see status breakdown.")

st.divider()

# ── Recent Orders + Kafka Activity ───────────────────────────────────────────
ro_col, ev_col = st.columns([3, 2])

with ro_col:
    st.markdown('<div class="section-header">🕐 Recent Orders</div>', unsafe_allow_html=True)
    st.markdown("<br>", unsafe_allow_html=True)
    if recent_orders:
        BADGE_CLASS = {
            'pending': 'badge-pending', 'processing': 'badge-processing',
            'confirmed': 'badge-confirmed', 'payment_failed': 'badge-failed',
            'shipped': 'badge-shipped', 'delivered': 'badge-delivered',
        }
        for o in recent_orders:
            bc = BADGE_CLASS.get(o['status'], 'badge-pending')
            ts = o['created_at'][:16].replace('T', ' ')
            st.markdown(
                f'<div style="display:flex;align-items:center;justify-content:space-between;'
                f'padding:10px 14px;border:1px solid #e2e8f0;border-radius:8px;margin-bottom:6px">'
                f'<div><b style="color:#0f172a">{o["id"]}</b>'
                f'<span style="color:#64748b;font-size:12px;margin-left:8px">{o["customer_name"]}</span></div>'
                f'<div style="display:flex;align-items:center;gap:12px">'
                f'<b style="color:#0f172a">${o["total"]:.2f}</b>'
                f'<span class="badge {bc}">{o["status"].replace("_"," ").upper()}</span>'
                f'<span style="color:#94a3b8;font-size:12px">{ts}</span>'
                f'</div></div>',
                unsafe_allow_html=True
            )
    else:
        st.info("No orders yet — visit 🛒 Shop to place your first order!")

with ev_col:
    st.markdown('<div class="section-header">⚡ Kafka Activity by Topic</div>', unsafe_allow_html=True)
    st.markdown("<br>", unsafe_allow_html=True)
    if topic_events:
        TOPIC_COLOR = {
            'shop.orders': '#3b82f6',
            'shop.payments': '#8b5cf6',
            'shop.inventory': '#10b981',
            'shop.notifications': '#f59e0b',
        }
        for row in topic_events:
            color = TOPIC_COLOR.get(row['topic'], '#6b7280')
            pct = min(row['c'] / max(r['c'] for r in topic_events) * 100, 100)
            st.markdown(
                f'<div style="margin-bottom:12px">'
                f'<div style="display:flex;justify-content:space-between;margin-bottom:4px">'
                f'<code style="font-size:12px">{row["topic"]}</code>'
                f'<b style="color:#0f172a">{row["c"]}</b></div>'
                f'<div style="background:#f1f5f9;border-radius:4px;height:8px">'
                f'<div style="background:{color};height:8px;border-radius:4px;width:{pct:.0f}%"></div>'
                f'</div></div>',
                unsafe_allow_html=True
            )
    else:
        st.info("No Kafka events yet. Start the services and place an order.")

st.divider()

# ── Event Flow + Getting Started ─────────────────────────────────────────────
arch_col, start_col = st.columns(2)

with arch_col:
    st.markdown('<div class="section-header">🏗️ Event Flow Architecture</div>', unsafe_allow_html=True)
    st.markdown("""
```mermaid
flowchart TD
    A[🛒 Shop UI] -->|order.placed| B[shop.orders]
    B --> C[Order Service]
    C -->|payment.requested| D[shop.payments]
    D --> E[Payment Service]
    E -->|inventory.deduct| F[shop.inventory]
    E -->|notification.send| G[shop.notifications]
    F --> H[Inventory Service]
    G --> I[Notification Service]
```
""")

with start_col:
    st.markdown('<div class="section-header">🚀 Getting Started</div>', unsafe_allow_html=True)
    st.markdown("""
**Step 1** — Start Kafka:
```bash
docker-compose up -d
```
**Step 2** — Start all services:
```bash
python start_services.py
```
**Step 3** — Shop → place an order in 🛒 Shop

**Step 4** — Watch the chain:
- 📦 Orders → payment processing
- 💳 Payments → 90% success rate
- 📊 Inventory → stock deducted
- 🔔 Notifications → customer alert

**Step 5** — Explore 📡 Kafka Monitor to see every raw event and 🎓 Learn Kafka to understand why.
""")
    st.info("💡 Open multiple tabs on different pages and place an order to see events propagate in near real-time.")
