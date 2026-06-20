import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
from database import get_db, init_db

st.set_page_config(page_title="Notifications", page_icon="🔔", layout="wide")
init_db()

st.markdown("""
<style>
.notif-card {
    display: flex; align-items: flex-start; gap: 14px;
    padding: 14px 16px; border-radius: 10px;
    border: 1px solid; margin-bottom: 8px;
}
.notif-success { background: #f0fdf4; border-color: #bbf7d0; }
.notif-error   { background: #fff7f7; border-color: #fecaca; }
.notif-icon    { font-size: 22px; flex-shrink: 0; padding-top: 1px; }
.notif-email   { font-size: 13px; font-weight: 700; color: #0f172a; }
.notif-msg     { font-size: 13px; color: #334155; margin: 2px 0 4px; }
.notif-ts      { font-size: 11px; color: #94a3b8; }
.badge {
    display: inline-block; padding: 2px 8px; border-radius: 20px;
    font-size: 10px; font-weight: 700; letter-spacing: 0.4px;
}
.badge-success { background:#dcfce7; color:#166534; }
.badge-error   { background:#fee2e2; color:#991b1b; }
</style>
""", unsafe_allow_html=True)

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### ⚙️ Filters")
    type_filter = st.radio("Notification type", ["All", "Success only", "Failed only"], index=0)
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("### 🎓 Kafka Concept")
    st.markdown("""
**Notification Service** consumes `shop.notifications` (group: `notification-service`).

**Key concept: Fan-out pub/sub**

The Payment Service produces one message to `shop.notifications`. *Both* the Notification Service and any other group subscribed to that topic get an independent copy — this is Kafka's publish-subscribe model.

In production this service would dispatch emails/SMS. Here it stores records in SQLite.
""")

# ── Data ──────────────────────────────────────────────────────────────────────
conn = get_db()
notifications = conn.execute("SELECT * FROM notifications ORDER BY created_at DESC").fetchall()
conn.close()

notifications = list(notifications)
if type_filter == "Success only":
    notifications = [n for n in notifications if n['type'] == 'success']
elif type_filter == "Failed only":
    notifications = [n for n in notifications if n['type'] != 'success']

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown(
    '<div style="font-size:26px;font-weight:800;color:#0f172a">🔔 Notifications</div>'
    '<div style="color:#64748b;font-size:13px">Kafka: Fan-out Consumer — receives payment outcome events and notifies customers</div>',
    unsafe_allow_html=True
)

# ── Empty state ───────────────────────────────────────────────────────────────
conn = get_db()
total_all = conn.execute("SELECT COUNT(*) FROM notifications").fetchone()[0]
conn.close()

if total_all == 0:
    st.markdown(
        '<div style="text-align:center;padding:60px 20px;color:#64748b">'
        '<div style="font-size:48px">🔕</div>'
        '<div style="font-size:18px;font-weight:600;margin:12px 0 6px">No notifications yet</div>'
        '<div>Complete an order in 🛒 Shop to trigger a customer notification.</div>'
        '</div>',
        unsafe_allow_html=True
    )
else:
    # ── Metrics ───────────────────────────────────────────────────────────────
    conn = get_db()
    all_n = conn.execute("SELECT type FROM notifications").fetchall()
    conn.close()
    success_cnt = sum(1 for n in all_n if n['type'] == 'success')
    error_cnt   = sum(1 for n in all_n if n['type'] != 'success')

    m1, m2, m3 = st.columns(3)
    m1.metric("Total", total_all)
    m2.metric("Order Confirmed", success_cnt)
    m3.metric("Payment Failed", error_cnt)

    st.markdown(
        f'<div style="color:#64748b;font-size:13px;margin:12px 0 4px">'
        f'Showing <b>{len(notifications)}</b> notification{"s" if len(notifications) != 1 else ""}'
        f'</div>',
        unsafe_allow_html=True
    )

    if not notifications:
        st.info("No notifications match the selected filter.")
    else:
        for n in notifications:
            is_success = n['type'] == 'success'
            card_cls   = 'notif-success' if is_success else 'notif-error'
            icon       = '✅' if is_success else '❌'
            badge_cls  = 'badge-success' if is_success else 'badge-error'
            badge_txt  = 'CONFIRMED' if is_success else 'FAILED'
            ts         = n['created_at'][:16].replace('T', ' ')

            st.markdown(
                f'<div class="notif-card {card_cls}">'
                f'<div class="notif-icon">{icon}</div>'
                f'<div style="flex:1">'
                f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:2px">'
                f'<span class="notif-email">{n["customer_email"]}</span>'
                f'<span class="badge {badge_cls}">{badge_txt}</span>'
                f'</div>'
                f'<div class="notif-msg">{n["message"]}</div>'
                f'<div class="notif-ts">{ts}</div>'
                f'</div>'
                f'</div>',
                unsafe_allow_html=True
            )
