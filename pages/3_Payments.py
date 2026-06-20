import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import pandas as pd
import io
from database import get_db, init_db

st.set_page_config(page_title="Payments", page_icon="💳", layout="wide")
init_db()

st.markdown("""
<style>
.badge {
    display: inline-block; padding: 3px 10px; border-radius: 20px;
    font-size: 11px; font-weight: 700; letter-spacing: 0.4px;
}
.badge-completed { background:#dcfce7; color:#166534; }
.badge-failed    { background:#fee2e2; color:#991b1b; }
.badge-pending   { background:#fef3c7; color:#92400e; }
.pay-card {
    display: flex; align-items: center; justify-content: space-between;
    padding: 14px 18px; border: 1px solid #e2e8f0; border-radius: 10px;
    margin-bottom: 8px; background: #fff;
}
.method-chip {
    display: inline-block; background: #f1f5f9; color: #475569;
    border-radius: 6px; padding: 2px 8px; font-size: 11px; font-weight: 600;
}
</style>
""", unsafe_allow_html=True)

METHOD_ICON = {
    'credit_card': '💳', 'debit_card': '🏦', 'paypal': '🅿️', 'crypto': '₿',
}

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### ⚙️ Filters")
    status_filter = st.multiselect(
        "Status", ["completed", "failed", "pending"], default=[], placeholder="All"
    )
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("### 🎓 Kafka Concept")
    st.markdown("""
**Payment Service** is a consumer + producer:
- Consumes `shop.payments`
- Produces to `shop.inventory` **and** `shop.notifications`

This is the **fan-out pattern** — one payment event triggers two independent downstream consumers.

90% success rate simulates real-world payment gateway behaviour.
""")

# ── Data ──────────────────────────────────────────────────────────────────────
conn = get_db()
payments = conn.execute("""
    SELECT p.*, o.customer_name, o.customer_email, o.payment_method as order_method
    FROM payments p JOIN orders o ON p.order_id = o.id
    ORDER BY p.processed_at DESC NULLS LAST, p.id DESC
""").fetchall()

revenue_trend = conn.execute("""
    SELECT substr(processed_at,1,10) as day, SUM(amount) as rev
    FROM payments WHERE status='completed' AND processed_at IS NOT NULL
    GROUP BY day ORDER BY day DESC LIMIT 7
""").fetchall()
conn.close()

payments = list(payments)
if status_filter:
    payments = [p for p in payments if p['status'] in status_filter]

# ── Header ────────────────────────────────────────────────────────────────────
h1, h2 = st.columns([4, 1])
with h1:
    st.markdown(
        '<div style="font-size:26px;font-weight:800;color:#0f172a">💳 Payments</div>'
        '<div style="color:#64748b;font-size:13px">Kafka: Fan-out Consumer+Producer — processes payments and triggers inventory + notifications</div>',
        unsafe_allow_html=True
    )
with h2:
    if payments:
        df_exp = pd.DataFrame([{
            'Payment ID': p['id'], 'Order ID': p['order_id'],
            'Customer': p['customer_name'], 'Amount': p['amount'],
            'Status': p['status'], 'Method': p['method'],
            'Processed At': (p['processed_at'] or '')[:19].replace('T', ' '),
        } for p in payments])
        buf = io.BytesIO()
        df_exp.to_csv(buf, index=False)
        st.download_button("⬇️ Export CSV", buf.getvalue(), "payments.csv", "text/csv", use_container_width=True)

# ── Empty state ───────────────────────────────────────────────────────────────
conn = get_db()
total_all = conn.execute("SELECT COUNT(*) FROM payments").fetchone()[0]
conn.close()

if total_all == 0:
    st.markdown(
        '<div style="text-align:center;padding:60px 20px;color:#64748b">'
        '<div style="font-size:48px">💸</div>'
        '<div style="font-size:18px;font-weight:600;margin:12px 0 6px">No payments yet</div>'
        '<div>Place an order in 🛒 Shop and start the services to see payments processed.</div>'
        '</div>',
        unsafe_allow_html=True
    )
else:
    # ── Metrics ───────────────────────────────────────────────────────────────
    conn = get_db()
    all_pays = conn.execute("SELECT status, amount FROM payments").fetchall()
    conn.close()

    completed = [p for p in all_pays if p['status'] == 'completed']
    failed    = [p for p in all_pays if p['status'] == 'failed']
    pending_p = [p for p in all_pays if p['status'] == 'pending']
    revenue   = sum(p['amount'] for p in completed)
    success_rate = round(len(completed) / len(all_pays) * 100) if all_pays else 0

    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Total", len(all_pays))
    m2.metric("Completed", len(completed))
    m3.metric("Failed", len(failed))
    m4.metric("Pending", len(pending_p))
    m5.metric("Success Rate", f"{success_rate}%")

    # ── Revenue trend chart ───────────────────────────────────────────────────
    if revenue_trend:
        st.markdown('<div style="font-size:16px;font-weight:700;color:#0f172a;margin:16px 0 4px">Revenue trend (completed payments)</div>', unsafe_allow_html=True)
        df_trend = pd.DataFrame(revenue_trend, columns=["Date", "Revenue"])
        df_trend = df_trend.sort_values("Date").set_index("Date")
        st.bar_chart(df_trend, height=160)

    st.markdown(
        f'<div style="color:#64748b;font-size:13px;margin:12px 0 4px">'
        f'Showing <b>{len(payments)}</b> of <b>{total_all}</b> payments'
        f'</div>',
        unsafe_allow_html=True
    )

    if not payments:
        st.info("No payments match the selected filters.")
    else:
        # ── Payment cards ─────────────────────────────────────────────────────
        for p in payments:
            bc = f'badge-{p["status"]}'
            method = p['order_method'] or p['method'] or 'credit_card'
            method_label = method.replace('_', ' ').title()
            m_icon = METHOD_ICON.get(method, '💳')
            ts = (p['processed_at'] or '')[:16].replace('T', ' ')

            with st.container(border=True):
                c1, c2, c3, c4 = st.columns([3, 3, 2, 2])
                c1.markdown(
                    f'<div style="font-size:13px">'
                    f'<b style="color:#0f172a">{p["id"]}</b><br>'
                    f'<span style="color:#64748b">{p["customer_name"]}</span><br>'
                    f'<span style="color:#94a3b8;font-size:11px">{p["customer_email"]}</span>'
                    f'</div>',
                    unsafe_allow_html=True
                )
                c2.markdown(
                    f'<div style="font-size:13px">'
                    f'Order: <code>{p["order_id"]}</code><br>'
                    f'<span class="method-chip">{m_icon} {method_label}</span>'
                    f'</div>',
                    unsafe_allow_html=True
                )
                c3.markdown(
                    f'<div style="font-size:24px;font-weight:800;color:#0f172a">${p["amount"]:.2f}</div>',
                    unsafe_allow_html=True
                )
                c4.markdown(
                    f'<span class="badge {bc}">{p["status"].upper()}</span>'
                    + (f'<br><span style="color:#94a3b8;font-size:11px">{ts}</span>' if ts else ''),
                    unsafe_allow_html=True
                )
