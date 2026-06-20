import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import pandas as pd
import json
from collections import defaultdict
from database import get_db, init_db
from kafka_config import TOPICS, CONSUMER_GROUPS

st.set_page_config(page_title="Kafka Monitor", page_icon="📡", layout="wide")
init_db()

st.markdown("""
<style>
.topic-card {
    border: 1px solid #e2e8f0; border-radius: 10px;
    padding: 16px; background: #fff; margin-bottom: 8px;
}
.topic-name  { font-family: monospace; font-size: 13px; font-weight: 700; color: #1e40af; margin-bottom: 8px; }
.group-card  {
    border: 1px solid #e2e8f0; border-radius: 10px;
    padding: 14px; background: #fff;
}
.group-name  { font-family: monospace; font-size: 12px; font-weight: 700; color: #5b21b6; margin-bottom:6px; }
.event-type-chip {
    display: inline-block; background: #f1f5f9; color: #334155;
    border-radius: 4px; padding: 1px 6px; font-size: 11px;
    font-family: monospace; font-weight: 600;
}
.dot {
    display: inline-block; width: 8px; height: 8px;
    border-radius: 50%; margin-right: 4px;
}
</style>
""", unsafe_allow_html=True)

TOPIC_COLOR = {
    'shop.orders': '#3b82f6',
    'shop.payments': '#8b5cf6',
    'shop.inventory': '#10b981',
    'shop.notifications': '#f59e0b',
}

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### ⚙️ Options")
    auto_refresh = st.checkbox("Auto-refresh (every 5s)")
    if st.button("🔄 Refresh now", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("**Topics:**")
    for _, topic in TOPICS.items():
        color = TOPIC_COLOR.get(topic, '#6b7280')
        st.markdown(
            f'<span class="dot" style="background:{color}"></span><code style="font-size:12px">{topic}</code>',
            unsafe_allow_html=True
        )
    st.markdown("**Consumer Groups:**")
    for _, group in CONSUMER_GROUPS.items():
        st.markdown(f'<code style="font-size:12px">{group}</code>', unsafe_allow_html=True)

    st.divider()
    st.markdown("### 🎓 Kafka Concept")
    st.markdown("""
This page shows the **audit log** of all Kafka events recorded by the consumer services.

Key things to observe:
- Same `order_id` appearing across multiple topics = the event chain
- Same topic with different `consumer_group` = fan-out
- Offset numbers growing monotonically per topic
- `(producer)` consumer group = the event was logged by a producer, not a consumer
""")

if auto_refresh:
    import time
    time.sleep(5)
    st.rerun()

# ── Load data ─────────────────────────────────────────────────────────────────
conn = get_db()
events = conn.execute("SELECT * FROM kafka_events ORDER BY received_at DESC").fetchall()
conn.close()

events = list(events)

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown(
    '<div style="font-size:26px;font-weight:800;color:#0f172a">📡 Kafka Monitor</div>'
    '<div style="color:#64748b;font-size:13px">Observability — all topics, consumer groups, offsets, and raw events in one view</div>',
    unsafe_allow_html=True
)

if not events:
    st.markdown(
        '<div style="text-align:center;padding:60px 20px;color:#64748b">'
        '<div style="font-size:48px">📭</div>'
        '<div style="font-size:18px;font-weight:600;margin:12px 0 6px">No events recorded yet</div>'
        '<div>Go to 🛒 Shop and place an order to generate Kafka events.</div>'
        '</div>',
        unsafe_allow_html=True
    )
else:
    st.metric("Total Events", len(events))

    # ── Topics overview ───────────────────────────────────────────────────────
    st.markdown('<div style="font-size:18px;font-weight:700;color:#0f172a;margin:16px 0 8px">Topics Overview</div>', unsafe_allow_html=True)

    topic_stats = defaultdict(lambda: {'count': 0, 'max_offset': -1, 'last_event': '', 'event_types': set()})
    for ev in events:
        ts = topic_stats[ev['topic']]
        ts['count'] += 1
        ts['max_offset'] = max(ts['max_offset'], ev['offset_num'] or 0)
        if not ts['last_event'] or ev['received_at'] > ts['last_event']:
            ts['last_event'] = ev['received_at']
        if ev['event_type']:
            ts['event_types'].add(ev['event_type'])

    t_cols = st.columns(min(len(topic_stats), 4))
    for i, (topic, stats) in enumerate(sorted(topic_stats.items())):
        color = TOPIC_COLOR.get(topic, '#6b7280')
        with t_cols[i % 4]:
            st.markdown(
                f'<div class="topic-card">'
                f'<div style="display:flex;align-items:center;gap:6px;margin-bottom:8px">'
                f'<span class="dot" style="background:{color}"></span>'
                f'<span class="topic-name">{topic}</span>'
                f'</div>'
                f'<div style="font-size:28px;font-weight:800;color:#0f172a">{stats["count"]}</div>'
                f'<div style="font-size:11px;color:#64748b">messages · max offset: {stats["max_offset"]}</div>'
                f'<div style="margin-top:8px">'
                + ''.join(f'<span class="event-type-chip">{et}</span> ' for et in sorted(stats['event_types']))
                + '</div>'
                f'<div style="font-size:11px;color:#94a3b8;margin-top:6px">Last: {stats["last_event"][:16].replace("T"," ")}</div>'
                f'</div>',
                unsafe_allow_html=True
            )

    # ── Consumer group activity ───────────────────────────────────────────────
    st.markdown('<div style="font-size:18px;font-weight:700;color:#0f172a;margin:16px 0 8px">Consumer Group Activity</div>', unsafe_allow_html=True)

    group_stats = defaultdict(lambda: {'events': 0, 'topics': set(), 'max_offset': 0})
    for ev in events:
        if ev['consumer_group']:
            gs = group_stats[ev['consumer_group']]
            gs['events'] += 1
            gs['topics'].add(ev['topic'])
            gs['max_offset'] = max(gs['max_offset'], ev['offset_num'] or 0)

    if group_stats:
        g_cols = st.columns(min(len(group_stats), 4))
        for i, (group, stats) in enumerate(sorted(group_stats.items())):
            with g_cols[i % 4]:
                topics_html = ''.join(
                    f'<div style="font-size:11px;margin-top:3px">'
                    f'<span class="dot" style="background:{TOPIC_COLOR.get(t,"#6b7280")}"></span>'
                    f'<code style="font-size:11px">{t}</code></div>'
                    for t in sorted(stats['topics'])
                )
                st.markdown(
                    f'<div class="group-card">'
                    f'<div class="group-name">{group}</div>'
                    f'<div style="font-size:24px;font-weight:800;color:#0f172a">{stats["events"]}</div>'
                    f'<div style="font-size:11px;color:#64748b">events consumed</div>'
                    f'{topics_html}'
                    f'</div>',
                    unsafe_allow_html=True
                )

    # ── Event rate chart ──────────────────────────────────────────────────────
    st.markdown('<div style="font-size:18px;font-weight:700;color:#0f172a;margin:16px 0 8px">Event Rate by Topic</div>', unsafe_allow_html=True)

    topic_counts = defaultdict(int)
    for ev in events:
        topic_counts[ev['topic']] += 1

    df_rate = pd.DataFrame(
        [(t, c) for t, c in topic_counts.items()],
        columns=["Topic", "Events"]
    ).set_index("Topic")
    st.bar_chart(df_rate, height=160)

    # ── Event log ─────────────────────────────────────────────────────────────
    st.markdown('<div style="font-size:18px;font-weight:700;color:#0f172a;margin:16px 0 8px">Event Log</div>', unsafe_allow_html=True)

    fl1, fl2, fl3 = st.columns(3)
    topic_filter = fl1.selectbox("Topic", ['All'] + sorted({ev['topic'] for ev in events}))
    group_filter = fl2.selectbox("Consumer Group", ['All'] + sorted({ev['consumer_group'] for ev in events if ev['consumer_group']}))
    limit = fl3.select_slider("Rows", [25, 50, 100, 250], value=100)

    filtered = events
    if topic_filter != 'All':
        filtered = [e for e in filtered if e['topic'] == topic_filter]
    if group_filter != 'All':
        filtered = [e for e in filtered if e['consumer_group'] == group_filter]

    rows = []
    for ev in filtered[:limit]:
        try:
            payload = json.loads(ev['payload'] or '{}')
            order_id = payload.get('order_id', '')
        except Exception:
            order_id = ''
        rows.append({
            'Time': ev['received_at'][:19].replace('T', ' '),
            'Topic': ev['topic'],
            'Event Type': ev['event_type'] or '',
            'Partition': ev['partition'],
            'Offset': ev['offset_num'],
            'Consumer Group': ev['consumer_group'] or '(producer)',
            'Order ID': order_id,
        })

    if rows:
        df = pd.DataFrame(rows)
        st.dataframe(
            df, hide_index=True, use_container_width=True,
            column_config={
                "Topic": st.column_config.TextColumn("Topic", width="medium"),
                "Event Type": st.column_config.TextColumn("Event Type", width="medium"),
                "Offset": st.column_config.NumberColumn("Offset", width="small"),
                "Partition": st.column_config.NumberColumn("Part.", width="small"),
            }
        )
        st.caption(f"Showing {len(rows)} of {len(filtered)} matching events")
    else:
        st.info("No events match the selected filters.")

    # ── Raw event inspector ───────────────────────────────────────────────────
    st.markdown('<div style="font-size:18px;font-weight:700;color:#0f172a;margin:16px 0 8px">Raw Event Inspector</div>', unsafe_allow_html=True)

    if filtered:
        selected_idx = st.selectbox(
            "Select event",
            range(min(len(filtered), 50)),
            format_func=lambda i: (
                f"[{filtered[i]['received_at'][:16].replace('T',' ')}] "
                f"{filtered[i]['event_type'] or '—'} on {filtered[i]['topic']}"
            )
        )
        ev = filtered[selected_idx]
        meta_col, payload_col = st.columns(2)
        with meta_col:
            color = TOPIC_COLOR.get(ev['topic'], '#6b7280')
            st.markdown(
                f'<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:14px;font-size:13px;line-height:2">'
                f'<b>Topic:</b> <span style="color:{color};font-family:monospace">{ev["topic"]}</span><br>'
                f'<b>Event Type:</b> <code>{ev["event_type"] or "—"}</code><br>'
                f'<b>Partition:</b> {ev["partition"]}<br>'
                f'<b>Offset:</b> {ev["offset_num"]}<br>'
                f'<b>Consumer Group:</b> <code>{ev["consumer_group"] or "(producer)"}</code><br>'
                f'<b>Received:</b> {ev["received_at"][:19].replace("T"," ")}'
                f'</div>',
                unsafe_allow_html=True
            )
        with payload_col:
            try:
                payload = json.loads(ev['payload'] or '{}')
                st.json(payload)
            except Exception:
                st.code(ev['payload'] or '')
