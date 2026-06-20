import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
import pandas as pd
import streamlit as st
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaConnectionError
from database import get_db, init_db, log_kafka_event
from kafka_config import BOOTSTRAP_SERVERS, TOPICS, CONSUMER_GROUPS

st.set_page_config(page_title="Learn Kafka", page_icon="🎓", layout="wide")
init_db()

# ── Session state initialisation ─────────────────────────────────────────────
_SS_DEFAULTS = {
    "learn_completed_tabs": set(),
    "learn_quiz_scores": {},
    "learn_last_send_result": None,
    "learn_playground_topic": list(TOPICS.values())[0],
    "learn_playground_json": '{\n  "event": "test_message",\n  "source": "learn_module"\n}',
    "learn_replay_results": [],
    "learn_trace_results": None,
    "learn_alod_retry_count": 0,
}
for _k, _v in _SS_DEFAULTS.items():
    if _k not in st.session_state:
        st.session_state[_k] = _v

TAB_NAMES = [
    "Broker", "Topics & Partitions", "Producers", "Consumers & Offsets",
    "Consumer Groups", "Fan-out Pattern", "Event Chain / Saga",
    "Delivery Guarantees", "Kafka vs Queues",
]

# ── Kafka connection helper ───────────────────────────────────────────────────
@st.cache_data(ttl=10)
def _kafka_status() -> bool:
    try:
        c = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS, consumer_timeout_ms=2000)
        c.topics()
        c.close()
        return True
    except Exception:
        return False


def _quiz(tab_idx: int, q_idx: int, question: str, options: list, correct: str, explanation: str):
    quiz_key = f"quiz_t{tab_idx}_q{q_idx}"
    answer = st.radio(question, options, key=quiz_key, index=None)
    if st.button("Check answer", key=f"check_{quiz_key}"):
        is_correct = (answer == correct)
        if is_correct:
            st.success(f"Correct! {explanation}")
        else:
            st.error(f"Not quite — {explanation}")
        if not st.session_state.get(f"counted_{quiz_key}"):
            scores = st.session_state.learn_quiz_scores.setdefault(tab_idx, {"score": 0, "total": 0})
            scores["total"] += 1
            if is_correct and not st.session_state.get(f"scored_{quiz_key}"):
                scores["score"] += 1
                st.session_state[f"scored_{quiz_key}"] = True
            st.session_state[f"counted_{quiz_key}"] = True
        st.session_state.learn_completed_tabs.add(tab_idx)


# ── Sidebar progress tracker ──────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### 🎓 Your Progress")
    completed = st.session_state.learn_completed_tabs
    for i, name in enumerate(TAB_NAMES):
        icon = "✅" if i in completed else "○"
        st.markdown(f"{icon} {i + 1}. {name}")
    total_score = sum(s.get("score", 0) for s in st.session_state.learn_quiz_scores.values())
    total_possible = sum(s.get("total", 0) for s in st.session_state.learn_quiz_scores.values())
    if total_possible:
        st.metric("Quiz Score", f"{total_score} / {total_possible}")
        st.progress(total_score / total_possible)
    if len(completed) == 9:
        st.balloons()
        st.success("All modules complete! You know Kafka.")

# ── Page header ───────────────────────────────────────────────────────────────
st.title("🎓 Learn Kafka — Interactive Guide")
st.caption("Go from zero to understanding Kafka through the live e-commerce app running behind this UI.")

kafka_ok = _kafka_status()

hdr1, hdr2, hdr3 = st.columns([1, 1, 3])
hdr1.metric("Kafka Status", "Connected ✅" if kafka_ok else "Offline ⚠️")

conn = get_db()
total_events = conn.execute("SELECT COUNT(*) FROM kafka_events").fetchone()[0]
conn.close()
hdr2.metric("Messages Exchanged", total_events)
hdr3.info(
    "This app has already exchanged **{:,}** messages through Kafka. "
    "Each module below explains *why* that works — and lets you try it yourself.".format(total_events)
)

if not kafka_ok:
    st.warning(
        "Kafka is not running. Start it with `docker-compose up -d` to use interactive features. "
        "All explanations and quizzes still work offline.",
        icon="⚠️",
    )

st.divider()

# ── Tabs ─────────────────────────────────────────────────────────────────────
tabs = st.tabs([f"{i+1} · {n}" for i, n in enumerate(TAB_NAMES)])

# ═══════════════════════════════════════════════════════════════════════════════
# TAB 0 — What is a Message Broker?
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[0]:
    st.info("**What you'll learn:** What a message broker is, why it exists, and how Kafka compares to a direct REST call.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("The Post Office Analogy")
        st.markdown("""
Imagine sending a letter:

- **You** (producer) drop it in a post box — you don't wait for the recipient to be home.
- **The post office** (broker) holds it safely.
- **The recipient** (consumer) picks it up when ready.

A direct REST call is like a **phone call** — both parties must be available *at the same moment*. If the recipient is busy, the call fails.

Kafka is the post office. Producers and consumers are completely decoupled.
        """)

    with col_b:
        st.subheader("REST vs Kafka")
        st.markdown("""
| Feature | REST (Direct Call) | Kafka (Broker) |
|---|---|---|
| Coupling | Tight — caller blocks | Loose — fire and forget |
| Receiver offline? | Request fails | Message stored safely |
| Multiple receivers | Must call each one | All consumers get a copy |
| Replay old messages | Impossible | Seek to any offset |
| Throughput | Low-Medium | Millions/sec |
        """)

    st.subheader("How this App Uses a Broker")
    st.markdown("""
When you place an order in the **Shop** tab, the UI does not call the Order Service, Payment Service,
Inventory Service, or Notification Service directly. It publishes **one event** to Kafka — and all
four services react independently. None of them know the others exist.
    """)

    conn = get_db()
    ev_count = conn.execute("SELECT COUNT(*) FROM kafka_events").fetchone()[0]
    topic_counts = conn.execute(
        "SELECT topic, COUNT(*) as c FROM kafka_events GROUP BY topic"
    ).fetchall()
    conn.close()

    st.metric("Total broker messages so far in this app", ev_count)
    if topic_counts:
        tc_df = pd.DataFrame(topic_counts, columns=["Topic", "Messages"])
        st.bar_chart(tc_df.set_index("Topic"))

    st.success("**Key Takeaway:** A broker decouples producers from consumers — neither needs to know the other exists.")

    st.subheader("Quick Quiz")
    _quiz(0, 0,
          "What happens to a Kafka message if the consumer is offline when it's sent?",
          ["The message is lost", "The message is stored until the consumer reads it",
           "The producer retries until the consumer is online", "An error is returned to the producer"],
          "The message is stored until the consumer reads it",
          "Kafka stores messages on disk for a configurable retention period (default 7 days), regardless of consumer availability.")
    _quiz(0, 1,
          "In Kafka's broker model, who needs to know the consumer's network address?",
          ["The producer", "The broker", "Nobody — the consumer pulls from the broker", "Both producer and broker"],
          "Nobody — the consumer pulls from the broker",
          "Consumers pull messages from the broker. Producers only know the broker address, never the consumer's address.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 1 — Topics & Partitions
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[1]:
    st.info("**What you'll learn:** Topics as named streams, partitions as parallelism units, and offsets as bookmarks.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Core Concepts")
        st.markdown("""
**Topic** — a named, durable, append-only log. Think of it like a database table, but you can
only add rows (events) — never update or delete. Messages are kept for a configurable period
(default 7 days).

**Partition** — a topic is split into N partitions for parallelism. Each partition is an
independent ordered log. One consumer in a group handles one partition.

**Offset** — every message in a partition gets a monotonically increasing integer ID called the
offset. Offset 0 is the first message ever written. Consumers track their position using offsets.
        """)
    with col_b:
        st.subheader("Visual Structure")
        st.markdown("""
```
Topic: shop.orders
├── Partition 0: [offset 0] [offset 1] [offset 2] ...
└── Partition 1: [offset 0] [offset 1] ...

Topic: shop.payments
└── Partition 0: [offset 0] [offset 1] ...
```

Within a partition, order is **guaranteed**.
Across partitions, order is **not guaranteed**.
        """)

    with st.expander("Deep dive: Why partitions exist"):
        st.markdown("""
If a topic had only one partition, only one consumer could read it at a time — a bottleneck.
With 3 partitions and 3 consumers in a group, each consumer handles one partition in parallel,
tripling your throughput.

**Partition key**: When a producer sends a message with a key (e.g. order ID), Kafka uses
`hash(key) % num_partitions` to route it. The same key always lands on the same partition,
giving you per-entity ordering (all events for order #123 are in sequence).
        """)

    st.subheader("Live Topic Metadata")
    if kafka_ok:
        try:
            _c = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS, consumer_timeout_ms=3000)
            live_topics = _c.topics()
            rows = []
            conn = get_db()
            for name, topic in TOPICS.items():
                parts = _c.partitions_for_topic(topic) or set()
                ev_cnt = conn.execute(
                    "SELECT COUNT(*) FROM kafka_events WHERE topic=?", (topic,)
                ).fetchone()[0]
                rows.append({"Topic": topic, "Partitions": len(parts), "Events (SQLite)": ev_cnt,
                             "Purpose": name.replace("_", " ").title()})
            conn.close()
            _c.close()
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        except Exception as e:
            st.warning(f"Could not fetch live metadata: {e}")
    else:
        conn = get_db()
        rows = []
        for name, topic in TOPICS.items():
            ev_cnt = conn.execute("SELECT COUNT(*) FROM kafka_events WHERE topic=?", (topic,)).fetchone()[0]
            rows.append({"Topic": topic, "Partitions": "N/A (offline)", "Events (SQLite)": ev_cnt,
                         "Purpose": name.replace("_", " ").title()})
        conn.close()
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    st.subheader("Interactive: Which Partition Gets My Message?")
    st.markdown("Kafka uses `hash(key.encode()) % num_partitions` for keyed messages. Try it:")

    pc1, pc2, pc3 = st.columns(3)
    part_key = pc1.text_input("Message key (e.g. order ID, email)", value="ORD-12345", key="part_key")
    part_topic = pc2.selectbox("Topic", list(TOPICS.values()), key="part_topic")
    num_partitions = pc3.number_input("Partition count", min_value=1, max_value=32, value=1, key="part_count")

    if part_key.strip():
        predicted = hash(part_key.encode()) % num_partitions
        st.metric(
            f"Predicted partition for key `{part_key}`",
            predicted,
            help=f"Formula: hash('{part_key}'.encode()) % {num_partitions} = {predicted}"
        )
        st.code(f"hash('{part_key}'.encode()) % {num_partitions} = {predicted}", language="python")
        st.caption("Every message with this key will always land on partition " + str(predicted) +
                   " — guaranteeing order for this entity.")

    st.success("**Key Takeaway:** Partitions are Kafka's unit of parallelism. Ordering is only guaranteed *within* a single partition, not across partitions.")

    st.subheader("Quick Quiz")
    _quiz(1, 0,
          "You always send order updates with the same order ID as the message key. What's guaranteed?",
          ["All updates go to the same topic", "All updates for that order land in the same partition (ordered)",
           "All updates go to partition 0", "Nothing — Kafka ignores keys"],
          "All updates for that order land in the same partition (ordered)",
          "Kafka hashes the key consistently, so the same key always maps to the same partition, preserving per-entity ordering.")
    _quiz(1, 1,
          "A topic has 3 partitions and a consumer group has 5 consumers. How many consumers are idle?",
          ["0", "1", "2", "3"],
          "2",
          "Each partition is assigned to exactly one consumer. With 3 partitions and 5 consumers, 3 are active and 2 sit idle.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 2 — Producers
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[2]:
    st.info("**What you'll learn:** How producers send messages, what an acknowledgment contains, and how to control durability.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Producer Lifecycle")
        st.markdown("""
1. **Connect** to the broker (`bootstrap_servers`)
2. **Serialize** the message value (usually JSON → bytes)
3. **Send** — choose a topic and optionally a key
4. **Receive RecordMetadata** — the broker confirms with `partition` + `offset`

The partition + offset pair is a **permanent address** for that message.
You can share it, log it, or use it to replay the message later.
        """)
    with col_b:
        st.subheader("The `acks` Durability Setting")
        st.markdown("""
| `acks` | Meaning | Trade-off |
|---|---|---|
| `0` | Fire and forget — no confirmation | Fastest, but messages can be lost |
| `1` | Leader broker confirmed write | Good balance (default) |
| `all` | All in-sync replicas confirmed | Slowest, strongest durability |

This app uses the default (`acks=1`) — sufficient for a single-node dev cluster.
In production with replication, use `acks=all`.
        """)

    st.subheader("Producer Playground — Send a Real Message")
    st.markdown("Type any JSON payload, pick a topic, and publish it to Kafka. Watch the partition + offset come back.")

    pg_col1, pg_col2 = st.columns([1, 2])
    with pg_col1:
        pg_topic = st.selectbox("Topic", list(TOPICS.values()), key="pg_topic")
        pg_key = st.text_input("Message key (optional)", placeholder="e.g. customer email or order ID", key="pg_key")
        st.caption("Using a key routes this message to a consistent partition.")

    with pg_col2:
        pg_body = st.text_area("JSON Payload", value=st.session_state.learn_playground_json,
                               height=150, key="pg_body")

    btn_col1, btn_col2 = st.columns([1, 2])
    with btn_col1:
        if st.button("Validate JSON", key="pg_validate"):
            try:
                json.loads(pg_body)
                st.success("Valid JSON ✓")
            except json.JSONDecodeError as e:
                st.error(f"Invalid JSON: {e}")

    with btn_col2:
        if st.button("Send to Kafka →", type="primary", disabled=not kafka_ok, key="pg_send"):
            try:
                parsed = json.loads(pg_body)
            except json.JSONDecodeError as e:
                st.error(f"Fix the JSON first: {e}")
            else:
                try:
                    parsed["_source"] = "learn_module"
                    parsed["_timestamp"] = datetime.now().isoformat()
                    producer = KafkaProducer(
                        bootstrap_servers=BOOTSTRAP_SERVERS,
                        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                        key_serializer=lambda k: k.encode("utf-8") if k else None,
                    )
                    key_bytes = pg_key.strip() if pg_key.strip() else None
                    future = producer.send(pg_topic, value=parsed, key=key_bytes)
                    meta = future.get(timeout=10)
                    producer.flush()
                    producer.close()
                    st.session_state.learn_last_send_result = {
                        "topic": meta.topic, "partition": meta.partition, "offset": meta.offset,
                    }
                    st.session_state.learn_playground_json = pg_body
                    log_kafka_event(pg_topic, "learn.playground", json.dumps(parsed),
                                    meta.partition, meta.offset, "learn-module")
                    st.rerun()
                except KafkaConnectionError:
                    st.error("Lost connection to Kafka.")
                except Exception as e:
                    st.error(f"Send failed: {e}")

    if r := st.session_state.learn_last_send_result:
        st.success("Message delivered to Kafka!")
        r1, r2, r3 = st.columns(3)
        r1.metric("Topic", r["topic"])
        r2.metric("Partition", r["partition"])
        r3.metric("Offset", r["offset"])
        st.caption(
            f"Permanent address: **{r['topic']}** / partition **{r['partition']}** / offset **{r['offset']}**. "
            f"Try replaying it from offset {r['offset']} in Tab 4 (Consumers & Offsets)."
        )
        st.caption("This event also appears in the **Kafka Monitor** page (📡) in the event log.")

    st.success("**Key Takeaway:** A producer gets back a partition + offset — a permanent, replayable address for that message in Kafka's log.")

    st.subheader("Quick Quiz")
    _quiz(2, 0,
          "What does `acks=all` mean?",
          ["The message was sent to all topics", "All in-sync replica brokers confirmed the write",
           "All consumers acknowledged receipt", "The producer sent the message 'all the way'"],
          "All in-sync replica brokers confirmed the write",
          "`acks=all` means Kafka waited for all in-sync replicas to persist the message — strongest durability guarantee.")
    _quiz(2, 1,
          "You send two messages to the same topic without specifying a key. Are they guaranteed to land on the same partition?",
          ["Yes — same topic means same partition", "No — Kafka round-robins keyless messages across partitions",
           "Yes — partition 0 always", "Only if you use acks=all"],
          "No — Kafka round-robins keyless messages across partitions",
          "Without a key, Kafka distributes messages across partitions in round-robin fashion for load balancing.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 3 — Consumers & Offsets
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[3]:
    st.info("**What you'll learn:** How consumers pull messages, what committing an offset means, and why Kafka replay is possible.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Pull-based Consumption")
        st.markdown("""
Unlike push-based systems (e.g. webhooks), Kafka consumers **pull** messages at their own pace.

- The consumer controls its speed — no backpressure problems
- The broker never pushes to a consumer it can't reach
- Consumers can pause, restart, or rewind without telling the broker
        """)
    with col_b:
        st.subheader("Offsets as Bookmarks")
        st.markdown("""
Every consumer tracks its position using an **offset** — the index of the next message to read.

- **Committing** an offset tells Kafka: "I've successfully processed up to here"
- If a consumer crashes, it restarts from its **last committed offset** (not from the beginning)
- **Rewinding** — you can `seek()` to any old offset and reprocess past events
- Traditional queues delete messages after consumption — Kafka keeps them. That's the key difference.
        """)

    st.subheader("Consumer Replay — Read Any Offset")
    st.markdown("""
Below you can act as a consumer: pick a topic, choose a starting offset, and read real messages
from Kafka. This uses `group_id=None` so it won't interfere with the running services.
    """)

    rp_col1, rp_col2, rp_col3, rp_col4 = st.columns(4)
    rp_topic = rp_col1.selectbox("Topic", list(TOPICS.values()), key="rp_topic")
    rp_partition = rp_col2.number_input("Partition", min_value=0, value=0, key="rp_partition")
    rp_offset = rp_col3.number_input("Start at offset", min_value=0, value=0, key="rp_offset")
    rp_max = rp_col4.slider("Max messages", 1, 20, 5, key="rp_max")

    if st.button("Read from this offset →", disabled=not kafka_ok, type="primary", key="rp_read"):
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=3000,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                group_id=None,
            )
            tp = TopicPartition(rp_topic, int(rp_partition))
            consumer.assign([tp])
            consumer.seek(tp, int(rp_offset))
            messages = []
            for msg in consumer:
                messages.append({
                    "offset": msg.offset,
                    "partition": msg.partition,
                    "key": msg.key.decode("utf-8") if msg.key else None,
                    "value": msg.value,
                    "timestamp": datetime.fromtimestamp(msg.timestamp / 1000).isoformat() if msg.timestamp else None,
                })
                if len(messages) >= int(rp_max):
                    break
            consumer.close()
            st.session_state.learn_replay_results = messages
            if not messages:
                st.info(f"No messages found at offset {int(rp_offset)} on {rp_topic} partition {int(rp_partition)}. "
                        "Try offset 0, or publish a message first using Tab 3 (Producers).")
        except KafkaConnectionError:
            st.error("Lost connection to Kafka.")
        except Exception as e:
            st.error(f"Replay error: {e}")

    if st.session_state.learn_replay_results:
        st.markdown(f"**{len(st.session_state.learn_replay_results)} message(s) fetched:**")
        for msg in st.session_state.learn_replay_results:
            with st.expander(f"offset={msg['offset']}  partition={msg['partition']}  key={msg['key']}  ts={msg['timestamp']}"):
                st.json(msg["value"])

    with st.expander("How does this differ from a normal consumer?"):
        st.markdown("""
This replay consumer uses `group_id=None`, which means:
- It creates **no consumer group** and commits **no offsets**
- The running `order-service`, `payment-service`, etc. are completely unaffected
- You can rewind to offset 0 and read the entire topic history without disturbing production

In a real application, you might create a separate `analytics-service` consumer group that
replays all historical events to build a data warehouse — without touching the live services.
        """)

    st.success("**Key Takeaway:** Kafka keeps messages for a configurable retention period. Any consumer can rewind to any offset and reprocess history — this is impossible in traditional message queues.")

    st.subheader("Quick Quiz")
    _quiz(3, 0,
          "A consumer commits offset 5. What does this tell Kafka?",
          ["Delete messages 0–5", "I have successfully processed messages 0–5; if I restart, resume from 6",
           "Messages 0–5 are reserved for me", "Send me message 5 again"],
          "I have successfully processed messages 0–5; if I restart, resume from 6",
          "Committing an offset is a bookmark. On restart, Kafka delivers from the next uncommitted offset.")
    _quiz(3, 1,
          "Can two different consumer groups both independently read a topic from offset 0?",
          ["No — only one group can read a topic at a time", "Yes — each group maintains its own independent offset",
           "Only if the topic has multiple partitions", "Only if the producer allows it"],
          "Yes — each group maintains its own independent offset",
          "Consumer groups are completely independent. Adding a second group doesn't affect the first — both get every message.")
    _quiz(3, 2,
          "A consumer crashes at offset 50 without committing. Where does it resume when restarted?",
          ["Offset 0 (beginning)", "Offset 50", "Its last committed offset (before 50)", "Offset 51"],
          "Its last committed offset (before 50)",
          "Kafka restores the consumer to its last committed position. Uncommitted progress is lost, causing reprocessing from the last commit — this is at-least-once delivery.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 4 — Consumer Groups
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[4]:
    st.info("**What you'll learn:** How consumer groups share work, maintain independent offsets, and enable scaling.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("What is a Consumer Group?")
        st.markdown("""
A **consumer group** is a set of consumers that cooperate to consume a topic:

- Kafka assigns each partition to **exactly one consumer** in the group
- If consumers < partitions: some consumers handle multiple partitions
- If consumers > partitions: the extra consumers are **idle** (on standby)
- If a consumer in the group fails, Kafka **rebalances** — another consumer takes its partitions

**Different groups are completely independent** — they each get a full copy of every message,
with their own separate offset tracking.
        """)
    with col_b:
        st.subheader("This App's Consumer Groups")
        st.markdown("""
| Group ID | Topic Consumed | Service |
|---|---|---|
| `order-service` | `shop.orders` | Order Service |
| `payment-service` | `shop.payments` | Payment Service |
| `inventory-service` | `shop.inventory` | Inventory Service |
| `notification-service` | `shop.notifications` | Notification Service |

Each service is isolated — the Payment Service doesn't compete with the Order Service
even though they're both Kafka consumers.
        """)

    st.subheader("Partition Assignment Diagram")
    st.markdown("""
```mermaid
graph LR
  subgraph shop.orders topic
    P0[Partition 0]
  end
  subgraph order-service group
    C1[order-service consumer]
  end
  P0 --> C1

  subgraph shop.notifications topic
    N0[Partition 0]
  end
  subgraph notification-service group
    NS1[notification-service consumer]
  end
  subgraph analytics-service group
    AS1[analytics consumer hypothetical]
  end
  N0 --> NS1
  N0 --> AS1
```
""")
    st.caption("Two groups reading the same topic independently — notification-service and a hypothetical analytics-service both get every notification event.")

    st.subheader("Live Consumer Group Activity")
    conn = get_db()
    group_rows = conn.execute("""
        SELECT consumer_group, topic, COUNT(*) as events,
               MAX(offset_num) as max_offset,
               MAX(received_at) as last_seen
        FROM kafka_events
        WHERE consumer_group IS NOT NULL
        GROUP BY consumer_group, topic
        ORDER BY consumer_group, topic
    """).fetchall()
    conn.close()

    if group_rows:
        df = pd.DataFrame(group_rows, columns=["Consumer Group", "Topic", "Events Consumed", "Max Offset", "Last Seen"])
        st.dataframe(df, use_container_width=True, hide_index=True)
    else:
        st.info("No consumer group activity yet. Place an order in the Shop to generate events.")

    with st.expander("How to add a new consumer group without changing existing code"):
        st.markdown("""
Say you want to build a **fraud-detection** service that reads every payment event.

```python
consumer = KafkaConsumer(
    'shop.payments',
    bootstrap_servers=['localhost:9092'],
    group_id='fraud-detection',   # new group — completely independent
    auto_offset_reset='earliest',  # start from the beginning of history!
)
for msg in consumer:
    check_for_fraud(msg.value)
```

**Nothing else changes.** The Payment Service, Inventory Service, and Notification Service
are completely unaffected. The fraud-detection group gets its own copy of every payment event,
including all historical ones (because `auto_offset_reset='earliest'`).
        """)

    st.success("**Key Takeaway:** Adding a new consumer group never affects existing groups. Scale reading independently per use case — analytics, fraud detection, auditing — without touching production services.")

    st.subheader("Quick Quiz")
    _quiz(4, 0,
          "A topic has 4 partitions. A consumer group has 6 consumers. How many consumers actively receive messages?",
          ["6", "4", "2", "1"],
          "4",
          "Each partition is assigned to exactly one consumer. With 4 partitions, only 4 consumers are active. The other 2 are idle standby.")
    _quiz(4, 1,
          "The payment-service group is at offset 20. The order-service group is at offset 15. payment-service restarts. Where does it resume?",
          ["Offset 0", "Offset 15 (matching order-service)", "Offset 20 (its own last commit)", "Offset 21"],
          "Offset 20 (its own last commit)",
          "Consumer groups track offsets independently. payment-service resumes from its own last committed offset, not from any other group's position.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 5 — Fan-out Pattern
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[5]:
    st.info("**What you'll learn:** How a single event triggers multiple independent downstream services via Kafka's fan-out pattern.")

    st.subheader("What is Fan-out?")
    st.markdown("""
**Fan-out** means one producer event is consumed by **multiple independent consumer groups**, each doing different work.

In this app, the Payment Service reads a payment event and publishes to **two** topics simultaneously:
- `shop.inventory` → triggers stock deduction
- `shop.notifications` → triggers customer email

Neither the Inventory Service nor the Notification Service knows about each other.
    """)

    st.subheader("Fan-out Architecture")
    st.markdown("""
```mermaid
flowchart TD
    A[shop.payments topic] -->|consumed by| B[Payment Service]
    B -->|produces to| C[shop.inventory topic]
    B -->|produces to| D[shop.notifications topic]
    C -->|consumed by| E[Inventory Service\ngroup: inventory-service]
    D -->|consumed by| F[Notification Service\ngroup: notification-service]
    style B fill:#ffeb3b,stroke:#f57f17
    style C fill:#a5d6a7,stroke:#2e7d32
    style D fill:#90caf9,stroke:#1565c0
    style E fill:#a5d6a7,stroke:#2e7d32
    style F fill:#90caf9,stroke:#1565c0
```
""")

    st.subheader("The Code Behind Fan-out")
    st.markdown("This is the actual fan-out in `services/payment_service.py`:")
    st.code("""
# Payment Service — after a successful payment:

# Fan-out #1: tell Inventory Service to deduct stock
producer.send('shop.inventory', value=inventory_event)

# Fan-out #2: tell Notification Service to email the customer
producer.send('shop.notifications', value=notification_event)

producer.flush()
# Both messages are now in Kafka — sent in parallel.
# Payment Service does NOT wait for either service to process them.
    """, language="python")
    st.caption("The Payment Service doesn't import, call, or know about the Inventory or Notification services.")

    st.subheader("Live Fan-out Metrics")
    conn = get_db()
    pay_in = conn.execute("SELECT COUNT(*) FROM kafka_events WHERE topic='shop.payments'").fetchone()[0]
    inv_out = conn.execute("SELECT COUNT(*) FROM kafka_events WHERE topic='shop.inventory'").fetchone()[0]
    notif_out = conn.execute("SELECT COUNT(*) FROM kafka_events WHERE topic='shop.notifications'").fetchone()[0]
    conn.close()

    fc1, fc2, fc3 = st.columns(3)
    fc1.metric("shop.payments (in)", pay_in, help="Events consumed by Payment Service")
    fc2.metric("shop.inventory (out)", inv_out, help="Events produced to Inventory Service")
    fc3.metric("shop.notifications (out)", notif_out, help="Events produced to Notification Service")

    if pay_in > 0:
        ratio = (inv_out + notif_out) / pay_in
        st.caption(f"Fan-out ratio: 1 payment → {ratio:.1f} downstream events on average (expected: ~1.8, since failed payments only notify, not inventory)")

    with st.expander("Why fan-out via Kafka beats REST fan-out"):
        st.markdown("""
**REST approach (direct calls):**
```python
# Payment Service would have to:
requests.post('http://inventory-service/deduct', json=inventory_event)
requests.post('http://notification-service/send', json=notification_event)
# Problems: tight coupling, both services must be up, slow (serial calls)
```

**Kafka fan-out:**
```python
producer.send('shop.inventory', value=inventory_event)
producer.send('shop.notifications', value=notification_event)
# Both async, both stored — neither service needs to be up right now
# Add a 3rd subscriber (fraud detection) without touching this code
```
        """)

    st.success("**Key Takeaway:** Fan-out via Kafka means the Payment Service never needs to know how many downstream consumers exist. Add or remove services without touching the publisher.")

    st.subheader("Quick Quiz")
    _quiz(5, 0,
          "You want to add a fraud-detection service that reads every payment event. What changes in Payment Service code?",
          ["Add a new producer.send() call", "Register the fraud service in payment_service.py",
           "Nothing — just create a new consumer group", "Add the fraud service to kafka_config.py"],
          "Nothing — just create a new consumer group",
          "Fan-out means new consumers subscribe independently. Payment Service code is untouched — it just keeps producing to shop.payments.")
    _quiz(5, 1,
          "If the Inventory Service is slow and falls behind, does this delay the Notification Service?",
          ["Yes — they share the same consumer group", "Yes — Kafka waits for all consumers",
           "No — they consume independently from separate consumer groups", "Only if they read the same partition"],
          "No — they consume independently from separate consumer groups",
          "Independent consumer groups maintain their own offsets and processing pace. A slow consumer in one group has zero effect on other groups.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 6 — Event Chain / Saga Pattern
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[6]:
    st.info("**What you'll learn:** How distributed transactions flow across multiple services as an event chain, and how to trace a single order through the entire system.")

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("The Saga Pattern")
        st.markdown("""
In a traditional monolith, one database transaction can span multiple tables atomically.
In a distributed system, you can't have a single transaction across multiple services.

The **Saga pattern** solves this with a chain of local transactions:
1. Each service does its work and publishes an event
2. The next service consumes that event and does its work
3. If any step fails, a **compensating event** is published to undo prior steps

This app implements a simplified saga (without full compensation on failure).
        """)
    with col_b:
        st.subheader("Event Chain in This App")
        st.markdown("""
```
Shop UI
  → [shop.orders] (Kafka)
    → Order Service (updates status: processing)
      → [shop.payments] (Kafka)
        → Payment Service (90% success)
          ├→ [shop.inventory] → Inventory Service
          └→ [shop.notifications] → Notification Service
```

Each arrow is an **event** in Kafka. Each service only knows about its
input topic and its output topic — nothing else.
        """)

    st.subheader("Sequence Diagram")
    st.markdown("""
```mermaid
sequenceDiagram
    participant UI as Shop UI
    participant T1 as shop.orders
    participant OS as Order Service
    participant T2 as shop.payments
    participant PS as Payment Service
    participant T3 as shop.inventory
    participant T4 as shop.notifications

    UI->>T1: order.placed {order_id, items, total}
    T1->>OS: (consumes)
    OS->>T2: payment.requested {payment_id, amount}
    T2->>PS: (consumes)
    PS->>T3: inventory.deduct {items}
    PS->>T4: notification.send {customer, status}
```
""")

    st.subheader("Order Tracer — Follow One Order Through the Chain")
    st.markdown("Pick a real order and see every Kafka event it triggered, in chronological order:")

    conn = get_db()
    recent_orders = conn.execute(
        "SELECT id, customer_name, status, created_at FROM orders ORDER BY created_at DESC LIMIT 20"
    ).fetchall()
    conn.close()

    if recent_orders:
        order_options = {f"{r['id']} — {r['customer_name']} ({r['status']})": r['id'] for r in recent_orders}
        chosen_label = st.selectbox("Pick a recent order:", list(order_options.keys()), key="trace_select")
        trace_order_id = order_options[chosen_label]
    else:
        trace_order_id = st.text_input("Order ID (place an order in the Shop first):", key="trace_manual")

    if st.button("Trace this order →", type="primary", key="trace_btn") and trace_order_id:
        conn = get_db()
        events = conn.execute(
            "SELECT * FROM kafka_events WHERE payload LIKE ? ORDER BY received_at",
            (f"%{trace_order_id}%",)
        ).fetchall()
        order_row = conn.execute("SELECT * FROM orders WHERE id=?", (trace_order_id,)).fetchone()
        payment_row = conn.execute("SELECT * FROM payments WHERE order_id=?", (trace_order_id,)).fetchone()
        conn.close()
        st.session_state.learn_trace_results = (list(events), dict(order_row) if order_row else None,
                                                 dict(payment_row) if payment_row else None)

    if st.session_state.learn_trace_results:
        events, order_row, payment_row = st.session_state.learn_trace_results

        if order_row:
            oc1, oc2, oc3 = st.columns(3)
            oc1.metric("Order Status", order_row["status"])
            oc2.metric("Total", f"${order_row['total']:.2f}")
            if payment_row:
                oc3.metric("Payment", payment_row["status"])

        if events:
            st.markdown(f"**{len(events)} Kafka event(s) traced for this order:**")
            topic_colors = {
                "shop.orders": "🟡",
                "shop.payments": "🔵",
                "shop.inventory": "🟢",
                "shop.notifications": "🔔",
            }
            for i, ev in enumerate(events):
                icon = topic_colors.get(ev["topic"], "⚪")
                header = f"{icon} `{ev['event_type']}` on **{ev['topic']}** — partition={ev['partition']} offset={ev['offset_num']}"
                if ev.get("consumer_group"):
                    header += f" — consumed by `{ev['consumer_group']}`"
                with st.expander(header, expanded=(i == 0)):
                    st.caption(f"Received at: {ev['received_at']}")
                    try:
                        st.json(json.loads(ev["payload"]))
                    except Exception:
                        st.code(ev["payload"])
                if i < len(events) - 1:
                    st.markdown("&nbsp;&nbsp;&nbsp;&nbsp;↓", unsafe_allow_html=True)
        else:
            st.info("No Kafka events found for this order yet. Make sure the services are running (`python start_services.py`).")

    st.success("**Key Takeaway:** The Saga pattern gives you distributed coordination without a central transaction manager. Each service is autonomous; a failure at any step can trigger a compensating event (e.g., a refund).")

    st.subheader("Quick Quiz")
    _quiz(6, 0,
          "In the Saga pattern, what should happen if the Inventory Service fails after payment already succeeded?",
          ["The entire saga rolls back automatically", "A compensating event (e.g. payment.refund) is published",
           "The payment is retried", "Nothing — the error is logged and ignored"],
          "A compensating event (e.g. payment.refund) is published",
          "Sagas use compensating events instead of rollbacks. A refund event would undo the payment if inventory can't be fulfilled.")
    _quiz(6, 1,
          "Why is this app's event chain NOT a full Saga implementation?",
          ["It uses SQLite instead of a real database", "It has no compensating events if inventory deduction fails after payment",
           "Kafka doesn't support sagas", "It only has one partition"],
          "It has no compensating events if inventory deduction fails after payment",
          "A true Saga handles failure at every step with compensating actions. This app is simplified — it doesn't refund if inventory fails after payment succeeds.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 7 — Delivery Guarantees
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[7]:
    st.info("**What you'll learn:** Kafka's three delivery guarantee modes and how to write idempotent consumers.")

    st.subheader("Three Delivery Guarantees")
    st.markdown("""
| | At-most-once | At-least-once | Exactly-once |
|---|---|---|---|
| Messages lost? | Possible | Never | Never |
| Duplicates possible? | Never | Yes (on retry) | Never |
| Performance | Highest | High | Lower |
| Kafka default? | No | **Yes** | Opt-in only |
| Best for | Metrics, logs (loss OK) | **Most applications** | Financial transactions |
    """)

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Why Duplicates Happen")
        st.markdown("""
**Scenario**: Producer sends a message. Kafka stores it and sends an ACK. But the network drops
the ACK before it reaches the producer.

The producer doesn't know if the message arrived — so it **retries**. Kafka receives the same
message again and stores it at a new offset. Now there are two copies.

This is **at-least-once** — the message is guaranteed to arrive, but might arrive more than once.
        """)
    with col_b:
        st.subheader("The Solution: Idempotent Consumers")
        st.markdown("""
Design your consumer so that processing the same message twice has the same effect as once.

**Techniques:**
- `INSERT OR IGNORE` — skip if already exists
- Check-before-insert — query before writing
- Store processed message IDs in a seen-set
- Use Kafka transactions (`enable.idempotence=True`) for exactly-once

This app uses `INSERT OR IGNORE` in the Order Service for payments.
        """)

    st.subheader("Interactive: Simulate an ACK Timeout")

    dg_col1, dg_col2 = st.columns([1, 2])
    with dg_col1:
        simulate_retry = st.toggle("Simulate ACK timeout (producer retries)", key="alod_toggle")
        if st.button("Run scenario", key="alod_run"):
            st.session_state.learn_alod_retry_count += 1

    if st.session_state.learn_alod_retry_count > 0:
        with dg_col2:
            if simulate_retry:
                scenario_rows = [
                    {"Attempt": 1, "Offset Assigned": 100, "Producer Status": "Sent", "ACK Received": "TIMEOUT ✗"},
                    {"Attempt": 2, "Offset Assigned": 101, "Producer Status": "Resent (retry)", "ACK Received": "OK ✓"},
                ]
                st.dataframe(pd.DataFrame(scenario_rows), hide_index=True, use_container_width=True)
                st.warning("""
Consumer receives the **same message twice** — at offset 100 and offset 101.

Without idempotency protection, this could:
- Charge a customer twice
- Deduct inventory twice
- Send a duplicate email

**Fix:** Use `INSERT OR IGNORE` or check if the order was already processed.
                """)
            else:
                scenario_rows = [
                    {"Attempt": 1, "Offset Assigned": 100, "Producer Status": "Sent", "ACK Received": "OK ✓"},
                ]
                st.dataframe(pd.DataFrame(scenario_rows), hide_index=True, use_container_width=True)
                st.success("Single delivery. No duplication. Happy path.")

    st.subheader("Idempotency in This App")
    st.markdown("The Order Service guards against duplicate payment records with `INSERT OR IGNORE`:")
    st.code("""
# services/order_service.py — line ~53
conn.execute(
    "INSERT OR IGNORE INTO payments (id, order_id, amount, status, method) VALUES (?,?,?,?,?)",
    (payment_event['payment_id'], order['order_id'], order['total'], 'pending', 'credit_card')
)
# If this order was already processed (duplicate event), the INSERT is silently skipped.
# The payment record created on the first delivery is preserved unchanged.
    """, language="python")

    st.success("**Key Takeaway:** At-least-once is Kafka's practical default. Design consumers to be idempotent — check before write, use INSERT OR IGNORE, or store processed IDs — and duplicates become harmless.")

    st.subheader("Quick Quiz")
    _quiz(7, 0,
          "A producer sends a message. Kafka stores it and sends an ACK, but the ACK is lost in transit. What does the producer do?",
          ["Nothing — the message was stored, so it's fine", "Retries, potentially creating a duplicate",
           "Requests the broker delete the message and resend", "Switches to exactly-once mode automatically"],
          "Retries, potentially creating a duplicate",
          "The producer can't distinguish 'ACK lost' from 'message lost', so it retries. This is why at-least-once can produce duplicates.")
    _quiz(7, 1,
          "How does this app prevent duplicate payment records when a message is processed twice?",
          ["It uses Kafka transactions", "It checks a seen-set in memory",
           "INSERT OR IGNORE skips the insert if the payment ID already exists",
           "It deletes the duplicate from Kafka"],
          "INSERT OR IGNORE skips the insert if the payment ID already exists",
          "INSERT OR IGNORE is a simple, effective idempotency guard — the second processing attempt finds the row already exists and does nothing.")
    _quiz(7, 2,
          "Which Kafka feature enables exactly-once delivery?",
          ["consumer_timeout_ms", "enable.idempotence=True combined with transactions",
           "acks=0", "group_id=None"],
          "enable.idempotence=True combined with transactions",
          "Exactly-once in Kafka requires idempotent producers (enable.idempotence=True) plus transactional APIs to atomically produce and commit offsets.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 8 — Kafka vs Traditional Queues
# ═══════════════════════════════════════════════════════════════════════════════
with tabs[8]:
    st.info("**What you'll learn:** When to choose Kafka vs RabbitMQ vs REST, and why the right tool depends on your requirements.")

    st.subheader("Comparison: REST vs Message Queue vs Kafka")
    st.markdown("""
| Feature | REST (HTTP) | RabbitMQ / SQS | Apache Kafka |
|---|---|---|---|
| Message retention | None | Until consumed (then deleted) | Days/weeks (configurable) |
| Replay old messages | No | No | Yes — seek to any offset |
| Throughput | Low–Medium | Medium | Very high (millions/sec) |
| Consumer model | Pull per request | Push (queue) | Pull (consumers control pace) |
| Ordering guarantee | None | Per-queue | Per-partition |
| Multiple consumers | Manual broadcast | Fan-out exchanges | Consumer groups (automatic) |
| Message persistence | No | Optional | Yes (disk-backed) |
| Best for | CRUD APIs, sync calls | Task queues, job workers | Event streams, audit logs, analytics |
    """)

    st.subheader("Choose the Right Tool — Scenario Picker")
    st.markdown("Pick a real-world scenario to see which technology fits best:")

    _scenarios = {
        "Send a password reset email after sign-up": (
            "RabbitMQ / SQS",
            "Simple task queue. Low volume, fire-and-forget, no replay needed. Kafka is overkill here."
        ),
        "Process 10 million IoT sensor readings per minute": (
            "Apache Kafka",
            "High throughput is Kafka's superpower. Partitioned topics let you scale consumers linearly."
        ),
        "Coordinate 5 microservices in a checkout flow": (
            "Apache Kafka",
            "Event sourcing + fan-out + replay for debugging failed transactions. Exactly the use case this app demonstrates."
        ),
        "Let 3 analyst teams replay last month's transaction history": (
            "Apache Kafka",
            "Message retention + offset replay is unique to Kafka. Traditional queues delete messages after consumption."
        ),
        "Simple CRUD for a to-do list app (one user, one service)": (
            "REST (HTTP)",
            "Synchronous request-response is simpler and faster here. No async, no broker overhead needed."
        ),
        "Audit log that must never lose a record, even if the audit service is down": (
            "Apache Kafka",
            "Kafka stores messages durably on disk for days. Messages survive a downed consumer and are delivered when it recovers."
        ),
    }

    scenario = st.radio("Scenario:", list(_scenarios.keys()), key="scenario_pick")
    rec, reason = _scenarios[scenario]

    color = "success" if "Kafka" in rec else ("info" if "REST" in rec else "warning")
    getattr(st, color)(f"**Recommended: {rec}**\n\n{reason}")

    with st.expander("When NOT to use Kafka"):
        st.markdown("""
- **Simple apps** with one service and low traffic — REST is simpler and has no infrastructure overhead
- **Request-response patterns** where the caller needs an immediate answer (Kafka is async)
- **Short-lived tasks** (password resets, email sending) where you don't need retention or replay
- **Very small teams** who would spend more time operating Kafka than building features

A good rule of thumb: if you can answer "do I need replay, retention, or fan-out?" with yes,
Kafka is worth the operational cost. Otherwise, start simpler.
        """)

    with st.expander("Kafka vs RabbitMQ — the key difference"):
        st.markdown("""
Both are message brokers, but with a fundamental design difference:

**RabbitMQ (and SQS, ActiveMQ):**
- Messages are **deleted after consumption** — queues are transient
- Great for task distribution (give each worker one job)
- No replay, no consumer groups, no retention

**Apache Kafka:**
- Messages are **retained** (default 7 days) — the log is durable
- Multiple consumer groups can read the same topic independently
- Replay is built-in — seek to any offset
- Designed for high-throughput streams, not individual tasks

**Analogy:** RabbitMQ is a task board (sticky notes removed when done). Kafka is an append-only journal (all entries preserved, anyone can read any page).
        """)

    st.success("**Key Takeaway:** Use Kafka when you need retention, replay, high throughput, or fan-out to multiple independent consumers. Use a simple queue for task distribution. Use REST for synchronous request-response.")

    st.subheader("Quick Quiz")
    _quiz(8, 0,
          "Which system lets you replay events from 3 days ago?",
          ["REST", "RabbitMQ", "Apache Kafka", "SQS"],
          "Apache Kafka",
          "Kafka retains messages on disk for a configurable period (default 7 days). All other options delete messages after consumption.")
    _quiz(8, 1,
          "Your team needs to process 50 orders per day with a single service. Best choice?",
          ["Apache Kafka", "REST or a simple queue — Kafka is overkill",
           "You need at least 3 partitions", "Kafka with exactly-once delivery"],
          "REST or a simple queue — Kafka is overkill",
          "50 orders/day is trivially low volume. The operational cost of running Kafka (Docker, config, monitoring) outweighs the benefits at this scale.")

st.divider()
st.caption("Complete all 9 modules and answer the quizzes to track your progress in the sidebar. Happy learning!")
