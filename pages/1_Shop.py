import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import json
import uuid
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaConnectionError
from database import get_db, init_db, log_kafka_event
from kafka_config import BOOTSTRAP_SERVERS, TOPICS

st.set_page_config(page_title="Shop", page_icon="🛒", layout="wide")
init_db()

st.markdown("""
<style>
.product-card {
    border: 1px solid #e2e8f0; border-radius: 12px;
    padding: 20px; height: 100%; transition: box-shadow 0.2s;
    background: #ffffff;
}
.product-emoji { font-size: 48px; margin-bottom: 8px; }
.product-name  { font-size: 15px; font-weight: 700; color: #0f172a; margin: 4px 0; }
.product-desc  { font-size: 12px; color: #64748b; margin: 4px 0 8px; min-height: 32px; }
.product-price { font-size: 22px; font-weight: 800; color: #0f172a; }
.badge {
    display: inline-block; padding: 2px 8px; border-radius: 20px;
    font-size: 10px; font-weight: 800; letter-spacing: 0.6px;
}
.badge-HOT      { background:#fee2e2; color:#dc2626; }
.badge-NEW      { background:#dbeafe; color:#1d4ed8; }
.badge-POPULAR  { background:#fef3c7; color:#d97706; }
.badge-SALE     { background:#dcfce7; color:#16a34a; }
.stars          { color: #f59e0b; font-size: 13px; }
.stock-ok       { color: #16a34a; font-size: 12px; font-weight: 600; }
.stock-low      { color: #d97706; font-size: 12px; font-weight: 600; }
.stock-out      { color: #dc2626; font-size: 12px; font-weight: 600; }
.cart-item {
    display: flex; align-items: center; justify-content: space-between;
    padding: 10px 0; border-bottom: 1px solid #f1f5f9;
}
.cart-total {
    background: #f8fafc; border-radius: 8px; padding: 14px;
    margin: 12px 0; text-align: right;
}
.section-pill {
    display: inline-block; padding: 5px 16px; border-radius: 20px;
    font-size: 13px; font-weight: 600; cursor: pointer;
    border: 1.5px solid #e2e8f0; background: #fff; color: #475569;
    margin-right: 6px;
}
.section-pill-active {
    background: #0f172a; color: #fff; border-color: #0f172a;
}
</style>
""", unsafe_allow_html=True)

# ── Session state ─────────────────────────────────────────────────────────────
if 'cart' not in st.session_state:
    st.session_state.cart = {}
if 'shop_category' not in st.session_state:
    st.session_state.shop_category = 'All'
if 'shop_search' not in st.session_state:
    st.session_state.shop_search = ''

# ── Load products ─────────────────────────────────────────────────────────────
conn = get_db()
products = conn.execute(
    "SELECT p.*, i.stock FROM products p JOIN inventory i ON p.id=i.product_id ORDER BY p.category, p.name"
).fetchall()
conn.close()

categories = ['All'] + sorted({p['category'] for p in products if p['category']})
cart_count = sum(v['quantity'] for v in st.session_state.cart.values())

# ── Page header ───────────────────────────────────────────────────────────────
hdr, cart_btn_col = st.columns([5, 1])
with hdr:
    st.markdown(
        '<div style="font-size:26px;font-weight:800;color:#0f172a">🛒 Shop</div>'
        '<div style="color:#64748b;font-size:13px">Browse products and place orders via Kafka</div>',
        unsafe_allow_html=True
    )
with cart_btn_col:
    st.markdown(f'<div style="text-align:right;padding-top:4px">', unsafe_allow_html=True)
    if st.button(f"🛒 Cart ({cart_count})", type="secondary", use_container_width=True):
        st.session_state.show_cart = not st.session_state.get('show_cart', False)

# ── Search + filter bar ───────────────────────────────────────────────────────
f1, f2 = st.columns([2, 3])
with f1:
    search = st.text_input("🔍 Search products", value=st.session_state.shop_search,
                           placeholder="e.g. keyboard, laptop...", label_visibility="collapsed", key="search_input")
    st.session_state.shop_search = search

with f2:
    cols_cat = st.columns(len(categories))
    for i, cat in enumerate(categories):
        with cols_cat[i]:
            active = 'section-pill-active' if st.session_state.shop_category == cat else ''
            if st.button(cat, key=f"cat_{cat}", use_container_width=True,
                         type="primary" if st.session_state.shop_category == cat else "secondary"):
                st.session_state.shop_category = cat
                st.rerun()

st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)

# ── Filter products ───────────────────────────────────────────────────────────
def _matches(p):
    if st.session_state.shop_category != 'All' and p['category'] != st.session_state.shop_category:
        return False
    q = st.session_state.shop_search.lower().strip()
    if q and q not in p['name'].lower() and q not in (p['description'] or '').lower():
        return False
    return True

visible = [p for p in products if _matches(p)]

def _stars(rating):
    full = int(rating)
    half = 1 if rating - full >= 0.5 else 0
    return '★' * full + ('½' if half else '') + '☆' * (5 - full - half)

# ── Cart sidebar ──────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### 🛒 Your Cart")
    if not st.session_state.cart:
        st.markdown('<div style="color:#94a3b8;font-size:13px;padding:8px 0">Your cart is empty.</div>',
                    unsafe_allow_html=True)
    else:
        cart_total = 0
        to_remove = []
        for pid, item in st.session_state.cart.items():
            subtotal = item['price'] * item['quantity']
            cart_total += subtotal
            c1, c2 = st.columns([4, 1])
            c1.markdown(
                f"**{item['emoji']} {item['name']}**  \n"
                f"<span style='color:#64748b;font-size:12px'>${item['price']:.2f} × {item['quantity']} = <b>${subtotal:.2f}</b></span>",
                unsafe_allow_html=True
            )
            if c2.button("✕", key=f"rm_{pid}", help="Remove"):
                to_remove.append(pid)

        for pid in to_remove:
            del st.session_state.cart[pid]
        if to_remove:
            st.rerun()

        st.markdown(
            f'<div class="cart-total"><span style="color:#64748b;font-size:13px">Subtotal</span>'
            f'<br><b style="font-size:22px;color:#0f172a">${cart_total:.2f}</b></div>',
            unsafe_allow_html=True
        )
        if st.button("🗑️ Clear Cart", use_container_width=True):
            st.session_state.cart = {}
            st.rerun()

        st.divider()

        # ── Checkout form ─────────────────────────────────────────────────────
        st.markdown("### 📋 Checkout")
        with st.form("order_form", clear_on_submit=True):
            customer_name = st.text_input("Full Name *", placeholder="Jane Smith")
            customer_email = st.text_input("Email *", placeholder="jane@example.com")
            shipping_address = st.text_area("Shipping Address *", placeholder="123 Main St, City, ZIP", height=80)
            payment_method = st.selectbox(
                "Payment Method",
                ["credit_card", "debit_card", "paypal", "crypto"],
                format_func=lambda x: {
                    "credit_card": "💳 Credit Card",
                    "debit_card": "🏦 Debit Card",
                    "paypal": "🅿️ PayPal",
                    "crypto": "₿ Crypto",
                }.get(x, x)
            )
            submitted = st.form_submit_button("Place Order →", type="primary", use_container_width=True)

        if submitted:
            if not customer_name.strip() or not customer_email.strip() or not shipping_address.strip():
                st.error("Please fill in all required fields (*)")
            elif '@' not in customer_email:
                st.error("Please enter a valid email address.")
            else:
                order_id = f"ORD-{str(uuid.uuid4())[:8].upper()}"
                now = datetime.now().isoformat()
                total = sum(v['price'] * v['quantity'] for v in st.session_state.cart.values())

                conn = get_db()
                conn.execute(
                    "INSERT INTO orders (id, customer_name, customer_email, total, status, created_at, shipping_address, payment_method) VALUES (?,?,?,?,?,?,?,?)",
                    (order_id, customer_name.strip(), customer_email.strip(), total, 'pending', now, shipping_address.strip(), payment_method)
                )
                for pid, item in st.session_state.cart.items():
                    conn.execute(
                        "INSERT INTO order_items (order_id, product_id, product_name, quantity, unit_price) VALUES (?,?,?,?,?)",
                        (order_id, pid, item['name'], item['quantity'], item['price'])
                    )
                conn.commit()
                conn.close()

                order_event = {
                    'order_id': order_id,
                    'customer_name': customer_name.strip(),
                    'customer_email': customer_email.strip(),
                    'total': total,
                    'items': list(st.session_state.cart.values()),
                    'shipping_address': shipping_address.strip(),
                    'payment_method': payment_method,
                    'timestamp': now,
                }

                try:
                    with st.spinner("Publishing to Kafka..."):
                        producer = KafkaProducer(
                            bootstrap_servers=BOOTSTRAP_SERVERS,
                            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                        )
                        future = producer.send(TOPICS['orders'], value=order_event)
                        meta = future.get(timeout=10)
                        producer.flush()
                        producer.close()

                    log_kafka_event(
                        topic=TOPICS['orders'],
                        event_type='order.placed',
                        payload=json.dumps(order_event),
                        partition=meta.partition,
                        offset_num=meta.offset,
                    )

                    st.session_state.cart = {}
                    st.success(f"✅ Order **{order_id}** placed!")
                    st.markdown(
                        f'<div style="background:#f0fdf4;border:1px solid #bbf7d0;border-radius:8px;padding:12px;font-size:13px">'
                        f'<b>📨 Kafka Event Published</b><br>'
                        f'Topic: <code>{TOPICS["orders"]}</code> · Partition: <code>{meta.partition}</code> · Offset: <code>{meta.offset}</code><br>'
                        f'<span style="color:#64748b">Track your order in 📦 Orders</span>'
                        f'</div>',
                        unsafe_allow_html=True
                    )
                    st.rerun()
                except KafkaConnectionError:
                    st.error("⚠️ Kafka is not running. Start it with `docker-compose up -d`")
                except Exception as e:
                    st.error(f"Failed to publish to Kafka: {e}")

# ── Product grid ──────────────────────────────────────────────────────────────
if not visible:
    st.info("No products match your search. Try a different keyword or category.")
else:
    st.markdown(
        f'<div style="color:#64748b;font-size:13px;margin-bottom:12px">'
        f'Showing {len(visible)} product{"s" if len(visible) != 1 else ""}'
        + (f' in <b>{st.session_state.shop_category}</b>' if st.session_state.shop_category != 'All' else '')
        + '</div>',
        unsafe_allow_html=True
    )

    cols = st.columns(3)
    for idx, product in enumerate(visible):
        with cols[idx % 3]:
            stock = product['stock']
            rating = product['rating'] or 4.5
            badge = product['badge']

            # Badge + emoji row
            badge_html = (
                f'<span class="badge badge-{badge}">{badge}</span> '
                if badge else ''
            )
            stock_html = (
                f'<span class="stock-ok">✓ In stock ({stock})</span>' if stock > 10
                else f'<span class="stock-low">⚠ Low stock ({stock})</span>' if stock > 0
                else '<span class="stock-out">✕ Out of stock</span>'
            )

            with st.container(border=True):
                st.markdown(
                    f'<div style="display:flex;justify-content:space-between;align-items:flex-start">'
                    f'<span style="font-size:44px">{product["emoji"]}</span>'
                    f'<span>{badge_html}</span>'
                    f'</div>'
                    f'<div class="product-name">{product["name"]}</div>'
                    f'<div class="product-desc">{product["description"] or ""}</div>'
                    f'<div style="display:flex;justify-content:space-between;align-items:center;margin:8px 0">'
                    f'<span class="product-price">${product["price"]:.2f}</span>'
                    f'<span class="stars" title="{rating}/5">{_stars(rating)} <span style="color:#64748b;font-size:11px">{rating}</span></span>'
                    f'</div>'
                    f'<div style="margin-bottom:10px">{stock_html}</div>',
                    unsafe_allow_html=True
                )

                qty = st.number_input(
                    "Qty", min_value=1, max_value=max(1, stock), value=1,
                    key=f"qty_{product['id']}", label_visibility="collapsed",
                    disabled=stock == 0
                )
                if st.button(
                    "Add to Cart" if stock > 0 else "Out of Stock",
                    key=f"add_{product['id']}",
                    disabled=stock == 0,
                    use_container_width=True,
                    type="primary" if stock > 0 else "secondary",
                ):
                    pid = product['id']
                    if pid in st.session_state.cart:
                        st.session_state.cart[pid]['quantity'] += qty
                    else:
                        st.session_state.cart[pid] = {
                            'product_id': pid,
                            'name': product['name'],
                            'price': product['price'],
                            'emoji': product['emoji'],
                            'quantity': qty,
                        }
                    st.toast(f"Added {qty}× {product['name']} to cart!", icon="✅")
                    st.rerun()
