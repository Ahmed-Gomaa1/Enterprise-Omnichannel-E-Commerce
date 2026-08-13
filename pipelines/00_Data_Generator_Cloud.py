# ==============================================================================
# 1. INSTALL DEPENDENCIES PROGRAMMATICALLY (No magic commands)
# ==============================================================================
import subprocess
import sys

def install_packages():
    packages = ['psycopg2-binary', 'confluent-kafka', 'Faker']
    for package in packages:
        print(f"Installing {package}...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", package, "--quiet"])
    print("✅ All packages installed successfully!")

# Install packages before importing them
install_packages()

import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Producer
from faker import Faker

# ==========================================
# SECURE SECRET RETRIEVAL
# ==========================================
print("Fetching secrets from Databricks Secret Scope...")

DB_PASS = dbutils.secrets.get(scope="ecommerce-secrets", key="postgres-password")
EVENT_HUB_CONN_STR = dbutils.secrets.get(scope="ecommerce-secrets", key="event-hub-conn")

# Keep the non-sensitive configs as normal variables
DB_HOST = "pg-ecommerce-db-01.postgres.database.azure.com"
DB_NAME = "postgres"
DB_USER = "pgadmin"
EVENT_HUB_NAMESPACE = "evh-ecommerce-ns-01.servicebus.windows.net"
EVENT_HUB_NAME = "clickstream"

print("✅ Secrets loaded securely!")


# --- THROUGHPUT TUNING ---
BATCH_CUSTOMERS_PER_LOOP = 3
BATCH_ORDERS_PER_LOOP = 8
EVENTS_PER_LOOP = 30
SLEEP_INTERVAL_SECONDS = 0.5

# ==============================================================================
# 3. INITIALIZATION
# ==============================================================================
fake = Faker()
Faker.seed(42)

existing_customer_ids = []
existing_products = []
existing_orders = []

conf = {
    'bootstrap.servers': f'{EVENT_HUB_NAMESPACE}:9093',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': '$ConnectionString',
    'sasl.password': EVENT_HUB_CONN_STR,
    'queue.buffering.max.messages': 100000
}

producer = Producer(**conf)

CATEGORIES = {
    "Electronics": ["Apple", "Samsung", "Sony", "Logitech", "Dell", "Bose"],
    "Apparel": ["Nike", "Adidas", "Puma", "Zara", "Levis", "Uniqlo"],
    "Home & Kitchen": ["IKEA", "Dyson", "Nespresso", "Instant Pot", "KitchenAid"],
    "Beauty & Health": ["L'Oreal", "Sephora", "Estee Lauder", "Nivea", "Cerave"]
}

LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
PAYMENT_METHODS = ["Credit Card", "Apple Pay", "PayPal", "Cash on Delivery", "BNPL_Klarna"]
ORDER_SOURCES = ["iOS App", "Android App", "Desktop Web", "Mobile Web"]
UTM_SOURCES = ["google_ads", "instagram_influencer", "email_newsletter", "organic_search", "facebook_retargeting"]

# ==============================================================================
# 4. DATABASE SETUP (DDL)
# ==============================================================================
def setup_postgres():
    print(f"Connecting to PostgreSQL host: {DB_HOST}...")
    conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASS)
    cur = conn.cursor()
    
    print("Initializing Enterprise Database Schema...")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS customers (
            customer_id SERIAL PRIMARY KEY, full_name VARCHAR(255), email VARCHAR(255),
            phone_number VARCHAR(50), city VARCHAR(100), country VARCHAR(100),
            loyalty_tier VARCHAR(50), signup_channel VARCHAR(50), created_at TIMESTAMP, updated_at TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS products (
            product_id VARCHAR(50) PRIMARY KEY, product_name VARCHAR(255), category VARCHAR(100),
            brand VARCHAR(100), cost_price DECIMAL(10,2), unit_price DECIMAL(10,2),
            stock_quantity INT, created_at TIMESTAMP, updated_at TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS orders (
            order_id VARCHAR(50) PRIMARY KEY, customer_id INT REFERENCES customers(customer_id),
            order_status VARCHAR(50), order_source VARCHAR(50), subtotal_amount DECIMAL(10,2),
            discount_amount DECIMAL(10,2), tax_amount DECIMAL(10,2), shipping_cost DECIMAL(10,2),
            total_amount DECIMAL(10,2), shipping_city VARCHAR(100), created_at TIMESTAMP, updated_at TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS order_items (
            item_id SERIAL PRIMARY KEY, order_id VARCHAR(50) REFERENCES orders(order_id),
            product_id VARCHAR(50) REFERENCES products(product_id), quantity INT,
            unit_price DECIMAL(10,2), item_discount DECIMAL(10,2), subtotal DECIMAL(10,2), created_at TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS payments (
            payment_id VARCHAR(50) PRIMARY KEY, order_id VARCHAR(50) REFERENCES orders(order_id),
            customer_id INT REFERENCES customers(customer_id), payment_method VARCHAR(50),
            payment_status VARCHAR(50), transaction_reference VARCHAR(100),
            amount DECIMAL(10,2), payment_timestamp TIMESTAMP
        );
    """)
    conn.commit()
    
    cur.execute("SELECT COUNT(*) FROM products;")
    if cur.fetchone()[0] == 0:
        print("Seeding catalog with 50 rich enterprise products...")
        now = datetime.now(timezone.utc)
        for i in range(1, 51):
            category = random.choice(list(CATEGORIES.keys()))
            brand = random.choice(CATEGORIES[category])
            p_id = f"PROD-{1000 + i}"
            p_name = f"{brand} {category[:-1]} {fake.word().capitalize()}"
            unit_price = round(random.uniform(15.0, 1200.0), 2)
            cost_price = round(unit_price * random.uniform(0.5, 0.75), 2)
            stock = random.randint(50, 1000)
            
            cur.execute("""
                INSERT INTO products (product_id, product_name, category, brand, cost_price, unit_price, stock_quantity, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
            """, (p_id, p_name, category, brand, cost_price, unit_price, stock, now, now))
            existing_products.append({'id': p_id, 'price': unit_price})
        conn.commit()
    else:
        cur.execute("SELECT product_id, unit_price FROM products;")
        for row in cur.fetchall():
            existing_products.append({'id': row[0], 'price': float(row[1])})
            
    cur.execute("SELECT customer_id FROM customers;")
    existing_customer_ids.extend([row[0] for row in cur.fetchall()])

    print("✅ Database Schema & Product Catalog fully loaded!\n")
    return conn, cur

# ==============================================================================
# 5. BATCH GENERATION LOGIC
# ==============================================================================
def batch_generate_customers(cur, count):
    now = datetime.now(timezone.utc)
    new_ids = []
    for _ in range(count):
        if existing_customer_ids and random.random() < 0.10:
            cust_id = random.choice(existing_customer_ids)
            cur.execute("UPDATE customers SET city = %s, loyalty_tier = %s, updated_at = %s WHERE customer_id = %s;", 
                        (fake.city(), random.choice(LOYALTY_TIERS), now, cust_id))
            new_ids.append(cust_id)
        else:
            cur.execute("""
                INSERT INTO customers (full_name, email, phone_number, city, country, loyalty_tier, signup_channel, created_at, updated_at) 
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING customer_id;
            """, (fake.name(), fake.email(), fake.phone_number(), fake.city(), 
                  random.choice(["Egypt", "UAE", "Saudi Arabia", "USA", "Germany", "UK"]), 
                  random.choice(LOYALTY_TIERS), random.choice(["Google Organic", "Paid Social", "Referral", "Direct App"]), now, now))
            c_id = cur.fetchone()[0]
            existing_customer_ids.append(c_id)
            new_ids.append(c_id)
    return new_ids

def batch_generate_orders_and_payments(cur, count):
    now = datetime.now(timezone.utc)
    for _ in range(count):
        if existing_orders and random.random() < 0.20:
            order = random.choice(existing_orders)
            flow = {"Pending": "Processing", "Processing": "Shipped", "Shipped": "Delivered"}
            if order['status'] in flow:
                new_status = flow[order['status']]
                cur.execute("UPDATE orders SET order_status = %s, updated_at = %s WHERE order_id = %s;", (new_status, now, order['id']))
                order['status'] = new_status
                if new_status == "Delivered":
                    cur.execute("UPDATE payments SET payment_status = 'Completed' WHERE order_id = %s;", (order['id'],))
            continue

        if not existing_customer_ids: continue
            
        cust_id = random.choice(existing_customer_ids)
        order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
        status = "Pending"
        source = random.choice(ORDER_SOURCES)
        
        item_count = random.randint(1, 5)
        selected_prods = random.sample(existing_products, item_count)
        subtotal = 0.0
        items_payload = []
        
        for prod in selected_prods:
            qty = random.randint(1, 4)
            u_price = prod['price']
            item_disc = round(u_price * random.choice([0.0, 0.05, 0.10]), 2)
            item_sub = round((u_price - item_disc) * qty, 2)
            subtotal += item_sub
            items_payload.append((order_id, prod['id'], qty, u_price, item_disc, item_sub, now))
            
        discount = round(subtotal * random.choice([0.0, 0.05, 0.15]), 2)
        tax = round((subtotal - discount) * 0.14, 2)
        shipping = random.choice([0.0, 15.0, 25.0])
        total = round(subtotal - discount + tax + shipping, 2)
        
        cur.execute("""
            INSERT INTO orders (order_id, customer_id, order_status, order_source, subtotal_amount, discount_amount, tax_amount, shipping_cost, total_amount, shipping_city, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
        """, (order_id, cust_id, status, source, subtotal, discount, tax, shipping, total, fake.city(), now, now))
        
        for item in items_payload:
            cur.execute("INSERT INTO order_items (order_id, product_id, quantity, unit_price, item_discount, subtotal, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s);", item)
            
        pay_id = f"PAY-{uuid.uuid4().hex[:8].upper()}"
        cur.execute("""
            INSERT INTO payments (payment_id, order_id, customer_id, payment_method, payment_status, transaction_reference, amount, payment_timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
        """, (pay_id, order_id, cust_id, random.choice(PAYMENT_METHODS), 
              random.choices(["Completed", "Authorized", "Failed"], weights=[80, 15, 5])[0], 
              f"TXN-{uuid.uuid4().hex[:12].upper()}", total, now))
        
        existing_orders.append({'id': order_id, 'status': status, 'cust_id': cust_id})

def batch_generate_clickstream(count):
    funnel = ['page_view', 'search', 'view_category', 'view_item', 'add_to_cart', 'remove_from_cart', 'apply_coupon', 'checkout_start', 'payment_info_submitted', 'purchase']
    weights = [25, 20, 18, 15, 8, 3, 4, 3, 2, 2]
    now = datetime.now(timezone.utc)
    
    for _ in range(count):
        cust_id = random.choice(existing_customer_ids) if existing_customer_ids else random.randint(1, 10)
        event = random.choices(funnel, weights=weights)[0]
        prod = random.choice(existing_products) if existing_products else {'id': 'PROD-1001'}
        
        event_time = (now - timedelta(minutes=random.randint(15, 120))).isoformat() if random.random() < 0.05 else now.isoformat()
        event_id = "DUP-KEY-EVENT-9999" if random.random() < 0.05 else str(uuid.uuid4())

        payload = {
            "event_id": event_id, "customer_id": cust_id, "session_id": f"sess-{uuid.uuid4().hex[:8]}",
            "event_type": event, "product_id": prod['id'] if event in ['view_item', 'add_to_cart', 'remove_from_cart'] else None,
            "search_term": random.choice(['smart watch', 'wireless earbuds', 'running shoes', 'espresso machine', 'leather bag']) if event == 'search' else None,
            "attribution": {"utm_source": random.choice(UTM_SOURCES), "utm_medium": random.choice(["cpc", "social", "email", "organic"]), "utm_campaign": f"campaign_{random.randint(100, 105)}"},
            "device": {"platform": random.choice(ORDER_SOURCES), "os_version": f"v{random.randint(12, 17)}.0", "ip_address": fake.ipv4(), "user_agent": fake.user_agent()},
            "location": {"country": random.choice(["Egypt", "UAE", "Saudi Arabia", "USA", "Germany"]), "lat": float(fake.latitude()), "lon": float(fake.longitude())},
            "event_timestamp": event_time
        }
        producer.produce(EVENT_HUB_NAME, json.dumps(payload).encode('utf-8'))
    producer.poll(0)

# ==============================================================================
# 6. MAIN EXECUTION LOOP
# ==============================================================================
def main():
    conn, cur = setup_postgres()
    print("-------------------------------------------------------------------")
    print("🚀 ENTERPRISE DATA GENERATOR ACTIVE (Serverless Mode)")
    print(f"   Generating ~{EVENTS_PER_LOOP * 120} clickstream events & ~{BATCH_ORDERS_PER_LOOP * 120} DB ops / minute!")
    print("   Click the 'Cancel' (⏹) button at the top right to stop gracefully.")
    print("-------------------------------------------------------------------\n")
    
    cycle = 1
    try:
        while True:
            batch_generate_customers(cur, BATCH_CUSTOMERS_PER_LOOP)
            batch_generate_orders_and_payments(cur, BATCH_ORDERS_PER_LOOP)
            conn.commit()
            batch_generate_clickstream(EVENTS_PER_LOOP)
            producer.flush()
            
            print(f"[Cycle {cycle:04d}] Inserted {BATCH_CUSTOMERS_PER_LOOP} Custs, {BATCH_ORDERS_PER_LOOP} Orders/Payments | Streamed {EVENTS_PER_LOOP} Events")
            cycle += 1
            time.sleep(SLEEP_INTERVAL_SECONDS)
            
    except KeyboardInterrupt:
        print("\nStopping Data Generator cleanly...")
    finally:
        cur.close()
        conn.close()
        producer.flush()
        print("✅ Generator stopped gracefully.")

if __name__ == "__main__":
    main()