#!/usr/bin/env python3
"""
Generate realistic retail sample data for the Data Lakehouse Demo.

Produces:
  - sample-data/postgres/02_seed.sql  (regions, stores, categories, products, customers)
  - sample-data/postgres/03_orders.sql (orders + order_items — large)
  - sample-data/lake/bronze/clickstream/*.csv
  - sample-data/lake/bronze/inventory/*.csv

Usage:
  python scripts/generate_sample_data.py
  python scripts/generate_sample_data.py --orders 5000 --days 90
"""

from __future__ import annotations

import argparse
import csv
import random
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PG_DIR = ROOT / "sample-data" / "postgres"
CLICK_DIR = ROOT / "sample-data" / "lake" / "bronze" / "clickstream"
INV_DIR = ROOT / "sample-data" / "lake" / "bronze" / "inventory"

random.seed(42)

REGIONS = [
    ("WEST", "Western US", "USA"),
    ("EAST", "Eastern US", "USA"),
    ("CENT", "Central US", "USA"),
    ("SOUT", "Southern US", "USA"),
]

STORES = [
    ("ST-SEA-01", "Seattle Flagship", 1, "Seattle", "WA", "2018-03-15"),
    ("ST-SFO-01", "San Francisco Market", 1, "San Francisco", "CA", "2019-06-01"),
    ("ST-LAX-01", "Los Angeles Center", 1, "Los Angeles", "CA", "2017-11-20"),
    ("ST-NYC-01", "New York Fifth Ave", 2, "New York", "NY", "2016-09-01"),
    ("ST-BOS-01", "Boston Commons", 2, "Boston", "MA", "2020-01-10"),
    ("ST-CHI-01", "Chicago Loop", 3, "Chicago", "IL", "2018-08-22"),
    ("ST-DEN-01", "Denver Highlands", 3, "Denver", "CO", "2021-04-05"),
    ("ST-ATL-01", "Atlanta Midtown", 4, "Atlanta", "GA", "2019-02-14"),
    ("ST-DAL-01", "Dallas Uptown", 4, "Dallas", "TX", "2020-07-30"),
    ("ST-MIA-01", "Miami Beach", 4, "Miami", "FL", "2022-01-18"),
]

CATEGORIES = [
    ("ELEC", "Electronics", None),
    ("HOME", "Home & Kitchen", None),
    ("APRL", "Apparel", None),
    ("SPRT", "Sports & Outdoors", None),
    ("BEAU", "Beauty", None),
    ("PHON", "Phones", 1),
    ("COMP", "Computers", 1),
    ("AUDI", "Audio", 1),
    ("COOK", "Cookware", 2),
    ("FURN", "Furniture", 2),
    ("MEN", "Men", 3),
    ("WOM", "Women", 3),
]

PRODUCTS = [
    ("SKU-1001", "Acme Wireless Earbuds Pro", 8, "AcmeAudio", 45.00, 129.99),
    ("SKU-1002", "Acme Noise-Cancel Headphones", 8, "AcmeAudio", 85.00, 249.99),
    ("SKU-1003", "PixelPhone X12 128GB", 6, "PixelTech", 320.00, 699.00),
    ("SKU-1004", "PixelPhone X12 256GB", 6, "PixelTech", 380.00, 799.00),
    ("SKU-1005", "UltraBook 14 Air", 7, "NovaCompute", 520.00, 1099.00),
    ("SKU-1006", "UltraBook 16 Pro", 7, "NovaCompute", 780.00, 1599.00),
    ("SKU-1007", "Smart Watch Pulse", 6, "PixelTech", 95.00, 249.00),
    ("SKU-1008", "USB-C Hub 8-in-1", 7, "AcmeGadget", 18.00, 49.99),
    ("SKU-2001", "Cast Iron Skillet 12in", 9, "KitchenForge", 22.00, 59.99),
    ("SKU-2002", "Chef Knife Set 8pc", 9, "KitchenForge", 40.00, 119.99),
    ("SKU-2003", "Espresso Machine Mini", 9, "BrewLab", 110.00, 299.00),
    ("SKU-2004", "Air Fryer XL", 9, "BrewLab", 55.00, 149.99),
    ("SKU-2005", "Ergo Desk Chair", 10, "HomeForm", 95.00, 279.00),
    ("SKU-2006", "Standing Desk Frame", 10, "HomeForm", 140.00, 399.00),
    ("SKU-3001", "Trail Runner Shoes M", 11, "PeakStride", 35.00, 109.00),
    ("SKU-3002", "Trail Runner Shoes W", 12, "PeakStride", 35.00, 109.00),
    ("SKU-3003", "Merino Hoodie M", 11, "PeakStride", 28.00, 89.00),
    ("SKU-3004", "Merino Hoodie W", 12, "PeakStride", 28.00, 89.00),
    ("SKU-3005", "Yoga Mat Pro", 4, "FlexLife", 12.00, 39.99),
    ("SKU-3006", "Resistance Band Set", 4, "FlexLife", 8.00, 24.99),
    ("SKU-4001", "Hydrating Serum 30ml", 5, "GlowLab", 14.00, 42.00),
    ("SKU-4002", "SPF 50 Daily Cream", 5, "GlowLab", 9.00, 28.00),
    ("SKU-4003", "Vitamin C Cleanser", 5, "GlowLab", 7.00, 22.00),
    ("SKU-5001", "Camping Tent 2P", 4, "WildCamp", 70.00, 189.00),
    ("SKU-5002", "Insulated Bottle 32oz", 4, "WildCamp", 10.00, 34.99),
]

FIRST_NAMES = [
    "Ava", "Liam", "Olivia", "Noah", "Emma", "Oliver", "Sophia", "Elijah",
    "Isabella", "James", "Mia", "William", "Amelia", "Benjamin", "Harper",
    "Lucas", "Evelyn", "Henry", "Abigail", "Alexander", "Emily", "Michael",
    "Elizabeth", "Daniel", "Sofia", "Jacob", "Avery", "Logan", "Ella", "Jackson",
]
LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
    "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Wilson", "Anderson",
    "Thomas", "Taylor", "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson",
    "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson", "Walker",
]
CITIES = [
    ("Seattle", "WA"), ("San Francisco", "CA"), ("Los Angeles", "CA"),
    ("New York", "NY"), ("Boston", "MA"), ("Chicago", "IL"), ("Denver", "CO"),
    ("Atlanta", "GA"), ("Dallas", "TX"), ("Miami", "FL"), ("Austin", "TX"),
    ("Portland", "OR"), ("Phoenix", "AZ"), ("Philadelphia", "PA"),
]
TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
TIER_WEIGHTS = [0.45, 0.30, 0.18, 0.07]
CHANNELS = ["POS", "WEB", "MOBILE", "MARKETPLACE"]
CHANNEL_WEIGHTS = [0.40, 0.35, 0.20, 0.05]
STATUSES = ["CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED", "PENDING"]
STATUS_WEIGHTS = [0.15, 0.20, 0.50, 0.05, 0.05, 0.05]
PAYMENTS = ["CARD", "CASH", "APPLE_PAY", "GOOGLE_PAY", "PAYPAL", "STORE_CREDIT"]
EVENTS = ["page_view", "product_view", "add_to_cart", "checkout_start", "purchase", "search"]


def sql_str(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


def write_seed(num_customers: int) -> list[dict]:
    lines = [
        "-- Auto-generated seed data. Do not edit by hand.",
        "SET search_path TO retail, public;",
        "BEGIN;",
        "",
        "-- Regions",
    ]
    for i, (code, name, country) in enumerate(REGIONS, start=1):
        lines.append(
            f"INSERT INTO regions (region_id, region_code, region_name, country) "
            f"VALUES ({i}, {sql_str(code)}, {sql_str(name)}, {sql_str(country)}) "
            f"ON CONFLICT (region_code) DO NOTHING;"
        )

    lines.append("\n-- Stores")
    for i, (code, name, region_id, city, state, opened) in enumerate(STORES, start=1):
        lines.append(
            f"INSERT INTO stores (store_id, store_code, store_name, region_id, city, state, opened_at) "
            f"VALUES ({i}, {sql_str(code)}, {sql_str(name)}, {region_id}, "
            f"{sql_str(city)}, {sql_str(state)}, {sql_str(opened)}) "
            f"ON CONFLICT (store_code) DO NOTHING;"
        )

    lines.append("\n-- Categories")
    for i, (code, name, parent) in enumerate(CATEGORIES, start=1):
        parent_sql = "NULL" if parent is None else str(parent)
        lines.append(
            f"INSERT INTO product_categories (category_id, category_code, category_name, parent_id) "
            f"VALUES ({i}, {sql_str(code)}, {sql_str(name)}, {parent_sql}) "
            f"ON CONFLICT (category_code) DO NOTHING;"
        )

    lines.append("\n-- Products")
    for i, (sku, name, cat, brand, cost, price) in enumerate(PRODUCTS, start=1):
        lines.append(
            f"INSERT INTO products (product_id, sku, product_name, category_id, brand, unit_cost, unit_price) "
            f"VALUES ({i}, {sql_str(sku)}, {sql_str(name)}, {cat}, {sql_str(brand)}, {cost}, {price}) "
            f"ON CONFLICT (sku) DO NOTHING;"
        )

    lines.append("\n-- Customers")
    customers = []
    for i in range(1, num_customers + 1):
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)
        code = f"CUST-{i:05d}"
        email = f"{first.lower()}.{last.lower()}.{i}@example.com"
        phone = f"+1-555-{random.randint(100,999)}-{random.randint(1000,9999)}"
        tier = random.choices(TIERS, TIER_WEIGHTS)[0]
        city, state = random.choice(CITIES)
        signup = date(2022, 1, 1) + timedelta(days=random.randint(0, 900))
        customers.append(
            {
                "id": i,
                "code": code,
                "tier": tier,
                "city": city,
                "state": state,
            }
        )
        lines.append(
            f"INSERT INTO customers (customer_id, customer_code, first_name, last_name, email, phone, "
            f"loyalty_tier, signup_date, city, state) VALUES ("
            f"{i}, {sql_str(code)}, {sql_str(first)}, {sql_str(last)}, {sql_str(email)}, "
            f"{sql_str(phone)}, {sql_str(tier)}, {sql_str(str(signup))}, "
            f"{sql_str(city)}, {sql_str(state)}) ON CONFLICT (customer_code) DO NOTHING;"
        )

    lines.extend(["", "SELECT setval('regions_region_id_seq', (SELECT MAX(region_id) FROM regions));",
                  "SELECT setval('stores_store_id_seq', (SELECT MAX(store_id) FROM stores));",
                  "SELECT setval('product_categories_category_id_seq', (SELECT MAX(category_id) FROM product_categories));",
                  "SELECT setval('products_product_id_seq', (SELECT MAX(product_id) FROM products));",
                  "SELECT setval('customers_customer_id_seq', (SELECT MAX(customer_id) FROM customers));",
                  "COMMIT;"])
    PG_DIR.mkdir(parents=True, exist_ok=True)
    (PG_DIR / "02_seed.sql").write_text("\n".join(lines) + "\n")
    return customers


def write_orders(customers: list[dict], num_orders: int, days: int, end: date) -> list[dict]:
    start = end - timedelta(days=days - 1)
    lines = [
        "-- Auto-generated orders. Do not edit by hand.",
        "SET search_path TO retail, public;",
        "BEGIN;",
    ]
    order_rows = []
    item_id = 1
    for oid in range(1, num_orders + 1):
        cust = random.choice(customers)
        store_id = random.randint(1, len(STORES))
        day = start + timedelta(days=random.randint(0, days - 1))
        ts = datetime(day.year, day.month, day.day, random.randint(8, 21), random.randint(0, 59), random.randint(0, 59))
        channel = random.choices(CHANNELS, CHANNEL_WEIGHTS)[0]
        status = random.choices(STATUSES, STATUS_WEIGHTS)[0]
        payment = random.choice(PAYMENTS)
        order_number = f"ORD-{ts.strftime('%Y%m%d')}-{oid:06d}"

        n_items = random.randint(1, 4)
        chosen = random.sample(range(1, len(PRODUCTS) + 1), n_items)
        subtotal = 0.0
        discount = 0.0
        item_sql = []
        for pid in chosen:
            qty = random.randint(1, 3)
            unit_price = float(PRODUCTS[pid - 1][5])
            line_disc = round(unit_price * qty * random.choice([0, 0, 0, 0.05, 0.10]), 2)
            line_total = round(unit_price * qty - line_disc, 2)
            subtotal += unit_price * qty
            discount += line_disc
            item_sql.append(
                f"INSERT INTO order_items (order_item_id, order_id, product_id, quantity, unit_price, discount_amt, line_total) "
                f"VALUES ({item_id}, {oid}, {pid}, {qty}, {unit_price:.2f}, {line_disc:.2f}, {line_total:.2f});"
            )
            item_id += 1

        tax = round((subtotal - discount) * 0.08, 2)
        shipping = 0.0 if channel == "POS" else round(random.choice([0, 5.99, 9.99]), 2)
        total = round(subtotal - discount + tax + shipping, 2)

        lines.append(
            f"INSERT INTO orders (order_id, order_number, customer_id, store_id, order_ts, order_status, "
            f"channel, payment_method, subtotal_amt, discount_amt, tax_amt, shipping_amt, total_amt) VALUES ("
            f"{oid}, {sql_str(order_number)}, {cust['id']}, {store_id}, {sql_str(str(ts))}, "
            f"{sql_str(status)}, {sql_str(channel)}, {sql_str(payment)}, "
            f"{subtotal:.2f}, {discount:.2f}, {tax:.2f}, {shipping:.2f}, {total:.2f});"
        )
        lines.extend(item_sql)
        order_rows.append(
            {
                "order_id": oid,
                "order_number": order_number,
                "customer_id": cust["id"],
                "store_id": store_id,
                "order_ts": ts,
                "channel": channel,
                "status": status,
                "total": total,
            }
        )

    lines.extend([
        "",
        "SELECT setval('orders_order_id_seq', (SELECT MAX(order_id) FROM orders));",
        "SELECT setval('order_items_order_item_id_seq', (SELECT MAX(order_item_id) FROM order_items));",
        "UPDATE etl_watermarks SET last_watermark = NOW(), updated_at = NOW() WHERE pipeline_name = 'orders_to_bronze';",
        "COMMIT;",
    ])
    (PG_DIR / "03_orders.sql").write_text("\n".join(lines) + "\n")
    return order_rows


def write_clickstream(customers: list[dict], orders: list[dict], days: int, end: date) -> None:
    CLICK_DIR.mkdir(parents=True, exist_ok=True)
    start = end - timedelta(days=days - 1)
    # Clear old files
    for f in CLICK_DIR.glob("*.csv"):
        f.unlink()

    by_day: dict[date, list[list]] = {}
    # Generate ~3 events per order + extra browsing
    for o in orders:
        session = str(uuid.uuid4())
        base = o["order_ts"] - timedelta(minutes=random.randint(5, 90))
        product_id = random.randint(1, len(PRODUCTS))
        seq = [
            ("page_view", None),
            ("search", "wireless"),
            ("product_view", product_id),
            ("add_to_cart", product_id),
            ("checkout_start", None),
            ("purchase", o["order_id"]),
        ]
        if o["status"] == "CANCELLED":
            seq = seq[:4]
        for i, (evt, ref) in enumerate(seq):
            ts = base + timedelta(minutes=i * random.randint(1, 8))
            d = ts.date()
            by_day.setdefault(d, []).append(
                [
                    str(uuid.uuid4()),
                    session,
                    o["customer_id"],
                    evt,
                    ref if ref is not None else "",
                    o["channel"] if o["channel"] != "POS" else "WEB",
                    ts.isoformat(sep=" "),
                    f"/p/{PRODUCTS[product_id - 1][0]}" if evt in ("product_view", "add_to_cart") else "/",
                    random.choice(["desktop", "mobile", "tablet"]),
                ]
            )

    # Extra anonymous browsing days
    for offset in range(days):
        d = start + timedelta(days=offset)
        for _ in range(40):
            session = str(uuid.uuid4())
            cust = random.choice(customers)["id"] if random.random() > 0.3 else ""
            ts = datetime(d.year, d.month, d.day, random.randint(0, 23), random.randint(0, 59), random.randint(0, 59))
            evt = random.choice(EVENTS[:3])
            pid = random.randint(1, len(PRODUCTS))
            by_day.setdefault(d, []).append(
                [
                    str(uuid.uuid4()),
                    session,
                    cust,
                    evt,
                    pid if evt == "product_view" else "",
                    random.choice(["WEB", "MOBILE"]),
                    ts.isoformat(sep=" "),
                    f"/p/{PRODUCTS[pid - 1][0]}",
                    random.choice(["desktop", "mobile", "tablet"]),
                ]
            )

    header = [
        "event_id", "session_id", "customer_id", "event_type", "event_ref",
        "channel", "event_ts", "page_url", "device_type",
    ]
    for d, rows in sorted(by_day.items()):
        path = CLICK_DIR / f"clickstream_{d.isoformat()}.csv"
        with path.open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(header)
            w.writerows(rows)


def write_inventory(days: int, end: date) -> None:
    INV_DIR.mkdir(parents=True, exist_ok=True)
    for f in INV_DIR.glob("*.csv"):
        f.unlink()
    start = end - timedelta(days=min(days, 30) - 1)
    header = ["store_id", "product_id", "snapshot_date", "on_hand_qty", "reserved_qty", "reorder_point"]
    for offset in range((end - start).days + 1):
        d = start + timedelta(days=offset)
        path = INV_DIR / f"inventory_{d.isoformat()}.csv"
        with path.open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(header)
            for store_id in range(1, len(STORES) + 1):
                for product_id in range(1, len(PRODUCTS) + 1):
                    on_hand = random.randint(5, 200)
                    reserved = random.randint(0, min(20, on_hand))
                    reorder = random.choice([10, 15, 20, 25])
                    w.writerow([store_id, product_id, d.isoformat(), on_hand, reserved, reorder])


def write_inventory_sql(days: int, end: date) -> None:
    """Optional SQL load for last 7 days of inventory into Postgres."""
    start = end - timedelta(days=min(days, 7) - 1)
    lines = ["SET search_path TO retail, public;", "BEGIN;", "TRUNCATE inventory_snapshots RESTART IDENTITY;"]
    sid = 1
    for offset in range((end - start).days + 1):
        d = start + timedelta(days=offset)
        for store_id in range(1, len(STORES) + 1):
            for product_id in range(1, len(PRODUCTS) + 1):
                on_hand = random.randint(5, 200)
                reserved = random.randint(0, min(20, on_hand))
                reorder = random.choice([10, 15, 20, 25])
                lines.append(
                    f"INSERT INTO inventory_snapshots (snapshot_id, store_id, product_id, snapshot_date, "
                    f"on_hand_qty, reserved_qty, reorder_point) VALUES "
                    f"({sid}, {store_id}, {product_id}, {sql_str(d.isoformat())}, {on_hand}, {reserved}, {reorder});"
                )
                sid += 1
    lines.append("COMMIT;")
    (PG_DIR / "04_inventory.sql").write_text("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate lakehouse demo sample data")
    parser.add_argument("--customers", type=int, default=200)
    parser.add_argument("--orders", type=int, default=2000)
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--end-date", type=str, default="2024-12-31")
    args = parser.parse_args()
    end = date.fromisoformat(args.end_date)

    print(f"Generating {args.customers} customers, {args.orders} orders over {args.days} days ending {end}...")
    customers = write_seed(args.customers)
    orders = write_orders(customers, args.orders, args.days, end)
    write_clickstream(customers, orders, args.days, end)
    write_inventory(args.days, end)
    write_inventory_sql(args.days, end)
    print("Wrote:")
    print(f"  {PG_DIR / '02_seed.sql'}")
    print(f"  {PG_DIR / '03_orders.sql'}")
    print(f"  {PG_DIR / '04_inventory.sql'}")
    print(f"  {CLICK_DIR} ({len(list(CLICK_DIR.glob('*.csv')))} files)")
    print(f"  {INV_DIR} ({len(list(INV_DIR.glob('*.csv')))} files)")


if __name__ == "__main__":
    main()
