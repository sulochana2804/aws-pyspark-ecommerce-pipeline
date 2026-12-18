import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# Output directly to your local Bronze layer
OUTPUT_FILE = Path("data/bronze/orders/raw_orders.csv")
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

CATEGORIES = ["Electronics", "Clothing", "Home & Kitchen", "Books", "Sports", "Beauty"]
STATUSES = ["completed", "shipped", "cancelled", "returned"]
PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "net_banking", "cod"]

random.seed(42)
start_date = datetime(2026, 1, 1)

rows = []
for i in range(1, 10001):
    order_id = f"ORD-{i:06d}"
    customer_id = f"CUST-{random.randint(1, 1500):04d}"
    order_date = (start_date + timedelta(days=random.randint(0, 340))).strftime("%Y-%m-%d")
    category = random.choice(CATEGORIES)
    quantity = random.randint(1, 5)
    unit_price = round(random.uniform(10.0, 500.0), 2)
    status = random.choices(STATUSES, weights=[70, 15, 10, 5])[0]
    payment = random.choice(PAYMENT_METHODS)

    # Deliberately inject a few messy records to practice cleaning in Silver
    if random.random() < 0.02:
        customer_id = ""  # missing customer_id
    if random.random() < 0.01:
        unit_price = -unit_price  # invalid negative price
    if random.random() < 0.02:
        order_date = (start_date + timedelta(days=random.randint(0, 340))).strftime("%d/%m/%Y")  # mixed date format

    rows.append([order_id, customer_id, order_date, category, quantity, unit_price, status, payment])

# Add 200 duplicate rows
rows.extend(random.sample(rows, 200))
random.shuffle(rows)

with open(OUTPUT_FILE, mode="w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["order_id", "customer_id", "order_date", "category", "quantity", "unit_price", "status", "payment_method"])
    writer.writerows(rows)

print(f"Generated {len(rows)} raw order rows at {OUTPUT_FILE}")