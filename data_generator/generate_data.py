
import os
import math
import random
import pandas as pd

from datetime import datetime, timedelta


# ==================================================
# 1. GENERAL CONFIGURATION
# ==================================================

random.seed(42)

OUTPUT_DIR = "data/raw"
os.makedirs(OUTPUT_DIR, exist_ok=True)

NUMBER_CUSTOMERS = 500
NUMBER_PRODUCTS = 100

NUMBER_NORMAL_TRANSACTIONS = 9800

NUMBER_HIGH_AMOUNT = 50
NUMBER_SUSPICIOUS_PRICE = 50
NUMBER_HIGH_FREQUENCY = 100

AMOUNT_THRESHOLD = 10000
FREQUENCY_THRESHOLD = 100

WINDOW_MINUTES = 5

START_DATE = datetime.now().replace(microsecond=0) - timedelta(days=30)


# ==================================================
# 2. GENERATE CUSTOMERS
# ==================================================

cities = [
    "Fes", "Meknes", "Casablanca", "Rabat",
    "Marrakech", "Tanger", "Agadir",
    "Oujda", "Kenitra", "Tetouan"
]

first_names = [
    "Youssef", "Mohamed", "Sara", "Salma",
    "Amine", "Omar", "Nour", "Imane",
    "Hamza", "Khadija", "Adam", "Aya",
    "Mehdi", "Meryem", "Anas"
]

last_names = [
    "Alaoui", "Bennani", "Amrani", "Idrissi",
    "El Fassi", "Tazi", "Berrada", "Mansouri",
    "Chraibi", "Naciri", "Saidi", "Fikri"
]

customers = []

for i in range(1, NUMBER_CUSTOMERS + 1):

    customers.append({
        "customer_id": f"CUST{i:04d}",
        "customer_name": (
            random.choice(first_names)
            + " "
            + random.choice(last_names)
        ),
        "city": random.choice(cities)
    })

customers_df = pd.DataFrame(customers)

customers_df.to_csv(
    f"{OUTPUT_DIR}/customers.csv",
    index=False,
    encoding="utf-8"
)

customer_ids = customers_df["customer_id"].tolist()


# ==================================================
# 3. GENERATE PRODUCTS
# ==================================================

product_categories = {
    "Electronics": (500, 8000),
    "Computers": (3000, 15000),
    "Clothing": (50, 800),
    "Food": (10, 300),
    "Home": (100, 3000),
    "Sports": (100, 2500),
    "Books": (30, 300)
}

products = []

for i in range(1, NUMBER_PRODUCTS + 1):

    category = random.choice(
        list(product_categories.keys())
    )

    min_price, max_price = product_categories[category]

    reference_price = round(
        random.uniform(min_price, max_price), 2
    )

    products.append({
        "product_id": f"PROD{i:04d}",
        "product_name": f"{category}_Product_{i}",
        "category": category,
        "reference_price": reference_price
    })

products_df = pd.DataFrame(products)

products_df.to_csv(
    f"{OUTPUT_DIR}/products.csv",
    index=False,
    encoding="utf-8"
)

product_records = products_df.to_dict("records")


# ==================================================
# 4. PREPARATION
# ==================================================

payment_methods = [
    "Cash",
    "Card",
    "Mobile Payment",
    "Bank Transfer"
]

transactions = []

# Reserve one customer for the high-frequency scenario.
frequent_customer = customer_ids[0]

# Exclude this customer from all other generated transactions.
other_customers = customer_ids[1:]


def create_transaction(
    customer_id,
    product,
    timestamp,
    quantity,
    unit_price,
    anomaly_type="none"
):

    reference_price = product["reference_price"]

    total_amount = round(quantity * unit_price, 2)

    # Verify labels against the actual MapReduce rules.
    if anomaly_type == "none":

        assert total_amount <= AMOUNT_THRESHOLD
        assert unit_price <= reference_price

    elif anomaly_type == "high_amount":

        assert total_amount > AMOUNT_THRESHOLD
        assert unit_price <= reference_price

    elif anomaly_type == "suspicious_price":

        assert unit_price > reference_price
        assert total_amount <= AMOUNT_THRESHOLD

    elif anomaly_type == "high_frequency":

        assert total_amount <= AMOUNT_THRESHOLD
        assert unit_price <= reference_price

    else:
        raise ValueError(f"Unknown anomaly type: {anomaly_type}")

    return {
        "transaction_id": f"TRX{len(transactions) + 1:07d}",
        "timestamp": timestamp.isoformat(),
        "customer_id": customer_id,
        "product_id": product["product_id"],
        "category": product["category"],
        "quantity": quantity,
        "unit_price": round(unit_price, 2),
        "reference_price": reference_price,
        "total_amount": total_amount,
        "payment_method": random.choice(payment_methods),
        "city": random.choice(cities),
        "is_anomaly": 1 if anomaly_type != "none" else 0,
        "anomaly_type": anomaly_type
    }


# ==================================================
# 5. GENERATE NORMAL TRANSACTIONS
# ==================================================

print("Generating normal transactions...")

# Normal products must have a reference price <= 10000.
normal_products = [
    p for p in product_records
    if p["reference_price"] <= AMOUNT_THRESHOLD
]

if not normal_products:
    raise ValueError("No suitable products for normal transactions.")

for i in range(NUMBER_NORMAL_TRANSACTIONS):

    customer_id = random.choice(other_customers)

    product = random.choice(normal_products)

    reference_price = product["reference_price"]

    # Choose a quantity that guarantees total_amount <= 10000.
    max_quantity = int(AMOUNT_THRESHOLD // reference_price)

    quantity = random.randint(1, min(5, max_quantity))

    timestamp = START_DATE + timedelta(
        seconds=random.randint(0, 30 * 24 * 60 * 60)
    )

    transaction = create_transaction(
        customer_id=customer_id,
        product=product,
        timestamp=timestamp,
        quantity=quantity,
        unit_price=reference_price,
        anomaly_type="none"
    )

    transactions.append(transaction)


# ==================================================
# 6. GENERATE HIGH FREQUENCY ANOMALIES
# ==================================================

print("Generating high-frequency transactions...")

# Align the start with a fixed 5-minute boundary.
burst_start = START_DATE + timedelta(days=20)

burst_start = burst_start.replace(
    minute=(burst_start.minute // WINDOW_MINUTES) * WINDOW_MINUTES,
    second=0,
    microsecond=0
)

# Use products that cannot trigger HIGH_AMOUNT.
frequency_products = [
    p for p in product_records
    if p["reference_price"] <= AMOUNT_THRESHOLD
]

for i in range(NUMBER_HIGH_FREQUENCY):

    product = random.choice(frequency_products)

    # All transactions are inside the same fixed 5-minute window.
    timestamp = burst_start + timedelta(
        seconds=random.randint(0, 179)
    )

    transaction = create_transaction(
        customer_id=frequent_customer,
        product=product,
        timestamp=timestamp,
        quantity=1,
        unit_price=product["reference_price"],
        anomaly_type="high_frequency"
    )

    transactions.append(transaction)


# ==================================================
# 7. GENERATE HIGH AMOUNT ANOMALIES
# ==================================================

print("Generating high-amount transactions...")

expensive_products = [
    p for p in product_records
    if p["reference_price"] > 0
]

for i in range(NUMBER_HIGH_AMOUNT):

    customer_id = random.choice(other_customers)

    product = random.choice(expensive_products)

    reference_price = product["reference_price"]

    # Minimum integer quantity that makes total > 10000.
    quantity = math.floor(
        AMOUNT_THRESHOLD / reference_price
    ) + 1

    timestamp = START_DATE + timedelta(
        seconds=random.randint(0, 30 * 24 * 60 * 60)
    )

    transaction = create_transaction(
        customer_id=customer_id,
        product=product,
        timestamp=timestamp,
        quantity=quantity,
        unit_price=reference_price,
        anomaly_type="high_amount"
    )

    transactions.append(transaction)


# ==================================================
# 8. GENERATE SUSPICIOUS PRICE ANOMALIES
# ==================================================

print("Generating suspicious-price transactions...")

# Price must be greater than reference price,
# but total_amount must remain <= 10000.
suspicious_products = [
    p for p in product_records
    if p["reference_price"] * 2 <= AMOUNT_THRESHOLD
]

if not suspicious_products:
    raise ValueError(
        "No suitable products for suspicious-price generation."
    )

for i in range(NUMBER_SUSPICIOUS_PRICE):

    customer_id = random.choice(other_customers)

    product = random.choice(suspicious_products)

    reference_price = product["reference_price"]

    suspicious_price = round(reference_price * 2, 2)

    timestamp = START_DATE + timedelta(
        seconds=random.randint(0, 30 * 24 * 60 * 60)
    )

    transaction = create_transaction(
        customer_id=customer_id,
        product=product,
        timestamp=timestamp,
        quantity=1,
        unit_price=suspicious_price,
        anomaly_type="suspicious_price"
    )

    transactions.append(transaction)


# ==================================================
# 9. CREATE FINAL DATASET
# ==================================================

transactions_df = pd.DataFrame(transactions)

transactions_df["timestamp"] = pd.to_datetime(
    transactions_df["timestamp"]
)

transactions_df = transactions_df.sort_values(
    by="timestamp"
).reset_index(drop=True)

# Save the final CSV.
transactions_df.to_csv(
    f"{OUTPUT_DIR}/transactions.csv",
    index=False,
    encoding="utf-8"
)


# ==================================================
# 10. VALIDATE GROUND TRUTH
# ==================================================

# Recalculate individual MapReduce rules.
transactions_df["mapper_high_amount"] = (
    transactions_df["total_amount"] > AMOUNT_THRESHOLD
)

transactions_df["mapper_price_mismatch"] = (
    transactions_df["unit_price"]
    > transactions_df["reference_price"]
)

# Compare the labels with individual rules.
expected_high_amount = (
    transactions_df["anomaly_type"] == "high_amount"
)

expected_suspicious_price = (
    transactions_df["anomaly_type"] == "suspicious_price"
)

actual_high_amount = transactions_df["mapper_high_amount"]

actual_suspicious_price = transactions_df["mapper_price_mismatch"]

assert (expected_high_amount == actual_high_amount).all(), \
    "HIGH_AMOUNT label validation failed!"

assert (expected_suspicious_price == actual_suspicious_price).all(), \
    "SUSPICIOUS_PRICE label validation failed!"


# Verify the high-frequency group.
frequency_df = transactions_df[
    transactions_df["anomaly_type"] == "high_frequency"
].copy()

frequency_df["window_start"] = (
    frequency_df["timestamp"].dt.floor("5min")
)

frequency_groups = frequency_df.groupby(
    ["customer_id", "window_start"]
).size()

assert len(frequency_groups) == 1, \
    "High-frequency transactions are not in one window!"

assert frequency_groups.iloc[0] >= FREQUENCY_THRESHOLD, \
    "High-frequency threshold not reached!"


# ==================================================
# 11. FINAL STATISTICS
# ==================================================

print("\n" + "=" * 60)
print("          DATASET GENERATION COMPLETED")
print("=" * 60)

print(f"Customers: {len(customers_df)}")
print(f"Products: {len(products_df)}")
print(f"Transactions: {len(transactions_df)}")

print("\n--- GROUND TRUTH LABELS ---")

print(
    transactions_df["anomaly_type"].value_counts()
)

print("\n--- INDIVIDUAL MAPPER VALIDATION ---")

print(
    "HIGH_AMOUNT detections:",
    int(actual_high_amount.sum())
)

print(
    "PRICE_MISMATCH detections:",
    int(actual_suspicious_price.sum())
)

print("\n--- HIGH FREQUENCY VALIDATION ---")

for (customer_id, window_start), count in frequency_groups.items():

    print(f"Customer: {customer_id}")
    print(f"Window start: {window_start}")
    print(f"Transactions: {count}")

print("\n--- FINAL VALIDATION ---")

print("HIGH_AMOUNT labels: OK")
print("SUSPICIOUS_PRICE labels: OK")
print("HIGH_FREQUENCY group: OK")

print(
    "Total anomalous transactions:",
    int(transactions_df["is_anomaly"].sum())
)

print(
    "Normal transactions:",
    int((transactions_df["is_anomaly"] == 0).sum())
)

print("\nCSV saved to: data/raw/transactions.csv")

print("=" * 60)
