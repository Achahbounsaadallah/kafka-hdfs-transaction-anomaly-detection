
import pandas as pd
from pathlib import Path

# =====================================================
# 1. CONFIGURATION
# =====================================================

CSV_PATH = Path("data/raw/transactions.csv")

OUTPUT_DIR = Path("data/analysis")
OUTPUT_PATH = OUTPUT_DIR / "csv_ground_truth_results.csv"

# Exact anomaly labels in your dataset
ANOMALY_TYPES = [
    "high_amount",
    "suspicious_price",
    "high_frequency"
]

# =====================================================
# 2. LOAD CSV DATASET
# =====================================================

print("\nLoading transaction dataset...")

if not CSV_PATH.exists():
    raise FileNotFoundError(
        f"CSV file not found: {CSV_PATH.resolve()}"
    )

df = pd.read_csv(CSV_PATH)

required_columns = [
    "transaction_id",
    "is_anomaly",
    "anomaly_type"
]

missing_columns = [
    col for col in required_columns
    if col not in df.columns
]

if missing_columns:
    raise ValueError(
        f"Missing required columns: {missing_columns}"
    )

print(f"Dataset loaded successfully: {len(df)} rows")

# =====================================================
# 3. CLEAN LABELS
# =====================================================

df["anomaly_type"] = (
    df["anomaly_type"]
    .fillna("none")
    .astype(str)
    .str.strip()
    .str.lower()
)

df["is_anomaly"] = pd.to_numeric(
    df["is_anomaly"],
    errors="coerce"
)

# =====================================================
# 4. CALCULATE GROUND TRUTH STATISTICS
# =====================================================

total_transactions = len(df)

normal_transactions = (
    df["is_anomaly"] == 0
).sum()

anomalous_transactions = (
    df["is_anomaly"] == 1
).sum()

# Count each anomaly type using CSV labels
anomaly_counts = {
    anomaly_type: int(
        (df["anomaly_type"] == anomaly_type).sum()
    )
    for anomaly_type in ANOMALY_TYPES
}

# Unknown labels
unknown_labels = sorted(
    set(df["anomaly_type"].unique())
    - set(ANOMALY_TYPES)
    - {"none", ""}
)

# =====================================================
# 5. VALIDATE LABEL CONSISTENCY
# =====================================================

valid_flags = df["is_anomaly"].isin([0, 1])

label_says_anomaly = (
    df["anomaly_type"].isin(ANOMALY_TYPES)
)

flag_says_anomaly = (
    df["is_anomaly"] == 1
)

inconsistent_labels = int(
    (
        valid_flags
        & (label_says_anomaly != flag_says_anomaly)
    ).sum()
)

invalid_flags = int((~valid_flags).sum())

duplicate_ids = int(
    df["transaction_id"].duplicated().sum()
)

# =====================================================
# 6. BUILD RESULTS TABLE
# =====================================================

results = [
    {
        "metric": "total_transactions",
        "count": total_transactions
    },
    {
        "metric": "normal_transactions",
        "count": int(normal_transactions)
    },
    {
        "metric": "anomalous_transactions",
        "count": int(anomalous_transactions)
    }
]

for anomaly_type, count in anomaly_counts.items():
    results.append({
        "metric": anomaly_type,
        "count": count
    })

results.extend([
    {
        "metric": "inconsistent_labels",
        "count": inconsistent_labels
    },
    {
        "metric": "invalid_is_anomaly_flags",
        "count": invalid_flags
    },
    {
        "metric": "duplicate_transaction_ids",
        "count": duplicate_ids
    }
])

results_df = pd.DataFrame(results)

# Calculate percentages relative to all transactions
if total_transactions > 0:
    results_df["percentage"] = (
        results_df["count"] / total_transactions * 100
    ).round(2)
else:
    results_df["percentage"] = 0.0

# =====================================================
# 7. DISPLAY RESULTS
# =====================================================

print("\n" + "=" * 55)
print("           CSV GROUND TRUTH ANALYSIS")
print("=" * 55)

print(f"Total transactions       : {total_transactions}")
print(f"Normal transactions      : {normal_transactions}")
print(f"Anomalous transactions   : {anomalous_transactions}")

print("\n--- ANOMALY DISTRIBUTION ---")

for anomaly_type, count in anomaly_counts.items():
    print(f"{anomaly_type:<25}: {count}")

print("\n--- DATA VALIDATION ---")

print(f"Inconsistent labels      : {inconsistent_labels}")
print(f"Invalid anomaly flags    : {invalid_flags}")
print(f"Duplicate transaction IDs: {duplicate_ids}")

if unknown_labels:
    print(f"Unknown labels           : {unknown_labels}")
else:
    print("Unknown labels           : None")

# =====================================================
# 8. EXPORT RESULTS TO CSV
# =====================================================

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

results_df.to_csv(
    OUTPUT_PATH,
    index=False
)

print("\n" + "=" * 55)
print("Analysis completed successfully!")
print(f"Results saved to: {OUTPUT_PATH}")
print("=" * 55)
