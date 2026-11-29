
import os
import json
import requests

from typing import Optional
from fastapi import FastAPI, HTTPException


# ==========================================
# FASTAPI CONFIGURATION
# ==========================================

app = FastAPI(
    title="Transaction Anomaly Detection API",
    description="API for Hadoop MapReduce anomaly reports stored in HDFS",
    version="1.0.0"
)


# ==========================================
# HDFS CONFIGURATION
# ==========================================

WEBHDFS_URL = os.getenv(
    "WEBHDFS_URL",
    "http://namenode:9870"
)

HDFS_REPORTS = "/data/anomaly-reports"
HDFS_TRANSACTIONS = "/data/transactions"


# ==========================================
# HDFS REQUEST FUNCTIONS
# ==========================================

def hdfs_request(path: str, operation: str):

    url = f"{WEBHDFS_URL}/webhdfs/v1{path}"

    try:
        response = requests.get(
            url,
            params={"op": operation},
            timeout=60,
            allow_redirects=True
        )

        response.raise_for_status()

        return response

    except requests.RequestException as error:

        raise HTTPException(
            status_code=502,
            detail=f"HDFS access error: {str(error)}"
        )


def list_hdfs_directory(path: str):

    response = hdfs_request(path, "LISTSTATUS")

    try:
        return response.json()["FileStatuses"]["FileStatus"]

    except (ValueError, KeyError, TypeError):

        raise HTTPException(
            status_code=502,
            detail=f"Invalid HDFS directory response: {path}"
        )


def read_hdfs_json_lines(path: str):

    response = hdfs_request(path, "OPEN")

    records = []

    for line in response.text.splitlines():

        line = line.strip()

        if not line:
            continue

        try:
            records.append(json.loads(line))

        except (ValueError, TypeError):
            continue

    return records


# ==========================================
# READ MAPREDUCE PART FILES
# ==========================================

def find_part_file(directory: str):

    try:
        files = list_hdfs_directory(directory)

    except HTTPException as error:

        # A missing report directory means no output for this rule.
        if error.status_code == 502:
            raise

        return []

    results = []

    for file_info in files:

        name = file_info["pathSuffix"]

        if (
            file_info["type"] == "FILE"
            and name.startswith("part-")
        ):

            file_path = f"{directory}/{name}"

            results.extend(
                read_hdfs_json_lines(file_path)
            )

    return results


# ==========================================
# GET AVAILABLE MAPREDUCE RUNS
# ==========================================

def get_run_ids():

    try:
        entries = list_hdfs_directory(HDFS_REPORTS)

    except HTTPException:
        return []

    return sorted(
        [
            item["pathSuffix"]
            for item in entries
            if item["type"] == "DIRECTORY"
        ],
        reverse=True
    )


# ==========================================
# READ ANOMALY REPORTS FOR ONE RUN
# ==========================================

def get_run_data(run_id: str):

    available_runs = get_run_ids()

    if run_id not in available_runs:

        raise HTTPException(
            status_code=404,
            detail=f"Run not found: {run_id}"
        )

    base = f"{HDFS_REPORTS}/{run_id}"

    # Individual anomaly results
    individual = find_part_file(
        f"{base}/individual-rules"
    )

    # High frequency aggregate results
    high_frequency = find_part_file(
        f"{base}/high-frequency"
    )

    return individual, high_frequency


# ==========================================
# COUNT ANALYZED TRANSACTIONS
# ==========================================

def count_source_transactions(run_id: str) -> Optional[int]:

    directory = f"{HDFS_TRANSACTIONS}/{run_id}"

    try:
        files = list_hdfs_directory(directory)

    except HTTPException:
        return None

    total = 0

    for item in files:

        name = item["pathSuffix"]

        if (
            item["type"] != "FILE"
            or name.startswith(("_", "."))
        ):
            continue

        content = hdfs_request(
            f"{directory}/{name}",
            "OPEN"
        ).text

        total += sum(
            1
            for line in content.splitlines()
            if line.strip()
        )

    return total


# ==========================================
# BUILD SUMMARY
# ==========================================

def build_summary(run_id: str):

    individual, high_frequency = get_run_data(run_id)

    high_amount = sum(
        1
        for item in individual
        if item.get("anomaly_type") == "HIGH_AMOUNT"
    )

    price_mismatch = sum(
        1
        for item in individual
        if item.get("anomaly_type") == "PRICE_MISMATCH"
    )

    return {
        "run_id": run_id,

        "total_transactions_analyzed":
            count_source_transactions(run_id),

        "total_analyzed_anomalies":
            len(individual) + len(high_frequency),

        "high_amount": high_amount,

        "suspicious_price": price_mismatch,

        "high_frequency": len(high_frequency)
    }


# ==========================================
# API ROUTES
# ==========================================

@app.get("/")
def root():

    return {
        "message": "Transaction Anomaly Detection API",
        "status": "running",
        "documentation": "/docs",
        "health": "/api/health"
    }


# ------------------------------------------
# HEALTH CHECK
# ------------------------------------------

@app.get("/api/health")
def health():

    return {
        "status": "ok",
        "service": "anomaly-api"
    }


# ------------------------------------------
# AVAILABLE RUNS
# ------------------------------------------

@app.get("/api/runs")
def runs():

    return {
        "runs": get_run_ids()
    }


# ------------------------------------------
# LATEST SUMMARY
# IMPORTANT: This static route must be
# declared before /api/summary/{run_id}
# ------------------------------------------

@app.get("/api/summary/latest")
def latest_summary():

    available_runs = get_run_ids()

    if not available_runs:

        raise HTTPException(
            status_code=404,
            detail="No anomaly report found in HDFS"
        )

    latest_run = available_runs[0]

    return build_summary(latest_run)


# ------------------------------------------
# SUMMARY FOR A SPECIFIC RUN
# ------------------------------------------

@app.get("/api/summary/{run_id}")
def summary(run_id: str):

    return build_summary(run_id)


# ------------------------------------------
# INDIVIDUAL ANOMALIES
# ------------------------------------------

@app.get("/api/anomalies/{run_id}")
def anomalies(
    run_id: str,
    anomaly_type: Optional[str] = None
):

    individual, _ = get_run_data(run_id)

    if anomaly_type:

        individual = [
            item
            for item in individual
            if item.get("anomaly_type", "").upper()
            == anomaly_type.upper()
        ]

    return {
        "run_id": run_id,
        "count": len(individual),
        "anomalies": individual
    }


# ------------------------------------------
# HIGH FREQUENCY ANOMALIES
# ------------------------------------------

@app.get("/api/high-frequency/{run_id}")
def high_frequency(run_id: str):

    _, records = get_run_data(run_id)

    return {
        "run_id": run_id,
        "count": len(records),
        "high_frequency": records
    }
