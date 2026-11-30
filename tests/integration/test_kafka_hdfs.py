import csv
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PRODUCER_SCRIPT = PROJECT_ROOT / "kafka/producer.py"
CONSUMER_SCRIPT = PROJECT_ROOT / "kafka/consumer.py"

KAFKA_SERVER = "localhost:29092"
KAFKA_TOPIC = "transactions_test"
HDFS_CONTAINER = "namenode"


def run_command(command):
    return subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=60
    )


def create_test_csv(csv_path):
    columns = [
        "transaction_id",
        "timestamp",
        "customer_id",
        "product_id",
        "category",
        "quantity",
        "unit_price",
        "reference_price",
        "total_amount",
        "payment_method",
        "city",
        "is_anomaly",
        "anomaly_type"
    ]

    with csv_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()

        for i in range(10):
            writer.writerow({
                "transaction_id": "TRX_TEST_{:03d}".format(i),
                "timestamp": "2026-11-30 10:00:00",
                "customer_id": "CUST_TEST_{:03d}".format(i),
                "product_id": "PROD_TEST",
                "category": "TEST",
                "quantity": 1,
                "unit_price": 100,
                "reference_price": 100,
                "total_amount": 100,
                "payment_method": "CARD",
                "city": "Fes",
                "is_anomaly": 0,
                "anomaly_type": ""
            })


def wait_for_consumer_ready(process, log_path, timeout=60):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                "Le Consumer s'est arrêté avant d'être prêt.\n"
                + log_path.read_text(encoding="utf-8")
            )

        if log_path.exists():
            logs = log_path.read_text(encoding="utf-8")

            if "CONSUMER_READY" in logs:
                return

        time.sleep(1)

    raise TimeoutError(
        "Le Consumer n'a pas affiché CONSUMER_READY.\n"
        + log_path.read_text(encoding="utf-8")
    )


def read_hdfs_transactions(hdfs_directory):
    result = run_command([
        "docker", "exec", HDFS_CONTAINER,
        "hdfs", "dfs", "-ls", "-R", hdfs_directory
    ])

    hdfs_files = []

    for line in result.stdout.splitlines():
        parts = line.split()

        if parts and parts[-1].endswith(".jsonl"):
            hdfs_files.append(parts[-1])

    transactions = []

    for hdfs_file in hdfs_files:
        content = run_command([
            "docker", "exec", HDFS_CONTAINER,
            "hdfs", "dfs", "-cat", hdfs_file
        ]).stdout

        for line in content.splitlines():
            if line.strip():
                transactions.append(json.loads(line))

    return transactions


def test_real_consumer_archives_kafka_messages_in_hdfs(tmp_path):
    assert PRODUCER_SCRIPT.exists(), "producer.py introuvable"
    assert CONSUMER_SCRIPT.exists(), "consumer.py introuvable"

    test_id = uuid.uuid4().hex

    csv_path = tmp_path / "transactions_test.csv"
    log_path = tmp_path / "consumer.log"
    hdfs_directory = "/ci-tests/{}".format(test_id)

    create_test_csv(csv_path)

    expected_ids = {
        "TRX_TEST_{:03d}".format(i)
        for i in range(10)
    }

    consumer_env = os.environ.copy()
    consumer_env.update({
        "KAFKA_SERVER": KAFKA_SERVER,
        "KAFKA_TOPIC": KAFKA_TOPIC,
        "GROUP_ID": "ci-kafka-hdfs-{}".format(test_id),
        "EXPECTED_TRANSACTIONS": "10",
        "BATCH_SIZE": "10",
        "BATCH_TIMEOUT": "2",
        "CONSUMER_IDLE_TIMEOUT": "30",
        "HDFS_CONTAINER": HDFS_CONTAINER,
        "HDFS_DIRECTORY": hdfs_directory
    })

    producer_env = os.environ.copy()
    producer_env.update({
        "KAFKA_SERVER": KAFKA_SERVER,
        "KAFKA_TOPIC": KAFKA_TOPIC,
        "CSV_PATH": str(csv_path),
        "MAX_TRANSACTIONS": "10",
        "SEND_INTERVAL": "0"
    })

    consumer_process = None

    try:
        with log_path.open("w", encoding="utf-8") as log_file:
            consumer_process = subprocess.Popen(
                [sys.executable, str(CONSUMER_SCRIPT)],
                cwd=str(PROJECT_ROOT),
                env=consumer_env,
                stdout=log_file,
                stderr=subprocess.STDOUT
            )

            # Attendre que le Consumer soit abonné et prêt.
            wait_for_consumer_ready(
                consumer_process,
                log_path,
                timeout=60
            )

            # Lancer le véritable Producer.
            subprocess.run(
                [sys.executable, str(PRODUCER_SCRIPT)],
                cwd=str(PROJECT_ROOT),
                env=producer_env,
                check=True,
                timeout=60
            )

            # Attendre la consommation et l'archivage HDFS.
            consumer_process.wait(timeout=90)

        assert consumer_process.returncode == 0, (
            "Le Consumer a échoué :\n"
            + log_path.read_text(encoding="utf-8")
        )

        # Lire les données réellement stockées dans HDFS.
        actual_transactions = read_hdfs_transactions(hdfs_directory)

        actual_ids = {
            transaction["transaction_id"]
            for transaction in actual_transactions
        }

        assert len(actual_transactions) == 10
        assert actual_ids == expected_ids

        # Vérifier que le Producer n'a pas envoyé les colonnes de labels.
        for transaction in actual_transactions:
            assert "is_anomaly" not in transaction
            assert "anomaly_type" not in transaction

    finally:
        if consumer_process is not None and consumer_process.poll() is None:
            consumer_process.terminate()

            try:
                consumer_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                consumer_process.kill()
                consumer_process.wait()

        subprocess.run(
            [
                "docker", "exec", HDFS_CONTAINER,
                "hdfs", "dfs", "-rm", "-r", "-f", hdfs_directory
            ],
            capture_output=True,
            text=True
        )