
import json
import os
import uuid

from kafka import KafkaProducer, KafkaConsumer


def test_kafka_producer_consumer():

    bootstrap_server = os.getenv(
        "KAFKA_SERVER",
        "localhost:29092"
    )

    topic = "transactions_test"
    message_id = str(uuid.uuid4())

    message = {
        "transaction_id": message_id,
        "customer_id": "CUST_TEST",
        "total_amount": 15000,
        "city": "Fes"
    }

    # 1. Envoyer un message
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_server,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )

    try:
        producer.send(topic, value=message).get(timeout=15)
        producer.flush()
    finally:
        producer.close()

    # 2. Lire le message avec un Consumer indépendant
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_server,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="test-" + str(uuid.uuid4()),
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=15000
    )

    try:
        received_messages = list(consumer)

        matching_messages = [
            record.value
            for record in received_messages
            if record.value.get("transaction_id") == message_id
        ]

        assert len(matching_messages) == 1
        assert matching_messages[0]["customer_id"] == "CUST_TEST"
        assert matching_messages[0]["total_amount"] == 15000

    finally:
        consumer.close()
