import json
import os
import time
from typing import Any

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic


RAW_EVENTS_TOPIC = os.getenv("RAW_EVENTS_TOPIC", "raw-events")
CLEAN_EVENTS_TOPIC = os.getenv("CLEAN_EVENTS_TOPIC", "clean-events")
REJECTED_EVENTS_TOPIC = os.getenv("REJECTED_EVENTS_TOPIC", "rejected-events")
EMBEDDING_READY_TOPIC = os.getenv("EMBEDDING_READY_TOPIC", "embedding-ready-events")
PREDICTION_COMPLETED_TOPIC = os.getenv("PREDICTION_COMPLETED_TOPIC", "prediction-completed")
PREDICTION_FAILED_TOPIC = os.getenv("PREDICTION_FAILED_TOPIC", "prediction-failed")

DEFAULT_TOPICS = [
    RAW_EVENTS_TOPIC,
    CLEAN_EVENTS_TOPIC,
    REJECTED_EVENTS_TOPIC,
    EMBEDDING_READY_TOPIC,
    PREDICTION_COMPLETED_TOPIC,
    PREDICTION_FAILED_TOPIC,
]


def getBootstrapServers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def createProducer(clientId: str = "top-k-producer") -> Producer:
    return Producer(
        {
            "bootstrap.servers": getBootstrapServers(),
            "client.id": clientId,
            "acks": "all",
        }
    )


def createConsumer(groupId: str, topics: list[str]) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": getBootstrapServers(),
            "group.id": groupId,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(topics)
    return consumer


def createTopics(topicNames: list[str] | None = None, partitions: int = 3) -> None:
    adminClient = AdminClient({"bootstrap.servers": getBootstrapServers()})
    topics = [
        NewTopic(topic, num_partitions=partitions, replication_factor=1)
        for topic in (topicNames or DEFAULT_TOPICS)
    ]
    futures = adminClient.create_topics(topics)
    for topicName, future in futures.items():
        try:
            future.result()
            print(f"created topic topicName={topicName}")
        except KafkaException as error:
            message = str(error)
            if "TOPIC_ALREADY_EXISTS" in message:
                print(f"topic already exists topicName={topicName}")
            else:
                raise


def waitForKafka(maxAttempts: int = 30, sleepSeconds: float = 2.0) -> None:
    lastError: Exception | None = None
    for attemptNumber in range(1, maxAttempts + 1):
        try:
            createTopics(DEFAULT_TOPICS)
            return
        except Exception as error:
            lastError = error
            print(f"waiting for kafka attempt={attemptNumber} error={error}")
            time.sleep(sleepSeconds)
    raise RuntimeError("Kafka did not become ready") from lastError


def publishJson(producer: Producer, topic: str, payload: dict[str, Any], key: str | None = None) -> None:
    encodedPayload = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    encodedKey = key.encode("utf-8") if key else None
    producer.produce(topic, key=encodedKey, value=encodedPayload)
    producer.poll(0)


def readJson(message: Any) -> dict[str, Any]:
    value = message.value()
    if value is None:
        return {}
    return json.loads(value.decode("utf-8"))
