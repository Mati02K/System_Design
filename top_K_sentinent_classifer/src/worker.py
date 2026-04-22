import argparse
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from kafka_utils import (
    CLEAN_EVENTS_TOPIC,
    EMBEDDING_READY_TOPIC,
    PREDICTION_COMPLETED_TOPIC,
    PREDICTION_FAILED_TOPIC,
    RAW_EVENTS_TOPIC,
    REJECTED_EVENTS_TOPIC,
    createConsumer,
    createProducer,
    publishJson,
    readJson,
    waitForKafka,
)
from mock_logic import cleanText, createFakeEmbedding, findTopKSimilar, predictSentiment


DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
EMBEDDINGS_PATH = DATA_DIR / "embeddings.jsonl"
PREDICTIONS_PATH = DATA_DIR / "predictions.jsonl"
REJECTED_PATH = DATA_DIR / "rejected.jsonl"


def getWorkerDelaySeconds() -> float:
    return float(os.getenv("WORKER_DELAY_SECONDS", "0.1"))


def getTopK() -> int:
    return int(os.getenv("TOP_K", "5"))


def appendJsonl(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(payload, separators=(",", ":")) + "\n")


def readJsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    records = []
    with path.open("r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def runConsumerLoop(groupId: str, topic: str, handler: Any) -> None:
    waitForKafka()
    consumer = createConsumer(groupId, [topic])
    producer = createProducer(groupId)
    print(f"worker started mode={groupId} topic={topic}")
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"kafka message error error={message.error()}")
                continue
            event = readJson(message)
            try:
                handler(event, producer)
                producer.flush()
                consumer.commit(message=message)
            except Exception as error:
                print(f"handler failed groupId={groupId} error={error} eventId={event.get('eventId')}")
    except KeyboardInterrupt:
        print(f"worker stopping mode={groupId}")
    finally:
        consumer.close()


def handlePreprocess(event: dict[str, Any], producer: Any) -> None:
    time.sleep(getWorkerDelaySeconds())
    cleanedText = cleanText(event.get("text"))
    if not cleanedText:
        rejectedEvent = {
            **event,
            "reason": "empty_text_after_cleaning",
            "rejectedAt": int(time.time()),
        }
        appendJsonl(REJECTED_PATH, rejectedEvent)
        publishJson(producer, REJECTED_EVENTS_TOPIC, rejectedEvent, key=event.get("recordId"))
        print(f"rejected recordId={event.get('recordId')}")
        return

    cleanEvent = {
        **event,
        "text": cleanedText,
        "preprocessedAt": int(time.time()),
    }
    publishJson(producer, CLEAN_EVENTS_TOPIC, cleanEvent, key=cleanEvent["recordId"])
    print(f"preprocessed recordId={cleanEvent['recordId']}")


def handleEmbed(event: dict[str, Any], producer: Any) -> None:
    time.sleep(getWorkerDelaySeconds())
    embedding = createFakeEmbedding(event["text"])
    embeddingRecord = {
        "eventId": event["eventId"],
        "recordId": event["recordId"],
        "embeddingId": str(uuid.uuid4()),
        "text": event["text"],
        "embedding": embedding,
        "modelVersion": "fake-embedding-v1",
        "createdAt": int(time.time()),
    }
    appendJsonl(EMBEDDINGS_PATH, embeddingRecord)
    readyEvent = {
        "eventId": event["eventId"],
        "recordId": event["recordId"],
        "embeddingId": embeddingRecord["embeddingId"],
        "createdAt": int(time.time()),
    }
    publishJson(producer, EMBEDDING_READY_TOPIC, readyEvent, key=readyEvent["recordId"])
    print(f"embedded recordId={readyEvent['recordId']}")


def handlePredict(event: dict[str, Any], producer: Any) -> None:
    time.sleep(getWorkerDelaySeconds())
    embeddings = readJsonl(EMBEDDINGS_PATH)
    targetRecord = next((record for record in embeddings if record.get("recordId") == event.get("recordId")), None)
    if not targetRecord:
        failedEvent = {
            **event,
            "reason": "embedding_not_found",
            "failedAt": int(time.time()),
        }
        publishJson(producer, PREDICTION_FAILED_TOPIC, failedEvent, key=event.get("recordId"))
        print(f"prediction failed recordId={event.get('recordId')} reason=embedding_not_found")
        return

    similarRecords = findTopKSimilar(
        targetEmbedding=targetRecord["embedding"],
        records=embeddings,
        targetRecordId=targetRecord["recordId"],
        topK=getTopK(),
    )
    sentiment = predictSentiment(targetRecord["text"], similarRecords)
    prediction = {
        "eventId": event["eventId"],
        "recordId": event["recordId"],
        "sentiment": sentiment,
        "modelVersion": "fake-sentiment-v1",
        "topKContextCount": len(similarRecords),
        "topKRecordIds": [record["recordId"] for record in similarRecords],
        "createdAt": int(time.time()),
    }
    appendJsonl(PREDICTIONS_PATH, prediction)
    publishJson(producer, PREDICTION_COMPLETED_TOPIC, prediction, key=prediction["recordId"])
    print(f"predicted recordId={prediction['recordId']} sentiment={prediction['sentiment']}")


def handleCompleted(event: dict[str, Any], producer: Any) -> None:
    del producer
    print(
        "completed "
        f"recordId={event.get('recordId')} "
        f"sentiment={event.get('sentiment')} "
        f"topKContextCount={event.get('topKContextCount')}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one pipeline worker mode.")
    parser.add_argument("mode", choices=["preprocess", "embed", "predict", "completed"])
    args = parser.parse_args()

    if args.mode == "preprocess":
        runConsumerLoop("preprocessor", RAW_EVENTS_TOPIC, handlePreprocess)
    elif args.mode == "embed":
        runConsumerLoop("embedder", CLEAN_EVENTS_TOPIC, handleEmbed)
    elif args.mode == "predict":
        runConsumerLoop("predictor", EMBEDDING_READY_TOPIC, handlePredict)
    else:
        runConsumerLoop("completed-consumer", PREDICTION_COMPLETED_TOPIC, handleCompleted)


if __name__ == "__main__":
    main()
