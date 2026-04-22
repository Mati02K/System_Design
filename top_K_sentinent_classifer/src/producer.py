import argparse
import random
import time
import uuid
from typing import Any

import requests

from kafka_utils import RAW_EVENTS_TOPIC, createProducer, publishJson, waitForKafka


HN_NEW_STORIES_URL = "https://hacker-news.firebaseio.com/v0/newstories.json"
HN_ITEM_URL = "https://hacker-news.firebaseio.com/v0/item/{itemId}.json"

FAKE_SENTENCES = [
    "This tool is great and useful for debugging production issues",
    "The new release is slow and broken for several users",
    "I have a question about distributed queues and event streams",
    "The documentation is good but the setup experience is poor",
    "This design is excellent for learning Kafka backpressure",
    "The service became worse after the latest deployment",
    "The idea is nice and the implementation looks useful",
    "The pipeline is neutral and mostly processes simple records",
]


def buildRawEvent(sourceId: str, recordId: str, text: str, metadata: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "eventId": str(uuid.uuid4()),
        "sourceId": sourceId,
        "recordId": recordId,
        "text": text,
        "metadata": metadata or {},
        "createdAt": int(time.time()),
        "schemaVersion": 1,
    }


def fetchHackerNewsEvents(limit: int) -> list[dict[str, Any]]:
    response = requests.get(HN_NEW_STORIES_URL, timeout=20)
    response.raise_for_status()
    itemIds = response.json()[:limit]
    events = []
    for itemId in itemIds:
        itemResponse = requests.get(HN_ITEM_URL.format(itemId=itemId), timeout=20)
        itemResponse.raise_for_status()
        item = itemResponse.json() or {}
        text = item.get("title") or item.get("text") or ""
        if not text:
            continue
        events.append(
            buildRawEvent(
                sourceId="hacker-news",
                recordId=f"hn-{itemId}",
                text=text,
                metadata={
                    "url": item.get("url"),
                    "score": item.get("score"),
                    "author": item.get("by"),
                    "type": item.get("type"),
                },
            )
        )
    return events


def generateFakeEvents(limit: int, invalidEvery: int) -> list[dict[str, Any]]:
    events = []
    for index in range(limit):
        text = random.choice(FAKE_SENTENCES)
        if invalidEvery > 0 and index > 0 and index % invalidEvery == 0:
            text = ""
        events.append(
            buildRawEvent(
                sourceId="fake-generator",
                recordId=f"fake-{index}",
                text=text,
                metadata={"sequenceNumber": index},
            )
        )
    return events


def publishEvents(events: list[dict[str, Any]]) -> None:
    waitForKafka()
    producer = createProducer("top-k-raw-producer")
    for event in events:
        publishJson(producer, RAW_EVENTS_TOPIC, event, key=event["recordId"])
    producer.flush()
    print(f"published raw events count={len(events)} topic={RAW_EVENTS_TOPIC}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish raw events into Kafka.")
    parser.add_argument("mode", choices=["hn", "fake"])
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--invalid-every", dest="invalidEvery", type=int, default=0)
    args = parser.parse_args()

    if args.mode == "hn":
        events = fetchHackerNewsEvents(args.limit)
    else:
        events = generateFakeEvents(args.limit, args.invalidEvery)

    publishEvents(events)


if __name__ == "__main__":
    main()
