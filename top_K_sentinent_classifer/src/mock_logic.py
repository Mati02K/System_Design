import html
import math
import re
from typing import Any


POSITIVE_WORDS = {
    "amazing",
    "awesome",
    "excellent",
    "good",
    "great",
    "love",
    "nice",
    "useful",
}

NEGATIVE_WORDS = {
    "awful",
    "bad",
    "broken",
    "hate",
    "poor",
    "slow",
    "terrible",
    "worse",
}


def cleanText(text: str | None) -> str:
    if not text:
        return ""
    withoutTags = re.sub(r"<[^>]+>", " ", text)
    decodedText = html.unescape(withoutTags)
    normalizedText = re.sub(r"\s+", " ", decodedText).strip().lower()
    return normalizedText


def tokenize(text: str) -> list[str]:
    return re.findall(r"[a-z0-9']+", text.lower())


def createFakeEmbedding(text: str) -> list[float]:
    words = tokenize(text)
    wordCount = len(words)
    characterCount = len(text)
    positiveCount = sum(1 for word in words if word in POSITIVE_WORDS)
    negativeCount = sum(1 for word in words if word in NEGATIVE_WORDS)
    questionCount = text.count("?")
    averageWordLength = (sum(len(word) for word in words) / wordCount) if wordCount else 0.0
    return [
        characterCount / 1000.0,
        wordCount / 100.0,
        positiveCount,
        negativeCount,
        questionCount,
        averageWordLength / 20.0,
    ]


def predictSentiment(text: str, similarRecords: list[dict[str, Any]] | None = None) -> str:
    words = tokenize(text)
    positiveScore = sum(1 for word in words if word in POSITIVE_WORDS)
    negativeScore = sum(1 for word in words if word in NEGATIVE_WORDS)
    contextBias = 0
    for record in similarRecords or []:
        sentiment = record.get("sentiment")
        if sentiment == "positive":
            contextBias += 1
        elif sentiment == "negative":
            contextBias -= 1

    totalScore = positiveScore - negativeScore + (contextBias * 0.1)
    if totalScore > 0:
        return "positive"
    if totalScore < 0:
        return "negative"
    return "neutral"


def vectorDistance(leftVector: list[float], rightVector: list[float]) -> float:
    return math.sqrt(sum((left - right) ** 2 for left, right in zip(leftVector, rightVector)))


def findTopKSimilar(
    targetEmbedding: list[float],
    records: list[dict[str, Any]],
    targetRecordId: str,
    topK: int,
) -> list[dict[str, Any]]:
    candidates = []
    for record in records:
        if record.get("recordId") == targetRecordId:
            continue
        embedding = record.get("embedding")
        if not isinstance(embedding, list):
            continue
        candidates.append((vectorDistance(targetEmbedding, embedding), record))

    candidates.sort(key=lambda item: item[0])
    return [record for _, record in candidates[:topK]]
