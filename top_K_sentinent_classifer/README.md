# Top-K Sentiment Classifier: Kafka-Based Data Ingestion Pipeline

## Problem Statement

Design a data ingestion pipeline that accepts high-volume input records, preprocesses them, stores useful representations in a vector database, and sends selected context to a model for sentiment prediction.

The system must handle bursty traffic. Some downstream services, especially preprocessing and model inference, can only process a limited number of records per second. Kafka is used as the event backbone so records are buffered, replayable, and processed at the speed each downstream stage can safely support.

## Scenario

Sources such as applications, devices, logs, or customer feedback systems continuously send text records into the platform. Each record needs to be:

1. Ingested reliably.
2. Validated and normalized.
3. Checked for harmful, malformed, duplicate, or unwanted content.
4. Embedded into a vector representation.
5. Stored in a vector database with useful metadata.
6. Used to retrieve the top `K` similar records.
7. Sent to a model for sentiment prediction.
8. Stored as a final prediction result.

The preprocessing service can process only `X` records per second. If the source sends more than `X` records per second, Kafka retains the extra records until consumers catch up.

## Why Kafka Fits

Kafka is a good fit because this pipeline needs:

- Durable event storage.
- Replay when downstream services fail or lose data.
- Backpressure when preprocessing or inference is slower than ingestion.
- Multiple independent consumers over the same data.
- Partitioning for horizontal scale.
- Consumer offsets to track progress.

In this design, Kafka should be understood as one Kafka cluster with multiple topics, not many separate Kafka services.

```text
Single Kafka Cluster
  - topic: raw-events
  - topic: clean-events
  - topic: rejected-events
  - topic: embedding-ready-events
  - topic: prediction-completed
```

## High-Level Design

```mermaid
flowchart LR
    Source["Data Sources"] --> Ingestion["Ingestion API"]
    Ingestion --> RawTopic[("Kafka Topic: raw-events")]

    RawTopic --> Preprocess["Preprocessing Consumer Group"]
    Preprocess --> CleanTopic[("Kafka Topic: clean-events")]
    Preprocess --> RejectedTopic[("Kafka Topic: rejected-events")]

    CleanTopic --> Embedder["Embedding Service"]
    Embedder -->|"store embedding + metadata"| VectorDB[("Vector Database")]
    Embedder -->|"publish ready event"| ReadyTopic[("Kafka Topic: embedding-ready-events")]

    ReadyTopic -->|"consume ready event"| Predictor["Prediction Consumer Group"]
    Predictor -->|"query top K similar records"| VectorDB
    VectorDB -->|"return top K records"| Predictor
    Predictor -->|"send record + context"| Model["Sentiment Model Service"]
    Model -->|"return prediction"| Predictor
    Predictor -->|"store prediction result"| PredictionDB[("Prediction Database")]
    Predictor -->|"publish after DB write succeeds"| CompletedTopic[("Kafka Topic: prediction-completed")]

    CompletedTopic --> Consumers["Result API / Analytics / Notifications"]
```

How to read the Vector DB arrows:

- `Embedding Service -> Vector Database` means the embedding service writes the embedding and metadata into searchable storage.
- `Embedding Service -> embedding-ready-events` means the embedding service publishes a small Kafka event saying the record is ready for prediction.
- `Prediction Consumer Group -> Vector Database` means the prediction service asks the vector database for similar records.
- `Vector Database -> Prediction Consumer Group` means the vector database returns the top `K` matching records.
- `Prediction Consumer Group -> Sentiment Model Service` means the prediction service sends input to the model.
- `Sentiment Model Service -> Prediction Consumer Group` means the model returns a prediction result. The model service does not directly own database writes or Kafka publishing in this design.
- `Prediction Consumer Group -> Prediction Database` means the prediction service stores the result durably.
- `Prediction Consumer Group -> prediction-completed` means the prediction service publishes a completion event after the database write succeeds.

Kafka carries events. The vector database stores searchable state and handles top-`K` similarity search. There is no separate clustering service in this v1 design.

## Pipeline Stages

### 1. Ingestion API

The ingestion API receives records from external sources and publishes them to Kafka.

Responsibilities:

- Authenticate and authorize source clients.
- Validate basic request shape.
- Generate a unique `event_id`.
- Attach ingestion metadata.
- Publish to `raw-events`.

Example raw event:

```json
{
  "event_id": "evt_123",
  "source_id": "mobile_app",
  "record_id": "rec_456",
  "text": "The product quality was excellent but delivery was late.",
  "created_at": "2026-04-21T15:00:00Z",
  "schema_version": 1
}
```

### 2. Raw Events Topic

`raw-events` stores the original ingested records.

This topic acts as the durable input log. If preprocessing has a bug or goes down, the service can replay records from Kafka by resetting its consumer offset.

Partitioning strategy:

- Use `source_id` if records from the same source must stay ordered.
- Use `record_id` or `event_id` if even distribution matters more than ordering.

### 3. Preprocessing Service

The preprocessing service consumes from `raw-events`.

Responsibilities:

- Schema validation.
- Text normalization.
- Deduplication.
- Harmful content detection.
- Removal of invalid or unwanted data.
- Producing clean records to `clean-events`.
- Producing rejected records to `rejected-events`.

If preprocessing can only handle `X` records per second, Kafka keeps the remaining records in `raw-events`. Consumer lag becomes the key signal showing backlog.

### 4. Clean Events Topic

`clean-events` contains records that passed preprocessing.

This creates a clean contract between preprocessing and later stages. Embedding and prediction services do not need to know how raw records were cleaned.

### 5. Embedding and Vector Indexing

The embedding service converts clean text into vector embeddings.

The vector database stores those embeddings and supports top-`K` nearest-neighbor search. In this design, `K` means the number of similar records returned by the vector database.

Example vector metadata:

```json
{
  "event_id": "evt_123",
  "record_id": "rec_456",
  "embedding_id": "emb_789",
  "model_version": "embedding-v1",
  "created_at": "2026-04-21T15:01:00Z"
}
```

The vector database stores:

- `record_id`
- embedding vector
- source metadata
- timestamps
- model versions

After storing this searchable data, the embedding service publishes a lightweight `embedding-ready-events` message. That Kafka message should not contain the full vector data. It only needs enough metadata for downstream services to know which record is ready.

Example ready event:

```json
{
  "event_id": "evt_123",
  "record_id": "rec_456",
  "embedding_id": "emb_789"
}
```

The vector database is responsible for similarity search. Most vector databases already provide approximate nearest-neighbor indexes such as HNSW, IVF, PQ, or similar approaches. For the first version, do not add a separate clustering service or implement K-means yourself.

Clustering can be discussed as a later optimization. For example, if the system has billions of vectors, a team might group vectors into coarse buckets before search. But that is an optimization inside the indexing/search strategy, not a required service in the main pipeline.

### 6. Prediction Service

The prediction service consumes from `embedding-ready-events`.

For each incoming record, it:

1. Reads the record metadata.
2. Queries the vector database for the top `K` similar records.
3. Builds a prediction request using the record plus top `K` context.
4. Sends a batch to the sentiment model service.
5. Receives prediction results from the model service.
6. Stores the prediction in the prediction database.
7. Publishes `prediction-completed` after the database write succeeds.

The prediction service initiates the vector DB query. The vector DB then returns matching records. The diagram shows both directions to make the request and response clear.

The sentiment model service should usually only do inference: it receives model input and returns prediction output. The prediction service owns the workflow around inference, including database writes and Kafka publishing.

The completion event should be published only after the prediction result is durably stored. If the system publishes `prediction-completed` before the database write succeeds, downstream systems may try to read a prediction that does not exist yet.

Example prediction result:

```json
{
  "record_id": "rec_456",
  "sentiment": "mixed",
  "confidence": 0.87,
  "model_version": "sentiment-v3",
  "top_k_context_count": 10,
  "created_at": "2026-04-21T15:02:00Z"
}
```

## Backpressure

Kafka gives the system controlled backpressure.

If ingestion receives 10,000 records per second but preprocessing can process only 2,000 records per second:

```text
8,000 records per second remain in raw-events as backlog.
Preprocessing workers continue consuming at their safe rate.
Consumer lag increases and triggers alerts or autoscaling.
```

Important metrics:

- Kafka consumer lag.
- Records ingested per second.
- Records processed per second.
- Preprocessing error rate.
- Model inference latency.
- Prediction completion latency.
- Dead-letter or rejected event count.

## Failure Handling

### Preprocessing Failure

If preprocessing goes down:

```text
raw-events keeps receiving records.
Consumer lag grows.
When preprocessing recovers, it resumes from the last committed offset.
```

### Invalid Data

Bad records are not dropped silently.

```text
raw-events -> preprocessing -> rejected-events
```

The rejected topic can be used for audit, debugging, manual review, or later reprocessing.

### Prediction Failure

If model inference fails:

- Retry transient failures.
- Send repeated failures to a dead-letter topic.
- Do not commit Kafka offsets until the prediction result is durably stored.

If the prediction database write succeeds but publishing `prediction-completed` fails, downstream consumers may not be notified even though the result exists. In production systems, use a transactional outbox pattern:

1. Write the prediction result and an outbox event in the same database transaction.
2. Let an outbox publisher read unpublished events from the database.
3. Publish those events to Kafka.
4. Mark the outbox event as published.

This avoids consistency bugs between the database and Kafka.

### Duplicate Processing

Kafka consumers should assume at-least-once delivery. A record may be processed more than once if a worker crashes after writing data but before committing its offset.

Use idempotency keys such as:

- `event_id`
- `record_id`
- `model_version`

Example database constraint:

```text
unique(record_id, model_version)
```

This prevents duplicate predictions from corrupting results.

## Staff-Level Design Notes

A strong system design answer should explicitly cover:

- Kafka topics and consumer groups.
- Partitioning strategy.
- Backpressure and consumer lag.
- Retry and dead-letter topics.
- Offset commit strategy.
- Idempotent writes.
- Schema versioning.
- Data retention and replay policy.
- Model versioning.
- Vector DB indexing and metadata design.
- Top-`K` nearest-neighbor search.
- Why a separate clustering service is not required in v1.
- Monitoring and alerting.
- Reprocessing strategy after bugs or model upgrades.

## Interview Talking Points

For this design, say that the vector database owns similarity search. The application stores embeddings in the vector database, then queries it for the top `K` nearest records when prediction is needed.

Use this wording:

```text
K means the number of nearest neighbors returned by the vector database.
I do not need a separate clustering service in the core design.
The vector database handles nearest-neighbor search through its index.
If scale becomes very large, I can tune the vector index or add coarse grouping as an optimization later.
```

Key concepts:

- **Embedding**: numeric representation of text.
- **Vector DB**: storage and search layer for embeddings.
- **Top-K search**: query that returns the `K` most similar vectors.
- **ANN**: approximate nearest-neighbor search used by vector databases for scale.
- **Index tuning**: configuring the vector database for speed, recall, and memory tradeoffs.
- **K-means**: a clustering algorithm. It is not required for this v1 pipeline.

In an interview, do not introduce K-means unless the interviewer asks how to optimize search at massive scale. The stronger default answer is that the vector database already provides the indexing/search capability.

## Open Design Questions

- What is the expected ingestion rate?
- What is the maximum preprocessing throughput `X`?
- What is the model batch size `B`?
- How many similar records should `K` include?
- What vector database should be used?
- What vector index settings are needed for the target latency and recall?
- Does ordering matter per source or per user?
- How long should Kafka retain raw records?
- Should rejected data be permanently stored or expire?
- How are model versions compared and rolled back?
- Should predictions be real-time, near-real-time, or batch-oriented?

## Summary

This design uses Kafka as a durable event backbone for a top-K sentiment classification pipeline. The main benefit is that ingestion can continue even when preprocessing, embedding, vector indexing, or model inference runs slower than incoming traffic. Each stage is isolated by Kafka topics, making the system easier to scale, replay, debug, and evolve.

Kafka is used to notify downstream services that work is ready. The vector database is used when the prediction service needs to search for the top `K` similar records. The prediction service calls the vector database, and the vector database returns the matching records.

The sentiment model service only performs inference. The prediction service calls the model, stores the result in the prediction database, and then publishes a `prediction-completed` event. At production scale, a transactional outbox is the safer way to keep database writes and Kafka events consistent.

There is no standalone clustering service in this core design. If the dataset becomes extremely large, clustering or coarse grouping can be considered as a vector search optimization, but the first design should rely on the vector database's built-in nearest-neighbor search.

## Runnable Kafka Prototype

The runnable code lives under [src/README.md](/home/mathesh/Documents/code/System_Design/top_K_sentinent_classifer/src/README.md).

File structure:

```text
top_K_sentinent_classifer/
  README.md
  src/
    README.md
    docker-compose.yml
    Dockerfile
    requirements.txt
    .env.example
    producer.py
    worker.py
    kafka_utils.py
    mock_logic.py
    data/
      .gitkeep
```

The outer README stays focused on the system design. The `src/README.md` file explains the runnable app, mock components, Docker commands, and the `src/data/` folder.

Source code for testing this sample design with Kafka is inside [`src/`](/home/mathesh/Documents/code/System_Design/top_K_sentinent_classifer/src); see it if you want real-world-ish local testing.
