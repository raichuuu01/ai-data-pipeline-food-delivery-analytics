# Hybrid Batch and Streaming Data Pipeline for Food Delivery Analytics

An end-to-end data engineering project implementing a hybrid batch and near-real-time streaming pipeline using AWS S3, Apache Kafka, Snowflake, dbt and Apache Airflow.

The project follows a Medallion Architecture and integrates Generative AI for customer review analysis, Retrieval-Augmented Generation (RAG) and natural language querying.

## Project Highlights

- Historical dataset containing 10 million orders and approximately 23 million order items.
- Hybrid batch and streaming data ingestion.
- Kafka-based transactional event ingestion using Snowpipe Streaming.
- Schema validation and Dead Letter Queue (DLQ).
- Event versioning and duplicate handling.
- Incremental processing using Snowflake Streams and change tracking.
- Automated workflow orchestration using Apache Airflow.
- 25 successful streaming data quality tests.
- AI-powered customer feedback analysis and natural language querying.

## Tech Stack

| Layer | Technologies |
|---|---|
| Cloud Storage | AWS S3 |
| Streaming | Apache Kafka, Kafka Connect |
| Ingestion | Snowpipe Streaming, Snowflake COPY INTO |
| Processing | Python, Pydantic, SQL |
| Data Warehouse | Snowflake |
| Transformation | dbt |
| Change Tracking | Snowflake Streams |
| Orchestration | Apache Airflow |
| Containerization | Docker, Docker Compose |
| Generative AI | Ollama, Llama 3.2 |
| RAG | LangChain, ChromaDB, Nomic Embed Text |
| Interface | Streamlit |
| Version Control | Git, GitHub |

## Architecture

```mermaid
flowchart TD
    A[AWS S3 Historical Datasets]

    A --> B[Batch Ingestion]
    A --> C[Snowflake Replay Views]

    C --> D[Python Event Producer]
    D --> E{Schema Validation}

    E -->|Valid| F[Apache Kafka]
    E -->|Invalid| G[Dead Letter Queue]

    F --> H[Kafka Connect]
    H --> I[Snowpipe Streaming]

    subgraph Bronze[Bronze Layer]
        B --> J[Historical RAW Tables]
        I --> K[Streaming RAW Tables]
    end

    subgraph Silver[Silver Layer]
        J --> L[dbt Staging Models]
        K --> L
        K --> M[Snowflake Streams]
        M --> N[Change Queue]
    end

    subgraph Gold[Gold Layer]
        L --> O[Incremental Fact Tables]
        N --> O
        L --> P[Dimension Tables]
        O --> Q[Analytical Data Marts]
        P --> Q
    end

    Q --> R[Review Enrichment]
    Q --> S[Text-to-SQL]
    R --> T[Hybrid RAG]
    S --> U[Streamlit]
    T --> U

    V[Apache Airflow] -.-> B
    V -.-> L
    V -.-> O
    V -.-> Q
```

## Medallion Architecture

### Bronze Layer — Raw Data

- Historical CSV datasets stored in AWS S3.
- Batch ingestion into Snowflake using COPY INTO.
- Transactional events ingested through Kafka and Snowpipe Streaming.
- Raw JSON event payloads and Kafka metadata retained for auditing and reprocessing.

### Silver Layer — Cleaned and Validated Data

- Data type conversion and standardization.
- Schema validation.
- Null and uniqueness checks.
- Referential integrity validation.
- Deduplication using business identifiers and event versions.
- Integration of historical and streaming records.

### Gold Layer — Business Analytics

- Incremental fact tables using MERGE operations.
- Dimension tables.
- Business-specific analytical data marts.
- Customer review enrichment and sentiment analysis.

## Hybrid Data Ingestion

### Batch Processing

Reference datasets are processed using scheduled batch ingestion.

| Dataset | Processing Mode |
|---|---|
| Restaurants | Batch |
| Customers | Batch |
| Food | Batch |
| Menu | Batch |

Previously loaded transactional datasets are retained as the historical baseline.

### Streaming Processing

| Dataset | Kafka Topic |
|---|---|
| Orders | zomato_orders |
| Order Items | zomato_order_items |
| Reviews | zomato_reviews |
| Invalid Events | zomato_dlq |

Historical transactional data is replayed chronologically to simulate real-time event arrivals.

The Python producer validates records and publishes valid events to Kafka. Kafka Connect ingests these events into Snowflake using Snowpipe Streaming.

## Data Quality and Ingestion Reliability

The ingestion pipeline implements:

- Pydantic-based schema validation.
- Required field and data type validation.
- Numerical range validation.
- Dead Letter Queue for invalid records.
- Idempotent Kafka producer configuration.
- Producer delivery acknowledgements.
- Event metadata and schema versioning.
- Business-key-based deduplication.

Each event contains:

```json
{
  "event_id": "orders:10000001:1",
  "event_type": "orders",
  "event_time": "2026-12-16T10:30:00",
  "schema_version": 1,
  "event_version": 1,
  "data": {}
}
```

The `data` field contains the validated transactional record.

## Incremental Processing

Instead of rewriting the entire historical dataset during every pipeline execution, the project uses change-driven incremental processing.

```mermaid
flowchart TD
    A[New Kafka Events] --> B[Snowflake Streaming Tables]
    B --> C[Snowflake Streams]
    C --> D[Capture Changes Procedure]
    D --> E[Persistent Change Queue]
    E --> F[Identify Affected Business IDs]
    F --> G[dbt Incremental Models]
    G --> H[MERGE into Fact Tables]
    H --> I[Refresh Analytical Marts]
    I --> J[Mark Changes as Processed]
```

### Incremental Processing Features

- Snowflake Streams capture newly inserted events.
- A persistent change queue maintains pending business identifiers.
- dbt identifies affected orders and order items.
- MERGE operations insert new records or update existing records.
- Unchanged records are not unnecessarily rewritten.
- Failed transformations retain pending changes for subsequent processing.
- Successfully processed changes are acknowledged after pipeline completion.

Snowflake Streams provide change tracking within Snowflake. The project simulates source-level changes through versioned events rather than consuming a live operational database CDC log.

## Late-Arriving and Out-of-Order Data

Event versioning is used to distinguish newer and older versions of the same business record.

| Arrival Sequence | Order ID | Event Version | Order Status |
|---|---|---|---|
| First | 10000001 | 1 | Pending |
| Second | 10000001 | 3 | Delivered |
| Late Arrival | 10000001 | 2 | Confirmed |

The deduplication logic prioritizes the highest event version so that a late-arriving older event does not overwrite a newer record.

New records are identified using business keys rather than relying exclusively on the maximum order timestamp.

## Data Modelling

### Fact Tables

- `fct_orders`
- `fact_order_items`

Both fact tables use incremental materialization and MERGE-based processing.

### Dimension Tables

- Customers
- Restaurants
- Food
- Date

### Analytical Data Marts

- Daily city revenue
- Restaurant performance
- Delivery SLA
- Customer review sentiment

## Airflow Orchestration

The project separates batch and streaming transformations into two Airflow DAGs.

### Batch DAG — `zomato_batch`

Scheduled daily to handle:

- Reference data ingestion.
- Batch transformations.
- Customer review enrichment.
- AI-related analytical models.

### Streaming DAG — `zomato_streaming`

Scheduled hourly to process accumulated transactional changes.

```mermaid
flowchart TD
    A[Capture Stream Changes]
    A --> B[Build Streaming Staging Models]
    B --> C[Run Data Quality Tests]
    C --> D[Build Hybrid Staging Models]
    D --> E[Incremental Gold Processing]
    E --> F[Refresh Analytical Marts]
    F --> G[Acknowledge Processed Changes]
```

### Workflow Reliability

- Task retries.
- Data quality validation.
- Dependency management.
- Maximum active run limits.
- Shared Airflow resource pool.
- Persistent change tracking.

Kafka ingestion operates independently of the scheduled dbt transformation workflow.

## Data Quality Testing

dbt tests are used to validate data at the transformation layer.

The streaming models include 25 data quality tests covering:

- Unique identifiers.
- Not-null constraints.
- Referential integrity.
- Valid order amounts.
- Positive order quantities.
- Valid customer review ratings.

Invalid ingestion records are separately routed to the Kafka Dead Letter Queue.

## AI Applications

### Review Enrichment

Uses Llama 3.2 to extract:

- Customer sentiment.
- Sentiment scores.
- Review topics.
- Key customer issues.

Enriched results are stored in Snowflake for further analysis.

### Hybrid RAG

Combines semantic search and SQL-based keyword retrieval to answer questions about customer feedback.

Features include:

- Document chunking and embedding.
- Persistent ChromaDB vector storage.
- City-based metadata filtering.
- Duplicate-aware retrieval.
- SQL-based numerical analysis.

### Text-to-SQL

Converts natural language questions into Snowflake SQL queries.

Users can review generated SQL, execute it and visualize the results through Streamlit.

## Project Structure

```text
├── ai/
│   ├── enrich_reviews.py
│   ├── rag_chat.py
│   └── sql_chat.py
│
├── airflow/
│   ├── dags/
│   │   ├── zomato_batch.py
│   │   └── zomato_streaming.py
│   ├── Dockerfile
│   └── docker-compose.yaml
│
├── streaming/
│   ├── connect/
│   │   └── snowflake-sink.json
│   ├── docker-compose.yml
│   ├── Dockerfile
│   ├── producer.py
│   ├── schemas.py
│   ├── validator.py
│   ├── test_connection.py
│   └── test_validator.py
│
├── zomato/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_stream_orders.sql
│   │   │   ├── stg_stream_order_items.sql
│   │   │   ├── stg_stream_reviews.sql
│   │   │   ├── stg_pending_changes.sql
│   │   │   └── ...
│   │   └── marts/
│   ├── macros/
│   ├── snapshots/
│   ├── tests/
│   └── dbt_project.yml
│
├── .gitignore
└── README.md
```

## Running the Project

### 1. Configure the Environment

Configure AWS S3, Snowflake, dbt profiles, Kafka Connect authentication and the required environment variables.

Create local environment and secret files without committing credentials to Git.

### 2. Start Kafka and Kafka Connect

```bash
cd streaming
docker compose up -d
```

Create the required Kafka topics and register the Snowflake sink connector if they have not already been configured.

### 3. Validate Connectivity

```bash
python test_connection.py
python test_validator.py
```

### 4. Start Streaming Events

```bash
python producer.py
```

The producer supports configurable historical replay limits and replay speed.

### 5. Run dbt Transformations

From the dbt project directory:

```bash
dbt run
dbt test
```

Run streaming-specific tests:

```bash
dbt test --select "stg_stream_*"
```

### 6. Start Airflow

From the `airflow` directory:

```bash
docker compose up -d
```

Open the Airflow interface at:

http://localhost:8080

### 7. Generate dbt Documentation

```bash
dbt docs generate
dbt docs serve
```

### 8. Download Ollama Models

```bash
ollama pull llama3.2:3b
ollama pull nomic-embed-text
```

### 9. Launch AI Applications

From the `ai` directory:

```bash
streamlit run rag_chat.py
```

```bash
streamlit run sql_chat.py
```

## Project Results

| Metric | Result |
|---|---:|
| Historical orders | 10,000,000 |
| Historical order items | 22,998,179 |
| Kafka topics | 4 |
| Valid events in sample replay | 304 |
| Invalid events in corrected sample replay | 0 |
| Successful streaming dbt tests | 25 |
| Airflow DAGs | 2 |

## Limitations and Future Enhancements

- Streaming events are simulated using historical data replay.
- Source-level operational database CDC is a future enhancement.
- Event-time watermarking is not currently implemented.
- Further end-to-end testing of out-of-order events and queue acknowledgement is required.
- Automated self-healing, alerting and DLQ reprocessing are planned enhancements.

## Security

Datasets, credentials, private authentication keys, logs and generated vector databases are excluded from the repository.
