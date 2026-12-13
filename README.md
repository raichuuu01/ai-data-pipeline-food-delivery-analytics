# AI-Powered Data Pipeline for Food Delivery Analytics

An end-to-end data engineering project that processes food delivery data and integrates Generative AI for customer review analysis and natural language querying.

## Tech Stack

- **Storage:** AWS S3, Apache Iceberg
- **Processing:** Apache Spark, Python
- **Data Warehouse:** Snowflake
- **Transformation:** dbt, SQL
- **Orchestration:** Apache Airflow, Docker
- **AI:** Ollama, Llama 3.2, LangChain, ChromaDB, Nomic Embed Text
- **Interface:** Streamlit

## Architecture

```mermaid
flowchart TD
    A[Source Data] --> B[AWS S3]
    B --> C[Spark / Iceberg]
    B --> D[Snowflake RAW]
    D --> E[dbt Staging]
    E --> F[Fact and Dimension Tables]
    F --> G[Data Marts]
    D --> H[LLM Review Enrichment]
    H --> I[Sentiment Mart]
    E --> J[Hybrid RAG]
    G --> K[Text-to-SQL]
    J --> L[Streamlit]
    K --> L
```

## Data Pipeline

- Ingest food delivery datasets into AWS S3 and Snowflake.
- Clean and transform raw data using dbt.
- Build fact tables, dimension tables and analytical marts.
- Automate ingestion, transformation and review enrichment using Airflow.

## Data Modelling

**Fact tables**
- Orders
- Order items

**Dimension tables**
- Customers
- Restaurants
- Food
- Date

**Data marts**
- Daily city revenue
- Restaurant performance
- Delivery SLA
- Customer review sentiment

## Airflow Orchestration

```mermaid
flowchart LR
    A[reload_raw] --> B[dbt_build_core]
    B --> C[enrich_reviews]
    C --> D[dbt_build_ai]
```

The pipeline is scheduled to run daily using Airflow in a Docker environment.

## AI Applications

### Review Enrichment

Uses Llama 3.2 to extract sentiment, sentiment scores, topics and key issues from customer reviews. Results are stored in Snowflake for further analysis.

### Hybrid RAG

Combines semantic search and SQL-based keyword retrieval to answer questions about customer feedback.

- Document chunking and embedding
- Persistent ChromaDB vector storage
- City-based metadata filtering
- Duplicate-aware retrieval
- SQL-based numerical analysis

### Text-to-SQL

Converts natural language questions into Snowflake SQL queries. Users can review the generated SQL, execute it and visualize the results through Streamlit.

## Project Structure

```
├── ai/
│   ├── enrich_reviews.py
│   ├── rag_chat.py
│   └── sql_chat.py
├── airflow/
│   ├── dags/
│   ├── Dockerfile
│   └── docker-compose.yaml
├── zomato/
│   ├── models/
│   ├── macros/
│   ├── snapshots/
│   ├── tests/
│   └── dbt_project.yml
├── .gitignore
└── README.md
```

## Running the Project

Configure AWS, Snowflake, dbt profiles and the required environment variables before execution.

Download the Ollama models:

```bash
ollama pull llama3.2:3b
ollama pull nomic-embed-text
```

Start Airflow from the `airflow` directory:

```bash
docker compose up -d
```

Generate dbt documentation from the `zomato` directory:

```bash
dbt docs generate
dbt docs serve
```

Launch the applications from the `ai` directory:

```bash
streamlit run rag_chat.py
```

```bash
streamlit run sql_chat.py
```

Datasets, credentials, logs and generated vector databases are excluded from the repository.
