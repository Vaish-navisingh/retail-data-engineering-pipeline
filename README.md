# Retail Data Engineering Pipeline

An end-to-end retail data engineering platform integrating batch ingestion, real-time streaming, lakehouse transformations, workflow orchestration, and analytical data warehousing.

## Project Overview

This project integrates data from multiple retail sources and processes it through a Medallion Architecture using Apache Spark and Apache Iceberg.

The platform supports batch and streaming ingestion, data quality validation, incremental data processing, audit tracking, and business-oriented analytical data marts.

### Data Sources

- Shopify API
- SondaHub API and file-based ingestion
- Apache Kafka event streams

## Architecture

```text
Shopify API ───────┐
                   │
SondaHub API ──────┼──> Data Ingestion ──> Amazon S3
                   │                         │
Kafka Streams ─────┘                         ▼
                                      Iceberg Bronze
                                             │
                                             ▼
                                      Iceberg Silver
                                             │
                                             ▼
                                       Iceberg Gold
                                             │
                                             ▼
                                         Snowflake
                                             │
                                             ▼
                                    Analytics & Reporting
```

The pipeline follows the Medallion Architecture with Bronze, Silver, and Gold layers. Apache Iceberg tables are stored in Amazon S3.

## Airflow DAGs

Apache Airflow orchestrates ingestion and transformation workflows through separate DAGs for individual data sources and processing layers.

![Airflow DAGs](docs/airflow-dags.png)

## Technology Stack

| Category | Technology |
|---|---|
| Programming Language | Python |
| Data Processing | Apache Spark |
| Table Format | Apache Iceberg |
| Cloud Storage | Amazon S3 |
| Streaming | Apache Kafka |
| Workflow Orchestration | Apache Airflow |
| Data Sources | Shopify API, SondaHub API |
| Data Warehouse | Snowflake |
| Containerization | Docker |
| Version Control | Git, GitHub |

## Pipeline Workflow

### 1. Data Ingestion

- Shopify API data ingestion.
- SondaHub orders and inventory ingestion.
- Kafka streaming for clickstream, orders, payments, and inventory events.
- Batch and streaming ingestion workflows.

### 2. Bronze Layer

- Raw data ingestion into Apache Iceberg tables.
- Amazon S3-based Iceberg warehouse.
- Ingestion audit tracking.
- Source-level data management.

### 3. Silver Layer

- Data cleaning and transformation.
- Data quality validation.
- Invalid record handling and quarantine.
- Transformation audit tracking.

### 4. Gold Layer

Business-oriented analytical data marts:

- Sales Mart
- Customer Mart
- Inventory Mart
- Discount and Promotion Mart

### 5. Snowflake Integration

- Export Gold datasets in Parquet format.
- Store exported datasets in Amazon S3.
- Integrate exported datasets with Snowflake for analytical querying.

## Apache Airflow Orchestration

Separate DAGs manage source ingestion, streaming ingestion, and transformation workflows.

| DAG | Responsibility |
|---|---|
| `sondahub_ingestion` | SondaHub data ingestion |
| `shopify_ingestion` | Shopify data ingestion |
| `kafka_stream_ingestion` | Kafka stream ingestion |
| `bronze_transformation` | Bronze layer processing |
| `silver_transformation` | Silver layer processing |
| `gold_transformation` | Gold mart creation |
| `discount_promotion_mart` | Discount and promotion mart |
| `retail_master_pipeline` | Master pipeline orchestration |

The master pipeline supports full execution and read-only verification modes.

## Project Structure

```text
retail-data-engineering-pipeline/
│
├── airflow/
├── config/
├── dags/
├── data/
├── docs/
├── scripts/
├── sql/
├── src/
│   ├── ingestion/
│   │   └── api/
│   └── transformations/
│       ├── bronze/
│       ├── silver/
│       └── gold/
│
├── tests/
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## Setup and Configuration

### Prerequisites

- Python 3.12+
- Docker Desktop
- Git
- AWS account with Amazon S3 access
- Shopify API credentials
- SondaHub source access
- Snowflake account for warehouse integration

### Clone Repository

```bash
git clone https://github.com/Vaish-navisingh/retail-data-engineering-pipeline.git

cd retail-data-engineering-pipeline
```

### Configure Environment Variables

Create a local environment file from the example:

```powershell
Copy-Item .env.example .env
```

Update `.env` with your own Shopify configuration:

```env
SHOPIFY_STORE_DOMAIN=your-store.myshopify.com
SHOPIFY_CLIENT_ID=your-client-id
SHOPIFY_CLIENT_SECRET=your-client-secret
SHOPIFY_API_VERSION=2026-10
```

Configure AWS credentials using the Boto3 credential provider chain.

Use your own credentials and source configuration. Never commit `.env`, API secrets, AWS credentials, or private keys.

### Start the Services

Build and start the required services using Docker Compose:

```powershell
docker compose up -d --build
```

Check running containers:

```powershell
docker compose ps
```

## Execution

1. Configure environment variables and AWS access.
2. Build the required Docker images.
3. Start the required services using Docker Compose.
4. Open the Airflow web interface.
5. Enable the required DAGs.
6. Trigger `retail_master_pipeline` in full execution mode.
7. Use verification mode to validate Iceberg tables.
8. Review Gold marts and Snowflake integration.

## Verification Results

A previously successful Iceberg verification run reported:

| Verification Metric | Result |
|---|---:|
| Iceberg Tables Verified | 28 |
| Total Records | 30,448 |
| Failed Verification Checks | 0 |

These figures represent a recorded verification run and may change with subsequent ingestion.

## Security

- `.env` is excluded through `.gitignore`.
- `.env.example` contains placeholder configuration values only.
- AWS credentials are resolved at runtime.
- API secrets and access tokens must be stored securely.
- Never commit private keys, credentials, or sensitive configuration files.

## Future Scope

- BI dashboards and reporting integration.
- Advanced retail analytics.
- Additional data quality monitoring.
- Enhanced incremental processing and automation.

## Author

**Vaishnavi Singh**

Retail Data Engineering Pipeline