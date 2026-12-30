# Retail Data Engineering Pipeline



An end-to-end retail data engineering platform integrating batch ingestion, real-time streaming, lakehouse transformations, workflow orchestration, and analytical data warehousing.



## Project Overview



This project integrates data from multiple retail sources and processes it through a Medallion Architecture using Apache Spark and Apache Iceberg.



### Data Sources

- Shopify API

- SondaHub API and file-based ingestion

- Apache Kafka event streams



\## Architecture



```text

Shopify API ───────┐

SondaHub API ──────┼──> Ingestion ──> Amazon S3

Kafka Streams ─────┘                    │

&#x20;                                 Iceberg Bronze

&#x20;                                       │

&#x20;                                       ▼

&#x20;                                 Iceberg Silver

&#x20;                                       │

&#x20;                                       ▼

&#x20;                                  Iceberg Gold

&#x20;                                       │

&#x20;                                       ▼

&#x20;                                   Snowflake

&#x20;                                       │

&#x20;                                       ▼

&#x20;                             Analytics \& Reporting

```


## Airflow DAGs

The pipeline is orchestrated using Apache Airflow with separate DAGs for each ingestion source and transformation layer.

![Airflow DAGs](https://github.com/Vaish-navisingh/retail-data-engineering-pipeline/blob/main/docs/airflow-dags.png)

## Technology Stack




| Category | Technology |

|---|---|

| Programming | Python |

| Processing | Apache Spark |

| Table Format | Apache Iceberg |

| Cloud Storage | Amazon S3 |

| Streaming | Apache Kafka |

| Orchestration | Apache Airflow |

| APIs | Shopify, SondaHub |

| Data Warehouse | Snowflake |

| Containerization | Docker |

| Version Control | Git, GitHub |



## Pipeline Workflow



### 1. Data Ingestion

- Shopify API data ingestion.

- SondaHub orders and inventory ingestion.

- Kafka streaming for clickstream, orders, payments and inventory events.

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



Business-oriented analytical marts:



- Sales Mart

- Customer Mart

- Inventory Mart

- Discount and Promotion Mart



### 5. Snowflake Integration

- Export Gold datasets in Parquet format.

- Store exports in Amazon S3.

- Integrate exported datasets with Snowflake for analytical querying.



## Apache Airflow Orchestration



Separate DAGs manage ingestion and transformation workflows.



| DAG | Responsibility |

|---|---|

| sondahub\_ingestion | SondaHub ingestion |

| shopify\_ingestion | Shopify ingestion |

| kafka\_stream\_ingestion | Kafka stream ingestion |

| bronze\_transformation | Bronze processing |

| silver\_transformation | Silver processing |

| gold\_transformation | Gold mart creation |

| discount\_promotion\_mart | Discount and promotion mart |

| retail\_master\_pipeline | Master pipeline orchestration |



The master pipeline supports full execution and read-only verification modes.


## Project Structure



```text

retail-data-engineering-pipeline/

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

- AWS account with S3 access

- Shopify API credentials

- SondaHub source access

- Snowflake account for warehouse integration



### Clone Repository



```bash

git clone https://github.com/YOUR\_USERNAME/retail-data-engineering-pipeline.git

cd retail-data-engineering-pipeline

```



### Configure Environment



```powershell

Copy-Item .env.example .env

```



Update `.env` with your own Shopify configuration:



```env

SHOPIFY\_STORE\_DOMAIN=your-store.myshopify.com

SHOPIFY\_CLIENT\_ID=your-client-id

SHOPIFY\_CLIENT\_SECRET=your-client-secret

SHOPIFY\_API\_VERSION=2026-10

```



Configure AWS credentials using the Boto3 credential provider chain.



Never commit `.env`, API secrets, AWS credentials or private keys.



## Execution



1\. Configure environment variables and AWS access.

2\. Build the required Docker images.

3\. Start required services using Docker Compose.

4\. Open the Airflow web interface.

5\. Enable the required DAGs.

6\. Trigger `retail\_master\_pipeline` in full execution mode.

7\. Use verification mode to validate Iceberg tables.

8\. Review Gold marts and Snowflake integration.



## Verification Results



A previously successful Iceberg verification run reported:



- 28 Iceberg tables verified.

- 30,448 total records.

- 0 failed verification checks.


These figures represent a recorded verification run and may change with subsequent ingestion.



## Security



\- `.env` is excluded through `.gitignore`.

\- `.env.example` contains placeholders only.

\- AWS credentials are resolved at runtime.

\- Never publish API secrets, access tokens or private keys.



## Future Scope



\- BI dashboards and reporting integration.

\- Advanced retail analytics.

\- Additional data quality monitoring.

\- Enhanced incremental processing and automation.



## Author



\*\*Vaishnavi Singh\*\*



Retail Data Engineering Pipeline
