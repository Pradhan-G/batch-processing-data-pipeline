# Batch Processing Data Architecture

A **microservice-based batch-processing data infrastructure** for a data-intensive machine learning application. The system ingests, stores, pre-processes, and aggregates large-scale time-referenced customer spending data (1M+ records) using industry-standard distributed computing frameworks.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    BATCH PROCESSING DATA ARCHITECTURE                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌──────────┐    ┌──────────────┐    ┌───────────────┐                 │
│  │ CSV Data │───>│ Kafka        │───>│ Kafka         │                 │
│  │ Source   │    │ Producer     │    │ Broker        │                 │
│  │ (1M rec) │    │ (Ingestion)  │    │ (KRaft Mode)  │                 │
│  └──────────┘    └──────────────┘    └───────┬───────┘                 │
│                                              │                         │
│                                              ▼                         │
│                                     ┌────────────────┐                 │
│                                     │ Kafka Consumer  │                 │
│                                     │ (HDFS Writer)   │                 │
│                                     └───────┬────────┘                 │
│                                             │                          │
│                       ┌─────────────────────▼────────────────┐         │
│                       │         HDFS (Distributed Storage)    │         │
│                       │  ┌──────────┬───────────┬──────────┐ │         │
│                       │  │ /raw     │ /processed│ /aggreg. │ │         │
│                       │  │ (Parquet)│ (Parquet) │ (Parquet)│ │         │
│                       │  └────┬─────┴─────┬─────┴────┬─────┘ │         │
│                       └───────┼───────────┼──────────┼───────┘         │
│                               │           │          │                 │
│                               ▼           │          │                 │
│                       ┌───────────────┐   │          │                 │
│                       │ Apache Spark  │───┘          │                 │
│                       │ (Batch Proc.) │              │                 │
│                       │ Clean + Agg.  │──────────────┘                 │
│                       └───────────────┘                                │
│                                                                         │
│                       ┌───────────────┐    ┌──────────────────┐        │
│                       │ Data Delivery │───>│ ML-Ready Output  │        │
│                       │ Service       │    │ (CSV + Parquet)  │        │
│                       └───────────────┘    └──────────────────┘        │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────┐      │
│  │ Infrastructure: Docker │ GitHub │ IaC (docker-compose.yml)  │      │
│  └──────────────────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────────────────┘
```

## Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Data Ingestion | Apache Kafka 3.7 (KRaft) | High-throughput message broker |
| Distributed Storage | Apache Hadoop HDFS 3.x | Scalable data storage |
| Batch Processing | Apache Spark 3.5 / PySpark | Data cleaning, transformation, aggregation |
| Containerization | Docker & Docker Compose | Microservice isolation and deployment |
| Version Control | GitHub | Code versioning and portfolio |
| IaC | docker-compose.yml | Reproducible infrastructure |

## Dataset

- **Source**: Kaggle - Customer Spending Dataset
- **File**: `customer_spending_1M_2018_2025.csv`
- **Records**: 1,000,001 data points
- **Time Range**: 2018-01-01 to 2025-12-31
- **Columns**: Transaction_ID, Transaction_date, Gender, Age, Marital_status, State_names, Segment, Employees_status, Payment_method, Referral, Amount_spent

## Project Structure

```
batch_processing/
├── docker-compose.yml           # IaC - Main orchestration
├── .env                         # Environment configuration
├── .gitignore                   # Git ignore rules
├── README.md                    # This file
├── customer_spending_1M_2018_2025.csv  # Dataset (not in Git)
├── kafka/                       # Ingestion Microservice
│   ├── Dockerfile
│   ├── producer.py              # CSV -> Kafka
│   ├── consumer.py              # Kafka -> HDFS
│   └── requirements.txt
├── spark/                       # Processing Microservice
│   ├── Dockerfile
│   ├── batch_processor.py       # Data cleaning + features
│   ├── aggregator.py            # Quarterly aggregation
│   └── requirements.txt
├── hadoop/                      # Storage Configuration
│   ├── core-site.xml
│   └── hdfs-site.xml
├── delivery/                    # Delivery Microservice
│   ├── Dockerfile
│   ├── deliver.py               # HDFS -> ML output
│   └── requirements.txt
├── scripts/                     # Pipeline Scripts
│   ├── start_pipeline.sh        # Full pipeline
│   ├── run_ingestion.sh
│   ├── run_processing.sh
│   └── run_delivery.sh
├── config/                      # Configuration
│   └── pipeline_config.yml
└── output/                      # ML-ready output (not in Git)
```

## Prerequisites

- **Docker Desktop** (with minimum 8GB RAM allocated)
- **Git**
- **Windows/Linux/macOS**

## Quick Start

### 1. Clone the Repository
```bash
git clone https://github.com/Student69775/batch_processing.git
cd batch_processing
```

### 2. Place the Dataset
Place `customer_spending_1M_2018_2025.csv` in the project root directory.

### 3. Start Infrastructure Services
```bash
docker compose up -d
```

### 4. Run the Full Pipeline
```bash
# On Linux/Mac:
bash scripts/start_pipeline.sh

# On Windows (Git Bash or WSL):
bash scripts/start_pipeline.sh
```

### 5. Run Individual Stages
```bash
# Ingestion only
bash scripts/run_ingestion.sh

# Processing only
bash scripts/run_processing.sh

# Delivery only
bash scripts/run_delivery.sh
```

## Data Processing Pipeline

### Stage 1: Data Ingestion (Monthly)
- **Producer** reads CSV data in batches of 10,000 records
- Each record is validated (schema, data types, required fields)
- Valid records published to Kafka topic `customer_spending_raw`
- **Consumer** reads from Kafka and writes Parquet files to HDFS
- Data is partitioned by year/month in HDFS raw zone

### Stage 2: Batch Processing (Quarterly)
- **Batch Processor** (PySpark) reads raw data from HDFS
- **Data Cleaning**: Missing values, duplicates, format standardization
- **Feature Engineering**: Time features (year, quarter, month), age groups, spending categories
- Cleaned data written to HDFS processed zone (partitioned by year/quarter)

### Stage 3: Aggregation (Quarterly)
- **Aggregator** (PySpark) reads processed data
- Computes 5 aggregation views:
  1. State-Quarter spending summary
  2. Customer segment analysis
  3. Demographic spending patterns
  4. Payment method analysis
  5. Overall quarterly summary
- Aggregated data written to HDFS aggregated zone

### Stage 4: Data Delivery
- **Delivery Service** reads aggregated data from HDFS
- Exports ML-ready datasets in CSV and Parquet formats
- Generates data quality report and metadata documentation

## System Qualities

### Reliability
- Kafka message acknowledgments (`acks=all`)
- Retry logic in producer and consumer (3 retries with backoff)
- HDFS data replication
- Spark checkpointing for fault-tolerant processing
- Docker `restart: unless-stopped` for service auto-recovery

### Scalability
- Kafka topic partitioning (3 partitions) for parallel ingestion
- Spark worker scaling via Docker Compose
- HDFS horizontal scaling (add more DataNodes)
- Configurable batch sizes for throughput tuning

### Maintainability
- Microservice architecture (independent, isolated services)
- Docker containerization (portable, reproducible)
- Infrastructure as Code (docker-compose.yml)
- Version control (Git/GitHub)
- Comprehensive logging at every pipeline stage

### Data Security
- Docker network isolation (services on private bridge network)
- Environment variable-based secrets management
- No plaintext credentials in source code
- HDFS permission controls

### Data Governance
- Schema validation at ingestion
- Data quality reports at delivery
- Audit trail logging (ingestion timestamps, source tracking)
- Data lineage through metadata documentation
- Anomaly detection and invalid record quarantine

## Monitoring

| Service | URL | Purpose |
|---------|-----|---------|
| HDFS NameNode | http://localhost:9870 | Storage monitoring |
| Spark Master | http://localhost:8081 | Processing jobs monitoring |

## Stopping the System

```bash
# Stop all services
docker compose down

# Stop and remove volumes (WARNING: deletes all data)
docker compose down -v
```

## Author

Student69775

## License

This project is for educational purposes as part of the IU University examination.
